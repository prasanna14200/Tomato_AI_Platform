"""In-process provider circuit breaker; no provider execution or waiting."""

import asyncio
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum

from services.gateway.providers.errors import (
    ProviderConnectionError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry

from .retry import RetryClassification

MAX_FAILURE_THRESHOLD = 100
MIN_COOLDOWN_SECONDS = 0.001
MAX_COOLDOWN_SECONDS = 3600.0
MAX_IN_FLIGHT = 10000
MAX_PROVIDERS = 128
_HEALTH_FAILURES = frozenset(
    (
        ProviderRateLimitError.code,
        ProviderTimeoutError.code,
        ProviderConnectionError.code,
        ProviderServerError.code,
    )
)
_ADMISSION_REASONS = frozenset(
    ("admitted", "circuit_open", "probe_in_flight", "capacity_exhausted")
)


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(frozen=True, slots=True)
class CircuitBreakerPolicy:
    """Bounded, unbenchmarked local breaker settings."""

    failure_threshold: int = 5
    cooldown_seconds: float = 30.0
    max_in_flight: int = 1024

    def __post_init__(self) -> None:
        if (
            type(self.failure_threshold) is not int
            or not 1 <= self.failure_threshold <= MAX_FAILURE_THRESHOLD
        ):
            raise ValueError("failure_threshold is outside supported bounds")
        if (
            type(self.cooldown_seconds) not in (int, float)
            or (type(self.cooldown_seconds) is float and not math.isfinite(self.cooldown_seconds))
            or not MIN_COOLDOWN_SECONDS <= self.cooldown_seconds <= MAX_COOLDOWN_SECONDS
        ):
            raise ValueError("cooldown_seconds is outside supported bounds")
        if type(self.max_in_flight) is not int or not 1 <= self.max_in_flight <= MAX_IN_FLIGHT:
            raise ValueError("max_in_flight is outside supported bounds")


@dataclass(frozen=True, slots=True, eq=False)
class CircuitPermit:
    """Identity-bound admission for one attempt; copies are not valid permits."""

    provider: str = field(repr=False)
    generation: int = field(repr=False)
    attempt_id: int = field(repr=False)
    recovery_probe: bool

    def __post_init__(self) -> None:
        if (
            type(self.provider) is not str
            or not self.provider
            or type(self.generation) is not int
            or self.generation < 0
            or type(self.attempt_id) is not int
            or self.attempt_id < 1
            or type(self.recovery_probe) is not bool
        ):
            raise ValueError("invalid circuit permit")


@dataclass(frozen=True, slots=True)
class CircuitAdmission:
    """Atomic admission result; a rejected request has no permit."""

    admitted: bool
    permit: CircuitPermit | None
    reason: str

    def __post_init__(self) -> None:
        if type(self.admitted) is not bool or type(self.reason) is not str:
            raise ValueError("invalid circuit admission")
        if self.reason not in _ADMISSION_REASONS:
            raise ValueError("invalid circuit admission reason")
        if self.admitted != (self.reason == "admitted") or self.admitted != (
            type(self.permit) is CircuitPermit
        ):
            raise ValueError("circuit admission and permit disagree")


@dataclass(frozen=True, slots=True)
class CircuitSnapshot:
    """Observation only; cannot grant permission to call a provider."""

    provider: str = field(repr=False)
    state: CircuitState
    generation: int = field(repr=False)
    consecutive_failures: int = field(repr=False)
    cooldown_until: float | None
    probe_active: bool
    in_flight: int = field(repr=False)

    def __post_init__(self) -> None:
        if (
            type(self.provider) is not str
            or not self.provider
            or type(self.state) is not CircuitState
            or type(self.generation) is not int
            or self.generation < 0
            or type(self.consecutive_failures) is not int
            or self.consecutive_failures < 0
            or type(self.in_flight) is not int
            or self.in_flight < 0
            or type(self.probe_active) is not bool
        ):
            raise ValueError("invalid circuit snapshot")
        if self.state is not CircuitState.CLOSED and self.consecutive_failures == 0:
            raise ValueError("open circuit snapshot requires prior failures")
        if self.state is CircuitState.OPEN:
            if self.cooldown_until is None or self.probe_active or self.in_flight != 0:
                raise ValueError("invalid open circuit snapshot")
        elif self.cooldown_until is not None or self.probe_active != (
            self.state is CircuitState.HALF_OPEN
        ):
            raise ValueError("invalid circuit snapshot state")
        if self.state is CircuitState.HALF_OPEN and self.in_flight != 1:
            raise ValueError("invalid half-open circuit snapshot")
        if self.cooldown_until is not None and (
            type(self.cooldown_until) is not float or not math.isfinite(self.cooldown_until)
        ):
            raise ValueError("invalid circuit cooldown")


@dataclass(slots=True)
class _CircuitRecord:
    state: CircuitState = CircuitState.CLOSED
    generation: int = 0
    consecutive_failures: int = 0
    cooldown_until: float | None = None
    probe_attempt_id: int | None = None
    permits: dict[int, CircuitPermit] = field(default_factory=dict)


class InMemoryCircuitBreaker:
    """One lock serializes admission and outcomes across a trusted registry snapshot."""

    def __init__(
        self,
        registry: ProviderRegistry,
        policy: CircuitBreakerPolicy | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not isinstance(registry, ProviderRegistry):
            raise TypeError("registry must be ProviderRegistry")
        if policy is not None and type(policy) is not CircuitBreakerPolicy:
            raise TypeError("policy must be CircuitBreakerPolicy")
        if not callable(clock):
            raise TypeError("clock must be callable")
        names = registry.names()
        if len(names) > MAX_PROVIDERS:
            raise ValueError("too many registered providers")
        self._policy = policy or CircuitBreakerPolicy()
        self._records = {name: _CircuitRecord() for name in names}
        self._clock = clock
        self._last_time: float | None = None
        self._next_attempt_id = 1
        self._lock = asyncio.Lock()

    def _record(self, provider: str) -> _CircuitRecord:
        if type(provider) is not str or provider not in self._records:
            raise LookupError("provider is not registered with circuit breaker")
        return self._records[provider]

    def _now(self) -> float:
        try:
            now = self._clock()
        except Exception:
            raise ValueError("clock evaluation failed") from None
        if type(now) is not float or not math.isfinite(now):
            raise ValueError("clock must return a finite built-in float")
        if self._last_time is not None and now < self._last_time:
            raise ValueError("clock moved backwards")
        self._last_time = now
        return now

    def _open(self, record: _CircuitRecord, now: float) -> None:
        until = now + self._policy.cooldown_seconds
        if not math.isfinite(until) or until <= now:
            raise ValueError("cooldown deadline is not representable")
        record.state = CircuitState.OPEN
        record.generation += 1
        record.cooldown_until = until
        record.probe_attempt_id = None
        record.permits.clear()  # Prior generations cannot mutate health or occupy capacity.

    def _issue(self, provider: str, record: _CircuitRecord, *, probe: bool) -> CircuitAdmission:
        attempt_id = self._next_attempt_id
        self._next_attempt_id += 1
        permit = CircuitPermit(provider, record.generation, attempt_id, probe)
        record.permits[attempt_id] = permit
        if probe:
            record.probe_attempt_id = attempt_id
        return CircuitAdmission(True, permit, "admitted")

    def _active(self, permit: CircuitPermit) -> _CircuitRecord | None:
        record = self._records.get(permit.provider)
        if (
            record is None
            or permit.generation != record.generation
            or record.permits.get(permit.attempt_id) is not permit
        ):
            return None
        return record

    async def acquire(self, provider: str) -> CircuitAdmission:
        """Atomically admit a normal attempt or the sole expired-cooldown probe."""
        async with self._lock:
            record = self._record(provider)
            if record.state is CircuitState.OPEN:
                now = self._now()
                if now < record.cooldown_until:
                    return CircuitAdmission(False, None, "circuit_open")
                record.state = CircuitState.HALF_OPEN
                record.generation += 1
                record.cooldown_until = None
                record.permits.clear()
                return self._issue(provider, record, probe=True)
            if record.state is CircuitState.HALF_OPEN:
                return CircuitAdmission(False, None, "probe_in_flight")
            if len(record.permits) >= self._policy.max_in_flight:
                return CircuitAdmission(False, None, "capacity_exhausted")
            return self._issue(provider, record, probe=False)

    async def record_success(self, permit: CircuitPermit) -> bool:
        """Retire an active attempt; only current-generation success can reset health."""
        if type(permit) is not CircuitPermit:
            raise TypeError("permit must be CircuitPermit")
        async with self._lock:
            record = self._active(permit)
            if record is None:
                return False
            record.permits.pop(permit.attempt_id)
            record.consecutive_failures = 0
            if permit.recovery_probe:
                record.state = CircuitState.CLOSED
                record.generation += 1
                record.probe_attempt_id = None
            return True

    async def record_failure(
        self, permit: CircuitPermit, classification: RetryClassification
    ) -> bool:
        """Count only selected safe categories; neutral probe results reopen."""
        if type(permit) is not CircuitPermit:
            raise TypeError("permit must be CircuitPermit")
        if type(classification) is not RetryClassification:
            raise TypeError("classification must be RetryClassification")
        async with self._lock:
            record = self._active(permit)
            if record is None:
                return False
            qualifying = classification.category in _HEALTH_FAILURES
            if permit.recovery_probe:
                now = self._now()
                self._open(record, now)
            elif qualifying and record.consecutive_failures + 1 >= self._policy.failure_threshold:
                now = self._now()
                self._open(record, now)
                record.consecutive_failures = self._policy.failure_threshold
            else:
                record.permits.pop(permit.attempt_id)
                if qualifying:
                    record.consecutive_failures += 1
            return True

    async def abandon(self, permit: CircuitPermit) -> bool:
        """Retire a cancelled or unused attempt without counting provider failure."""
        if type(permit) is not CircuitPermit:
            raise TypeError("permit must be CircuitPermit")
        async with self._lock:
            record = self._active(permit)
            if record is None:
                return False
            if permit.recovery_probe:
                self._open(record, self._now())
            else:
                record.permits.pop(permit.attempt_id)
            return True

    async def snapshot(self, provider: str) -> CircuitSnapshot:
        """Observe the stored state without changing cooldown or granting a permit."""
        async with self._lock:
            record = self._record(provider)
            return CircuitSnapshot(
                provider,
                record.state,
                record.generation,
                record.consecutive_failures,
                record.cooldown_until,
                record.probe_attempt_id is not None,
                len(record.permits),
            )
