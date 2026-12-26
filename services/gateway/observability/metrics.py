"""Opt-in, process-local measurements of executor-owned provider attempts."""

from __future__ import annotations

import re
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from services.gateway.chat.resolver import ResolvedTarget

from .attempts import ActualAttemptEvidence
from .correlation import current_correlation

if TYPE_CHECKING:
    from .queue import BoundedTraceQueue

MAX_COUNTER = 9_223_372_036_854_775_807
MAX_DURATION_NS = 86_400_000 * 1_000_000  # Same provisional 24-hour event bound.
_PROVIDER = re.compile(r"[a-z][a-z0-9_-]{0,31}\Z")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}\Z")
_FAILURE_OUTCOMES = frozenset(
    {
        "provider_error",
        "provider_rate_limited",
        "provider_timeout",
        "provider_connection_error",
        "provider_server_error",
        "provider_authentication_error",
        "provider_invalid_request",
        "provider_capability_unsupported",
        "provider_protocol_error",
    }
)
_OUTCOMES = _FAILURE_OUTCOMES | {"success", "failure", "cancelled", "unknown"}


class ProviderMetricError(ValueError):
    def __init__(self) -> None:
        super().__init__("invalid provider metric operation")


@dataclass(frozen=True, slots=True)
class ProviderMetricConfig:
    targets: tuple[ResolvedTarget, ...]
    max_series: int = 16
    max_active: int = 128
    observations_per_series: int = 128
    max_total_observations: int = 4096

    def __post_init__(self) -> None:
        if (
            type(self.targets) is not tuple
            or not self.targets
            or type(self.max_series) is not int
            or type(self.max_active) is not int
            or type(self.observations_per_series) is not int
            or type(self.max_total_observations) is not int
            or not 1 <= self.max_series <= 32
            or not 1 <= self.max_active <= 1024
            or not 1 <= self.observations_per_series <= 256
            or not 1 <= self.max_total_observations <= 4096
            or len(self.targets) > self.max_series
            or 2 * self.max_series * self.observations_per_series > self.max_total_observations
        ):
            raise ProviderMetricError
        keys: set[tuple[str, str]] = set()
        for target in self.targets:
            if (
                type(target) is not ResolvedTarget
                or type(target.provider) is not str
                or type(target.model) is not str
                or _PROVIDER.fullmatch(target.provider) is None
                or _MODEL.fullmatch(target.model) is None
                or (target.provider, target.model) in keys
            ):
                raise ProviderMetricError
            keys.add((target.provider, target.model))


@dataclass(frozen=True, slots=True)
class ProviderMetricSeries:
    provider: str
    model: str
    attempts: int
    initial_invocations: int
    successes: int
    failures: int
    failure_outcomes: tuple[tuple[str, int], ...]
    cancelled: int
    unknown: int
    active: int
    retries: int
    fallbacks: int
    completed_observations: int
    p50_ms: float | None
    p95_ms: float | None
    first_chunk_observations: int
    first_chunk_p50_ms: float | None
    first_chunk_p95_ms: float | None
    success_rate: float | None
    failure_rate: float | None
    retry_rate: float | None
    fallback_rate: float | None


@dataclass(frozen=True, slots=True)
class ProviderMetricSnapshot:
    series: tuple[ProviderMetricSeries, ...]
    active: int
    dropped_capacity: int
    rejected_dimension: int
    rejected_measurement: int
    trace_submission_failures: int
    scope: str = "process_lifetime_counters_count_window_latency"


@dataclass(slots=True)
class _Series:
    attempts: int
    initial_invocations: int
    successes: int
    failures: int
    failure_outcomes: dict[str, int]
    cancelled: int
    unknown: int
    active: int
    retries: int
    fallbacks: int
    durations: deque[int]
    first_chunks: deque[int]


@dataclass(slots=True)
class _Active:
    evidence: ActualAttemptEvidence
    start_ns: int
    first_chunk_seen: bool = False


def _percentile(samples: deque[int], percent: int) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    rank = (len(ordered) * percent + 99) // 100
    return ordered[rank - 1] / 1_000_000


def _rate(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


class ProviderMetrics:
    """Bounded optional attempt metrics; no provider or financial authority."""

    def __init__(
        self,
        config: ProviderMetricConfig,
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        trace_queue: BoundedTraceQueue | None = None,
    ) -> None:
        if type(config) is not ProviderMetricConfig or not callable(clock_ns):
            raise ProviderMetricError
        config.__post_init__()
        if trace_queue is not None:
            from .queue import BoundedTraceQueue

            if type(trace_queue) is not BoundedTraceQueue:
                raise ProviderMetricError
        self._config = config
        self._trace_queue = trace_queue
        self._clock_ns = clock_ns
        self._owner: object | None = None
        self._series = {
            (target.provider, target.model): _Series(
                0,
                0,
                0,
                0,
                {name: 0 for name in sorted(_FAILURE_OUTCOMES)},
                0,
                0,
                0,
                0,
                0,
                deque(maxlen=config.observations_per_series),
                deque(maxlen=config.observations_per_series),
            )
            for target in config.targets
        }
        self._active: dict[object, _Active] = {}
        self._dropped: dict[object, ActualAttemptEvidence] = {}
        self._diagnostics = {
            "dropped_capacity": 0,
            "rejected_dimension": 0,
            "rejected_measurement": 0,
            "trace_submission_failures": 0,
        }

    @property
    def config(self) -> ProviderMetricConfig:
        return self._config

    @property
    def trace_queue(self) -> BoundedTraceQueue | None:
        return self._trace_queue

    def claim_application(self, owner: object) -> None:
        if type(owner) is not object or self._owner is not None:
            raise ProviderMetricError
        self._owner = owner

    def _count(self, name: str) -> None:
        self._diagnostics[name] = min(MAX_COUNTER, self._diagnostics[name] + 1)

    def _clock(self) -> int | None:
        try:
            value = self._clock_ns()
        except Exception:
            return None
        return value if type(value) is int and 0 <= value <= MAX_COUNTER else None

    def _record_begin(self, evidence: ActualAttemptEvidence) -> None:
        series = self._series[(evidence.target.provider, evidence.target.model)]
        series.attempts = min(MAX_COUNTER, series.attempts + 1)
        if not evidence.retry and not evidence.fallback:
            series.initial_invocations = min(MAX_COUNTER, series.initial_invocations + 1)
        if evidence.retry:
            series.retries = min(MAX_COUNTER, series.retries + 1)
        if evidence.fallback:
            series.fallbacks = min(MAX_COUNTER, series.fallbacks + 1)

    def _emit(self, evidence: ActualAttemptEvidence, outcome: str, elapsed_ns: int | None) -> None:
        if self.trace_queue is None:
            return
        try:
            from .events import ActualAttemptEvent

            correlation = current_correlation()
            if correlation is None or correlation.team_id is None:
                return
            elapsed_ms = None if elapsed_ns is None else elapsed_ns // 1_000_000
            event = ActualAttemptEvent.from_evidence(
                correlation,
                evidence,
                timestamp_utc=datetime.now(UTC),
                outcome=outcome,
                elapsed_ms=elapsed_ms,
            )
            if self.trace_queue.submit(event).outcome != "accepted":
                self._count("trace_submission_failures")
        except Exception:
            self._count("trace_submission_failures")

    def begin(self, evidence: ActualAttemptEvidence) -> object | None:
        if type(evidence) is not ActualAttemptEvidence:
            self._count("rejected_measurement")
            return None
        if any(
            active.evidence is evidence or active.evidence.attempt_id == evidence.attempt_id
            for active in self._active.values()
        ) or any(
            dropped is evidence or dropped.attempt_id == evidence.attempt_id
            for dropped in self._dropped.values()
        ):
            self._count("rejected_measurement")
            return None
        key = (evidence.target.provider, evidence.target.model)
        series = self._series.get(key)
        if series is None:
            self._count("rejected_dimension")
            return None
        if len(self._active) >= self.config.max_active:
            self._count("dropped_capacity")
            if len(self._dropped) >= self.config.max_active:
                return None
            self._record_begin(evidence)
            token = object()
            self._dropped[token] = evidence
            self._emit(evidence, "started", None)
            return token
        now = self._clock()
        if now is None:
            self._count("rejected_measurement")
            return None
        token = object()
        self._active[token] = _Active(evidence, now)
        self._record_begin(evidence)
        series.active += 1
        self._emit(evidence, "started", None)
        return token

    def first_chunk(self, token: object | None, evidence: ActualAttemptEvidence) -> bool:
        if type(token) is not object or type(evidence) is not ActualAttemptEvidence:
            return False
        active = self._active.get(token)
        if active is None or active.evidence is not evidence or active.first_chunk_seen:
            return False
        active.first_chunk_seen = True
        now = self._clock()
        duration = None if now is None else now - active.start_ns
        if duration is None or not 0 <= duration <= MAX_DURATION_NS:
            self._count("rejected_measurement")
            return False
        self._series[(evidence.target.provider, evidence.target.model)].first_chunks.append(
            duration
        )
        return True

    def finish(self, token: object | None, evidence: ActualAttemptEvidence, outcome: str) -> bool:
        if (
            type(token) is not object
            or type(evidence) is not ActualAttemptEvidence
            or type(outcome) is not str
        ):
            return False
        dropped_evidence = self._dropped.get(token)
        if dropped_evidence is not None:
            if dropped_evidence is not evidence or outcome not in _OUTCOMES:
                return False
            del self._dropped[token]
            series = self._series[(evidence.target.provider, evidence.target.model)]
            field = (
                "failures"
                if outcome in _FAILURE_OUTCOMES or outcome == "failure"
                else {"success": "successes", "cancelled": "cancelled", "unknown": "unknown"}[
                    outcome
                ]
            )
            setattr(series, field, min(MAX_COUNTER, getattr(series, field) + 1))
            if field == "failures":
                category = outcome if outcome in _FAILURE_OUTCOMES else "provider_error"
                series.failure_outcomes[category] = min(
                    MAX_COUNTER, series.failure_outcomes[category] + 1
                )
            event_outcome = (
                outcome
                if outcome in _FAILURE_OUTCOMES or outcome == "success"
                else "provider_error"
                if outcome == "failure"
                else "abandoned"
            )
            self._emit(evidence, event_outcome, None)
            return True
        active = self._active.get(token)
        if active is None or active.evidence is not evidence or outcome not in _OUTCOMES:
            return False
        del self._active[token]
        series = self._series[(evidence.target.provider, evidence.target.model)]
        series.active -= 1
        field = (
            "failures"
            if outcome in _FAILURE_OUTCOMES or outcome == "failure"
            else {"success": "successes", "cancelled": "cancelled", "unknown": "unknown"}[outcome]
        )
        setattr(series, field, min(MAX_COUNTER, getattr(series, field) + 1))
        if field == "failures":
            category = outcome if outcome in _FAILURE_OUTCOMES else "provider_error"
            series.failure_outcomes[category] = min(
                MAX_COUNTER, series.failure_outcomes[category] + 1
            )
        now = self._clock()
        duration = None if now is None else now - active.start_ns
        if duration is None or not 0 <= duration <= MAX_DURATION_NS:
            self._count("rejected_measurement")
            duration = None
        else:
            series.durations.append(duration)
        event_outcome = (
            outcome
            if outcome in _FAILURE_OUTCOMES or outcome == "success"
            else "provider_error"
            if outcome == "failure"
            else "abandoned"
        )
        self._emit(evidence, event_outcome, duration)
        return True

    def snapshot(self) -> ProviderMetricSnapshot:
        rows = []
        for (provider, model), series in sorted(self._series.items()):
            known = series.successes + series.failures
            rows.append(
                ProviderMetricSeries(
                    provider,
                    model,
                    series.attempts,
                    series.initial_invocations,
                    series.successes,
                    series.failures,
                    tuple(sorted(series.failure_outcomes.items())),
                    series.cancelled,
                    series.unknown,
                    series.active,
                    series.retries,
                    series.fallbacks,
                    len(series.durations),
                    _percentile(series.durations, 50),
                    _percentile(series.durations, 95),
                    len(series.first_chunks),
                    _percentile(series.first_chunks, 50),
                    _percentile(series.first_chunks, 95),
                    _rate(series.successes, known),
                    _rate(series.failures, known),
                    _rate(series.retries, series.attempts),
                    _rate(series.fallbacks, series.attempts),
                )
            )
        return ProviderMetricSnapshot(tuple(rows), len(self._active), **self._diagnostics)
