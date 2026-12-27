"""Optional bounded measurements for trusted cache and guardrail operations."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, TypeVar

from services.gateway.guardrails.cache_storage import (
    CacheInvalidationOutcome,
    CacheReadOutcome,
    CacheWriteOutcome,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.guardrails.output import OutputProtectionResult
from services.gateway.guardrails.pii import PIIProtectionResult
from services.gateway.guardrails.streaming_compatibility import StreamingCompatibilityDecision

from .correlation import current_correlation

if TYPE_CHECKING:
    from .queue import BoundedTraceQueue

_T = TypeVar("_T")
MAX_COUNTER = 9_223_372_036_854_775_807
MAX_DURATION_NS = 86_400_000 * 1_000_000
_CACHE_KINDS = frozenset({"lookup", "write", "invalidate", "decision"})
_GUARDRAIL_KINDS = frozenset({"input_topic", "input_pii", "output_pii", "streaming"})
_KINDS = _CACHE_KINDS | _GUARDRAIL_KINDS
_CACHE_OUTCOMES = {
    "lookup": frozenset({"hit", "miss", "unsafe", "error", "cancelled"}),
    "write": frozenset({"stored", "error", "cancelled"}),
    "invalidate": frozenset({"invalidated", "not_current", "error", "cancelled"}),
    "decision": frozenset({"bypass"}),
}
_GUARDRAIL_OUTCOMES = {
    "input_topic": frozenset({"allowed", "blocked", "bypassed", "error", "cancelled"}),
    "input_pii": frozenset({"allowed", "blocked", "redacted", "bypassed", "error", "cancelled"}),
    "output_pii": frozenset({"allowed", "blocked", "redacted", "bypassed", "error", "cancelled"}),
    "streaming": frozenset({"allowed", "blocked", "bypassed", "error", "cancelled"}),
}


class DecisionMetricError(ValueError):
    def __init__(self) -> None:
        super().__init__("invalid decision metric operation")


@dataclass(frozen=True, slots=True)
class DecisionMetricConfig:
    max_active: int = 128
    observations_per_operation: int = 128
    max_total_observations: int = 1024

    def __post_init__(self) -> None:
        if (
            type(self.max_active) is not int
            or type(self.observations_per_operation) is not int
            or type(self.max_total_observations) is not int
            or not 1 <= self.max_active <= 1024
            or not 1 <= self.observations_per_operation <= 256
            or not 8 * self.observations_per_operation <= self.max_total_observations <= 2048
        ):
            raise DecisionMetricError


@dataclass(frozen=True, slots=True)
class OperationLatencySnapshot:
    operation: str
    observations: int
    p50_ms: float | None
    p95_ms: float | None


@dataclass(frozen=True, slots=True)
class DecisionMetricSnapshot:
    cache_outcomes: tuple[tuple[str, str, int], ...]
    guardrail_outcomes: tuple[tuple[str, str, int], ...]
    redaction_findings: tuple[tuple[str, int], ...]
    cache_lookup_hit_rate: float | None
    latency: tuple[OperationLatencySnapshot, ...]
    active: int
    dropped_capacity: int
    rejected_observations: int
    trace_submission_failures: int
    scope: str = "process_lifetime_counters_count_window_latency"


@dataclass(slots=True)
class _Operation:
    kind: str
    started_ns: int


def _percentile(samples: deque[int], percent: int) -> float | None:
    if not samples:
        return None
    ordered = sorted(samples)
    rank = (len(ordered) * percent + 99) // 100
    return ordered[rank - 1] / 1_000_000


class DecisionMetrics:
    """Fixed-dimension operation metrics with bounded active ownership."""

    def __init__(
        self,
        config: DecisionMetricConfig | None = None,
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        trace_queue: BoundedTraceQueue | None = None,
    ) -> None:
        config = config or DecisionMetricConfig()
        if type(config) is not DecisionMetricConfig or not callable(clock_ns):
            raise DecisionMetricError
        config.__post_init__()
        if trace_queue is not None:
            from .queue import BoundedTraceQueue

            if type(trace_queue) is not BoundedTraceQueue:
                raise DecisionMetricError
        self._config = config
        self._clock_ns = clock_ns
        self._trace_queue = trace_queue
        self._application_owner: object | None = None
        self._active: dict[object, _Operation] = {}
        self._counts = {
            (kind, outcome): 0 for kind, outcomes in _CACHE_OUTCOMES.items() for outcome in outcomes
        } | {
            (kind, outcome): 0
            for kind, outcomes in _GUARDRAIL_OUTCOMES.items()
            for outcome in outcomes
        }
        self._redactions = {kind: 0 for kind in _GUARDRAIL_KINDS}
        self._latencies = {kind: deque(maxlen=config.observations_per_operation) for kind in _KINDS}
        self._dropped_capacity = 0
        self._rejected_observations = 0
        self._trace_submission_failures = 0

    @property
    def config(self) -> DecisionMetricConfig:
        return self._config

    @property
    def trace_queue(self) -> BoundedTraceQueue | None:
        return self._trace_queue

    def claim_application(self, owner: object) -> None:
        if type(owner) is not object or self._application_owner is not None:
            raise DecisionMetricError
        self._application_owner = owner

    def _clock(self) -> int | None:
        try:
            value = self._clock_ns()
        except Exception:
            return None
        return value if type(value) is int and 0 <= value <= MAX_COUNTER else None

    def begin(self, kind: str) -> object | None:
        if type(kind) is not str or kind not in _KINDS:
            self._rejected_observations = min(MAX_COUNTER, self._rejected_observations + 1)
            return None
        if len(self._active) >= self._config.max_active:
            self._dropped_capacity = min(MAX_COUNTER, self._dropped_capacity + 1)
            return None
        now = self._clock()
        if now is None:
            self._rejected_observations = min(MAX_COUNTER, self._rejected_observations + 1)
            return None
        token = object()
        self._active[token] = _Operation(kind, now)
        return token

    def _emit(self, kind: str, outcome: str) -> None:
        if self._trace_queue is None:
            return
        try:
            from .events import CacheDecisionEvent, GuardrailDecisionEvent

            correlation = current_correlation()
            if correlation is None or correlation.team_id is None:
                return
            now = datetime.now(UTC)
            if kind in _CACHE_KINDS:
                if kind == "invalidate":
                    return  # No gateway invalidation operation exists.
                if kind == "write":
                    mapped = {
                        "stored": "write_stored",
                        "error": "write_failed",
                        "cancelled": "cancelled",
                    }[outcome]
                else:
                    mapped = (
                        outcome
                        if outcome in {"hit", "miss", "bypass", "unsafe", "cancelled"}
                        else "unavailable"
                    )
                event = CacheDecisionEvent.from_correlation(
                    correlation, timestamp_utc=now, outcome=mapped
                )
            else:
                phase = (
                    "input"
                    if kind.startswith("input")
                    else "output"
                    if kind == "output_pii"
                    else "streaming"
                )
                mapped = {
                    "input_topic": {"allowed": "allowed", "blocked": "blocked_topic"},
                    "input_pii": {"allowed": "allowed", "blocked": "pii_rejected"},
                    "output_pii": {"allowed": "allowed", "blocked": "output_rejected"},
                    "streaming": {
                        "allowed": "allowed",
                        "blocked": "streaming_protection_unsupported",
                    },
                }[kind].get(
                    outcome,
                    outcome if outcome in {"redacted", "bypassed", "cancelled"} else "unavailable",
                )
                event = GuardrailDecisionEvent.from_correlation(
                    correlation, timestamp_utc=now, phase=phase, outcome=mapped
                )
            if self._trace_queue.submit(event).outcome != "accepted":
                self._trace_submission_failures = min(
                    MAX_COUNTER, self._trace_submission_failures + 1
                )
        except Exception:
            self._trace_submission_failures = min(MAX_COUNTER, self._trace_submission_failures + 1)

    def finish(
        self,
        token: object | None,
        kind: str,
        outcome: str,
        *,
        redaction_findings: int = 0,
    ) -> bool:
        if (
            type(token) is not object
            or type(kind) is not str
            or type(outcome) is not str
            or type(redaction_findings) is not int
            or not 0 <= redaction_findings <= MAX_COUNTER
            or (
                redaction_findings > 0
                and (kind not in {"input_pii", "output_pii"} or outcome != "redacted")
            )
            or (
                kind in _CACHE_KINDS
                and (outcome not in _CACHE_OUTCOMES[kind] or redaction_findings)
            )
            or (kind in _GUARDRAIL_KINDS and outcome not in _GUARDRAIL_OUTCOMES[kind])
            or kind not in _KINDS
        ):
            self._rejected_observations = min(MAX_COUNTER, self._rejected_observations + 1)
            return False
        active = self._active.get(token)
        if active is None or active.kind != kind:
            self._rejected_observations = min(MAX_COUNTER, self._rejected_observations + 1)
            return False
        del self._active[token]
        key = (kind, outcome)
        self._counts[key] = min(MAX_COUNTER, self._counts[key] + 1)
        if redaction_findings:
            self._redactions[kind] = min(MAX_COUNTER, self._redactions[kind] + redaction_findings)
        if outcome not in {"bypass", "bypassed"}:
            now = self._clock()
            elapsed = None if now is None else now - active.started_ns
            if elapsed is not None and 0 <= elapsed <= MAX_DURATION_NS:
                self._latencies[kind].append(elapsed)
            else:
                self._rejected_observations = min(MAX_COUNTER, self._rejected_observations + 1)
        self._emit(kind, outcome)
        return True

    def bypass_cache(self) -> None:
        token = self.begin("decision")
        if token is not None:
            self.finish(token, "decision", "bypass")

    def bypass_guardrail(self, kind: str) -> None:
        if kind in _GUARDRAIL_KINDS:
            token = self.begin(kind)
            if token is not None:
                self.finish(token, kind, "bypassed")

    async def run_cache(self, kind: str, operation: Callable[[], Awaitable[_T]]) -> _T:
        if kind not in {"lookup", "write", "invalidate"}:
            raise DecisionMetricError
        try:
            token = self.begin(kind)
        except Exception:
            token = None
        try:
            result = await operation()
        except BaseException as error:
            outcome = "cancelled" if isinstance(error, asyncio.CancelledError) else "error"
            if token is not None:
                try:
                    self.finish(token, kind, outcome)
                except Exception:
                    pass
            raise
        try:
            if kind == "lookup" and type(result) is CacheReadOutcome:
                outcome = {
                    "hit": "hit",
                    "miss": "miss",
                    "unsafe": "unsafe",
                    "unavailable": "error",
                }[result.status]
            elif kind == "write" and type(result) is CacheWriteOutcome:
                outcome = "stored" if result.status == "stored" else "error"
            elif kind == "invalidate" and type(result) is CacheInvalidationOutcome:
                outcome = result.status if result.status != "uncertain" else "error"
            else:
                outcome = "error"
        except Exception:
            outcome = "error"
        if token is not None:
            try:
                self.finish(token, kind, outcome)
            except Exception:
                pass
        return result

    async def run_guardrail(self, kind: str, operation: Callable[[], Awaitable[_T]]) -> _T:
        if kind not in _GUARDRAIL_KINDS:
            raise DecisionMetricError
        try:
            token = self.begin(kind)
        except Exception:
            token = None
        try:
            result = await operation()
        except BaseException as error:
            outcome = "cancelled" if isinstance(error, asyncio.CancelledError) else "error"
            if token is not None:
                try:
                    self.finish(token, kind, outcome)
                except Exception:
                    pass
            raise
        try:
            if kind == "input_topic" and type(result) is GuardrailInputDecision:
                outcome = (
                    ("allowed" if result.allowed else "blocked")
                    if type(result.allowed) is bool
                    else "error"
                )
                findings = 0
            elif (kind == "input_pii" and type(result) is PIIProtectionResult) or (
                kind == "output_pii" and type(result) is OutputProtectionResult
            ):
                outcome = {
                    "clean": "allowed",
                    "masked": "redacted",
                    "rejected": "blocked",
                    "required_failure": "error",
                }[result.status]
                findings = len(result.findings) if outcome == "redacted" else 0
            elif kind == "streaming" and type(result) is StreamingCompatibilityDecision:
                outcome = {
                    "compatible": "allowed",
                    "incompatible": "blocked",
                    "required_failure": "error",
                }[result.status]
                findings = 0
            else:
                outcome = "error"
                findings = 0
        except Exception:
            outcome = "error"
            findings = 0
        if token is not None:
            try:
                self.finish(token, kind, outcome, redaction_findings=findings)
            except Exception:
                pass
        return result

    def snapshot(self) -> DecisionMetricSnapshot:
        hits = self._counts[("lookup", "hit")]
        misses = self._counts[("lookup", "miss")]
        denominator = hits + misses
        return DecisionMetricSnapshot(
            tuple(
                sorted(
                    (kind, outcome, count)
                    for (kind, outcome), count in self._counts.items()
                    if kind in _CACHE_KINDS
                )
            ),
            tuple(
                sorted(
                    (kind, outcome, count)
                    for (kind, outcome), count in self._counts.items()
                    if kind in _GUARDRAIL_KINDS
                )
            ),
            tuple(sorted(self._redactions.items())),
            (
                hits / denominator
                if denominator and hits < MAX_COUNTER and misses < MAX_COUNTER
                else None
            ),
            tuple(
                OperationLatencySnapshot(
                    kind, len(samples), _percentile(samples, 50), _percentile(samples, 95)
                )
                for kind, samples in sorted(self._latencies.items())
            ),
            len(self._active),
            self._dropped_capacity,
            self._rejected_observations,
            self._trace_submission_failures,
        )
