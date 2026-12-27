"""Bounded structural trace-event contracts; no runtime emission or storage."""

import json
import re
from dataclasses import MISSING, dataclass, fields
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar
from uuid import uuid4

from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import (
    MAX_ACTUAL_TOKENS_PER_FIELD,
    MAX_ACTUAL_TOTAL_TOKENS,
)
from services.gateway.api.schemas import TokenUsage
from services.gateway.auth.models import validate_identifier

from .attempts import ActualAttemptEvidence, ActualAttemptId
from .correlation import (
    CorrelationError,
    RequestCorrelation,
    RequestId,
    TraceId,
    _validate_uuid4,
)

MAX_EVENT_BYTES = 2_048
MAX_ELAPSED_MS = 86_400_000  # Provisional 24-hour software bound, not a measured SLA.
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z\Z")
_PROVIDER = re.compile(r"[a-z][a-z0-9_-]{0,31}\Z")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}\Z")
_REVISION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_REVISION_DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
_PROMPT_PART = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_ATTEMPT_OUTCOMES = frozenset(
    {
        "started",
        "success",
        "abandoned",
        "deadline_exceeded",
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


class TraceEventError(ValueError):
    def __init__(self) -> None:
        super().__init__("invalid trace event")


def _check(condition: bool) -> None:
    if not condition:
        raise TraceEventError


def _utc(value: datetime) -> str:
    try:
        _check(
            type(value) is datetime
            and value.tzinfo is not None
            and value.utcoffset() == timedelta(0)
        )
        return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    except Exception:
        raise TraceEventError from None


def _parse_utc(raw: Any) -> datetime:
    _check(type(raw) is str and _TIMESTAMP.fullmatch(raw) is not None)
    try:
        value = datetime.fromisoformat(raw[:-1] + "+00:00")
    except ValueError:
        raise TraceEventError from None
    _check(_utc(value) == raw)
    return value


def _duration(value: int) -> None:
    _check(type(value) is int and 0 <= value <= MAX_ELAPSED_MS)


def _team(value: str | None, *, required: bool) -> None:
    if value is None:
        _check(not required)
        return
    try:
        _check(type(value) is str)
        validate_identifier(value)
    except (TypeError, ValueError):
        raise TraceEventError from None


def _target(provider: str, model: str | None = None) -> None:
    _check(
        type(provider) is str and len(provider) <= 32 and _PROVIDER.fullmatch(provider) is not None
    )
    if model is not None:
        _check(type(model) is str and len(model) <= 128 and _MODEL.fullmatch(model) is not None)


@dataclass(frozen=True, slots=True)
class EventId:
    value: str

    def __post_init__(self) -> None:
        try:
            _validate_uuid4(self.value)
        except CorrelationError:
            raise TraceEventError from None

    @classmethod
    def new(cls) -> "EventId":
        return cls(uuid4().hex)


@dataclass(frozen=True, slots=True)
class UsageSnapshot:
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int

    def __post_init__(self) -> None:
        _check(
            type(self.prompt_tokens) is int
            and type(self.completion_tokens) is int
            and type(self.total_tokens) is int
            and 0 <= self.prompt_tokens <= MAX_ACTUAL_TOKENS_PER_FIELD
            and 0 <= self.completion_tokens <= MAX_ACTUAL_TOKENS_PER_FIELD
            and 0 <= self.total_tokens <= MAX_ACTUAL_TOTAL_TOKENS
            and self.total_tokens == self.prompt_tokens + self.completion_tokens
        )

    @classmethod
    def from_validated_usage(cls, value: TokenUsage) -> "UsageSnapshot":
        _check(type(value) is TokenUsage)
        return cls(value.prompt_tokens, value.completion_tokens, value.total_tokens)


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class TraceEventV1:
    event_id: EventId
    request_id: RequestId
    trace_id: TraceId
    timestamp_utc: datetime
    team_id: str | None

    EVENT_TYPE: ClassVar[str] = ""
    SCOPE: ClassVar[str] = "request"

    def __init__(self, **values: Any) -> None:
        declared = {item.name: item for item in fields(type(self))}
        _check(not set(values).difference(declared))
        for name, item in declared.items():
            if name in values:
                value = values[name]
            elif item.default is not MISSING:
                value = item.default
            else:
                raise TraceEventError
            object.__setattr__(self, name, value)
        type(self).__post_init__(self)

    def __post_init__(self) -> None:
        _check(type(self) is not TraceEventV1)
        _check(
            type(self.event_id) is EventId
            and type(self.request_id) is RequestId
            and type(self.trace_id) is TraceId
        )
        _utc(self.timestamp_utc)
        _team(self.team_id, required=False)

    @property
    def event_type(self) -> str:
        return type(self).EVENT_TYPE

    @property
    def scope(self) -> str:
        return type(self).SCOPE

    @classmethod
    def from_correlation(
        cls, correlation: RequestCorrelation, *, timestamp_utc: datetime, **event_fields: Any
    ) -> "TraceEventV1":
        _check(type(correlation) is RequestCorrelation)
        _check(
            not set(event_fields).intersection(
                {"event_id", "request_id", "trace_id", "team_id", "timestamp_utc"}
            )
        )
        try:
            return cls(
                event_id=EventId.new(),
                request_id=correlation.request_id,
                trace_id=correlation.trace_id,
                timestamp_utc=timestamp_utc,
                team_id=correlation.team_id,
                **event_fields,
            )
        except (TypeError, ValueError):
            raise TraceEventError from None

    def to_bytes(self) -> bytes:
        return serialize_event(self)


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class RequestIngressEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "request_ingress"
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _check(self.team_id is None and type(self.outcome) is str and self.outcome == "started")


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class AuthenticationEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "authentication"
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _check(type(self.outcome) is str and self.outcome in {"succeeded", "failed", "unavailable"})
        _check((self.team_id is not None) == (self.outcome == "succeeded"))


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class RPMAdmissionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "rpm_admission"
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(type(self.outcome) is str and self.outcome in {"admitted", "denied", "unavailable"})


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class GuardrailDecisionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "guardrail_decision"
    phase: str
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(type(self.phase) is str and self.phase in {"input", "output", "streaming"})
        allowed = {
            "input": {
                "allowed",
                "blocked_topic",
                "pii_rejected",
                "redacted",
                "bypassed",
                "unavailable",
                "cancelled",
            },
            "output": {
                "allowed",
                "output_rejected",
                "redacted",
                "bypassed",
                "unavailable",
                "cancelled",
            },
            "streaming": {
                "allowed",
                "streaming_protection_unsupported",
                "bypassed",
                "unavailable",
                "cancelled",
            },
        }
        _check(type(self.outcome) is str and self.outcome in allowed[self.phase])


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class CacheDecisionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "cache_decision"
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(
            type(self.outcome) is str
            and self.outcome
            in {
                "hit",
                "miss",
                "bypass",
                "unavailable",
                "unsafe",
                "write_stored",
                "write_failed",
                "cancelled",
            }
        )


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class RoutingDecisionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "routing_decision"
    strategy: str
    outcome: str
    estimated_input_tokens: int
    output_token_limit: int
    provider: str | None = None
    model: str | None = None

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(type(self.strategy) is str and self.strategy in {"cheapest", "fastest", "quality"})
        _check(type(self.outcome) is str and self.outcome in {"ranked", "empty"})
        from services.gateway.routing.estimator import MAX_ESTIMATED_TOKENS

        _check(
            type(self.estimated_input_tokens) is int
            and type(self.output_token_limit) is int
            and 0 <= self.estimated_input_tokens <= MAX_ESTIMATED_TOKENS
            and 0 <= self.output_token_limit <= MAX_ESTIMATED_TOKENS
        )
        _check((self.provider is not None) == (self.model is not None))
        _check((self.provider is None) == (self.outcome == "empty"))
        if self.provider is not None:
            _target(self.provider, self.model)


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class ControlPlaneResolutionEvent(TraceEventV1):
    """One tenant-scoped record of the exact control-plane revision and prompt binding."""

    EVENT_TYPE: ClassVar[str] = "control_plane_resolution"
    snapshot_version: str
    snapshot_digest: str
    prompt_id: str | None = None
    prompt_version: str | None = None

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(
            type(self.snapshot_version) is str
            and _REVISION.fullmatch(self.snapshot_version) is not None
            and type(self.snapshot_digest) is str
            and _REVISION_DIGEST.fullmatch(self.snapshot_digest) is not None
        )
        _check((self.prompt_id is None) == (self.prompt_version is None))
        if self.prompt_id is not None:
            _check(
                type(self.prompt_id) is str
                and _PROMPT_PART.fullmatch(self.prompt_id) is not None
                and type(self.prompt_version) is str
                and _PROMPT_PART.fullmatch(self.prompt_version) is not None
            )


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class ActualAttemptEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "actual_attempt"
    SCOPE: ClassVar[str] = "attempt"
    attempt_id: ActualAttemptId
    attempt_sequence: int
    provider: str
    model: str
    retry: bool
    fallback: bool
    outcome: str
    elapsed_ms: int | None = None
    usage_status: str = "unknown"
    usage: UsageSnapshot | None = None

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(
            type(self.attempt_id) is ActualAttemptId
            and type(self.attempt_sequence) is int
            and 1 <= self.attempt_sequence <= 32
            and type(self.retry) is bool
            and type(self.fallback) is bool
            and (self.attempt_sequence != 1 or not (self.retry or self.fallback))
        )
        _target(self.provider, self.model)
        _check(type(self.outcome) is str and self.outcome in _ATTEMPT_OUTCOMES)
        if self.outcome == "started":
            _check(self.elapsed_ms is None and self.usage_status == "unknown")
        else:
            _check(
                self.elapsed_ms is None
                or (type(self.elapsed_ms) is int and 0 <= self.elapsed_ms <= MAX_ELAPSED_MS)
            )
        _check(
            type(self.usage_status) is str and self.usage_status in {"known", "unknown", "invalid"}
        )
        _check((self.usage is not None) == (self.usage_status == "known"))
        _check(self.usage is None or type(self.usage) is UsageSnapshot)

    @classmethod
    def from_evidence(
        cls,
        correlation: RequestCorrelation,
        evidence: ActualAttemptEvidence,
        *,
        timestamp_utc: datetime,
        outcome: str,
        elapsed_ms: int | None = None,
        usage_status: str = "unknown",
        usage: UsageSnapshot | None = None,
    ) -> "ActualAttemptEvent":
        _check(
            type(correlation) is RequestCorrelation
            and type(evidence) is ActualAttemptEvidence
            and correlation.team_id is not None
            and evidence.team_id == correlation.team_id
            and evidence.request_id == correlation.request_id
            and evidence.trace_id == correlation.trace_id
        )
        return cls.from_correlation(
            correlation,
            timestamp_utc=timestamp_utc,
            attempt_id=evidence.attempt_id,
            attempt_sequence=evidence.sequence,
            provider=evidence.target.provider,
            model=evidence.target.model,
            retry=evidence.retry,
            fallback=evidence.fallback,
            outcome=outcome,
            elapsed_ms=elapsed_ms,
            usage_status=usage_status,
            usage=usage,
        )


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class SyntheticDecisionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "synthetic_decision"
    provider: str
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _target(self.provider)
        _check(type(self.outcome) is str and self.outcome == "synthetic_provider_unavailable")


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class CircuitDecisionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "circuit_decision"
    provider: str
    outcome: str

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _target(self.provider)
        _check(
            type(self.outcome) is str
            and self.outcome in {"admitted", "denied", "probe", "success", "failure", "abandoned"}
        )


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class AccountingOutcomeEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "accounting_outcome"
    outcome: str
    attempt_id: ActualAttemptId | None = None
    accounted_cost: AttemptCost | None = None
    held_cost: AttemptCost | None = None

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(
            type(self.outcome) is str
            and self.outcome
            in {"authorized", "denied", "settled", "uncertain", "released", "unavailable"}
        )
        _check(self.attempt_id is None or type(self.attempt_id) is ActualAttemptId)
        _check(self.accounted_cost is None or type(self.accounted_cost) is AttemptCost)
        _check(self.held_cost is None or type(self.held_cost) is AttemptCost)
        _check(
            (self.attempt_id is not None)
            == (self.outcome in {"authorized", "settled", "uncertain"})
        )
        _check((self.accounted_cost is not None) == (self.outcome == "settled"))
        _check((self.held_cost is not None) == (self.outcome in {"authorized", "uncertain"}))
        _check(self.accounted_cost is None or self.held_cost is None)


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class StreamingLifecycleEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "stream_lifecycle"
    outcome: str
    elapsed_ms: int | None = None

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _team(self.team_id, required=True)
        _check(
            type(self.outcome) is str
            and self.outcome in {"started", "complete", "failed", "disconnected", "cancelled"}
        )
        if self.outcome == "started":
            _check(self.elapsed_ms is None)
        else:
            _duration(self.elapsed_ms)


@dataclass(frozen=True, slots=True, kw_only=True, init=False)
class RequestCompletionEvent(TraceEventV1):
    EVENT_TYPE: ClassVar[str] = "request_finished"
    outcome: str
    elapsed_ms: int

    def __post_init__(self) -> None:
        TraceEventV1.__post_init__(self)
        _duration(self.elapsed_ms)
        _check(
            type(self.outcome) is str
            and self.outcome in {"success", "failed", "cancelled", "disconnected"}
        )
        _check(self.outcome != "success" or self.team_id is not None)


_EVENT_TYPES = {
    item.EVENT_TYPE: item
    for item in (
        RequestIngressEvent,
        AuthenticationEvent,
        RPMAdmissionEvent,
        GuardrailDecisionEvent,
        CacheDecisionEvent,
        RoutingDecisionEvent,
        ControlPlaneResolutionEvent,
        ActualAttemptEvent,
        SyntheticDecisionEvent,
        CircuitDecisionEvent,
        AccountingOutcomeEvent,
        StreamingLifecycleEvent,
        RequestCompletionEvent,
    )
}


def _wire_value(value: Any) -> Any:
    if type(value) in (EventId, RequestId, TraceId, ActualAttemptId):
        return value.value
    if type(value) is datetime:
        return _utc(value)
    if type(value) is UsageSnapshot:
        return {
            "prompt_tokens": value.prompt_tokens,
            "completion_tokens": value.completion_tokens,
            "total_tokens": value.total_tokens,
        }
    if type(value) is AttemptCost:
        return value.to_storage()
    return value


def serialize_event(event: TraceEventV1) -> bytes:
    _check(type(event) in _EVENT_TYPES.values())
    type(event).__post_init__(event)
    data = {item.name: _wire_value(getattr(event, item.name)) for item in fields(event)}
    data.update(schema_version=1, event_type=event.event_type, scope=event.scope)
    try:
        encoded = json.dumps(
            data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeError, RecursionError):
        raise TraceEventError from None
    _check(len(encoded) <= MAX_EVENT_BYTES)
    return encoded


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        _check(key not in result)
        result[key] = value
    return result


def _reject_constant(_value: str) -> None:
    raise TraceEventError


def parse_event(raw: bytes) -> TraceEventV1:
    """Parse untrusted bytes structurally; this never establishes runtime provenance."""
    _check(type(raw) is bytes and 0 < len(raw) <= MAX_EVENT_BYTES)
    try:
        data = json.loads(
            raw.decode("utf-8", errors="strict"),
            object_pairs_hook=_unique_pairs,
            parse_constant=_reject_constant,
        )
        _check(type(data) is dict)
        _check(type(data.get("schema_version")) is int and data["schema_version"] == 1)
        event_type = data.get("event_type")
        _check(type(event_type) is str and event_type in _EVENT_TYPES)
        cls = _EVENT_TYPES[event_type]
        _check(data.get("scope") == cls.SCOPE)
        expected = {item.name for item in fields(cls)} | {"schema_version", "event_type", "scope"}
        _check(set(data) == expected)
        values = {
            name: value
            for name, value in data.items()
            if name not in {"schema_version", "event_type", "scope"}
        }
        values["event_id"] = EventId(values["event_id"])
        values["request_id"] = RequestId(values["request_id"])
        values["trace_id"] = TraceId(values["trace_id"])
        values["timestamp_utc"] = _parse_utc(values["timestamp_utc"])
        if "attempt_id" in values and values["attempt_id"] is not None:
            values["attempt_id"] = ActualAttemptId(values["attempt_id"])
        if "usage" in values and values["usage"] is not None:
            usage = values["usage"]
            _check(
                type(usage) is dict
                and set(usage) == {"prompt_tokens", "completion_tokens", "total_tokens"}
            )
            values["usage"] = UsageSnapshot(**usage)
        for name in ("accounted_cost", "held_cost"):
            if name in values and values[name] is not None:
                values[name] = AttemptCost.from_storage(values[name])
        event = cls(**values)
        _check(serialize_event(event) == raw)
        return event
    except (KeyError, TypeError, ValueError, UnicodeError, RecursionError):
        raise TraceEventError from None
