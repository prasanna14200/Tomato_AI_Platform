"""Structural trace contracts, without a telemetry producer or persistence."""

import json
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime, timedelta, timezone

import pytest

from services.gateway.accounting.money import AttemptCost
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability import (
    ActualAttemptEvidence,
    ActualAttemptId,
    RequestCorrelation,
)
from services.gateway.observability.events import (
    MAX_ELAPSED_MS,
    MAX_EVENT_BYTES,
    AccountingOutcomeEvent,
    ActualAttemptEvent,
    AuthenticationEvent,
    CacheDecisionEvent,
    EventId,
    RequestCompletionEvent,
    RequestIngressEvent,
    RoutingDecisionEvent,
    TraceEventError,
    UsageSnapshot,
    parse_event,
    serialize_event,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, 123456, UTC)
TEAM = AuthenticatedTeam("team_test", "Test", "key_test")


def bound():
    return RequestCorrelation.new().bind(TEAM)


def test_event_and_attempt_ids_are_canonical_and_independent():
    event_id = EventId.new()
    attempt_id = ActualAttemptId.new()
    assert len(event_id.value) == len(attempt_id.value) == 32
    assert event_id.value == event_id.value.lower()
    assert event_id != attempt_id
    for bad in ("", "a" * 33, event_id.value.upper(), "0" * 32, True, 12):
        with pytest.raises(ValueError):
            EventId(bad)
        with pytest.raises(ValueError):
            ActualAttemptId(bad)


def test_roundtrip_preserves_identity_and_rejects_unsupported_wire_shapes():
    event = AuthenticationEvent.from_correlation(bound(), timestamp_utc=NOW, outcome="succeeded")
    raw = serialize_event(event)
    assert parse_event(raw) == event
    assert parse_event(raw).event_id is not None
    document = json.loads(raw)
    for key, value in (
        ("schema_version", 2),
        ("event_type", "unknown"),
        ("scope", "attempt"),
        ("outcome", "raw-sensitive-marker"),
    ):
        bad = dict(document, **{key: value})
        with pytest.raises(TraceEventError, match="^invalid trace event$"):
            parse_event(json.dumps(bad).encode())
    with pytest.raises(TraceEventError) as error:
        AuthenticationEvent.from_correlation(
            bound(), timestamp_utc=NOW, outcome="succeeded", api_key="raw-sensitive-marker"
        )
    assert "raw-sensitive-marker" not in str(error.value)
    for malformed in (
        b"{",
        b"\xff",
        raw[:-1] + b',"extra":1}',
        raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1'),
        raw.replace(b'"schema_version":1', b'"schema_version":NaN'),
        b"x" * (MAX_EVENT_BYTES + 1),
    ):
        with pytest.raises(TraceEventError):
            parse_event(malformed)


def test_additive_v1_cache_outcomes_keep_legacy_payload_shape():
    for outcome in (
        "hit",
        "miss",
        "bypass",
        "unavailable",
        "unsafe",
        "write_stored",
        "write_failed",
        "cancelled",
    ):
        event = CacheDecisionEvent.from_correlation(bound(), timestamp_utc=NOW, outcome=outcome)
        raw = serialize_event(event)
        document = json.loads(raw)
        assert document["schema_version"] == 1
        assert set(document) == {
            "schema_version",
            "event_type",
            "scope",
            "event_id",
            "request_id",
            "trace_id",
            "timestamp_utc",
            "team_id",
            "outcome",
        }
        assert parse_event(raw) == event
    with pytest.raises(TraceEventError):
        CacheDecisionEvent.from_correlation(bound(), timestamp_utc=NOW, outcome="unknown")


def test_routing_plan_event_does_not_claim_actual_provider_execution():
    ranked = RoutingDecisionEvent.from_correlation(
        bound(),
        timestamp_utc=NOW,
        strategy="cheapest",
        outcome="ranked",
        estimated_input_tokens=7,
        output_token_limit=256,
        provider="gemini",
        model="model-a",
    )
    empty = RoutingDecisionEvent.from_correlation(
        bound(),
        timestamp_utc=NOW,
        strategy="fastest",
        outcome="empty",
        estimated_input_tokens=7,
        output_token_limit=256,
    )
    assert parse_event(serialize_event(ranked)) == ranked
    assert parse_event(serialize_event(empty)) == empty
    assert empty.provider is None and empty.model is None
    for fields in (
        {
            "strategy": "cheapest",
            "outcome": "ranked",
            "estimated_input_tokens": 7,
            "output_token_limit": 256,
        },
        {
            "strategy": "quality",
            "outcome": "empty",
            "provider": "gemini",
            "model": "model-a",
            "estimated_input_tokens": 7,
            "output_token_limit": 256,
        },
        {
            "strategy": "unknown",
            "outcome": "empty",
            "estimated_input_tokens": 7,
            "output_token_limit": 256,
        },
    ):
        with pytest.raises(TraceEventError):
            RoutingDecisionEvent.from_correlation(bound(), timestamp_utc=NOW, **fields)


def test_ownership_and_event_specific_contradictions():
    anonymous = RequestCorrelation.new()
    ingress = RequestIngressEvent.from_correlation(anonymous, timestamp_utc=NOW, outcome="started")
    assert ingress.team_id is None
    with pytest.raises(TraceEventError):
        AuthenticationEvent.from_correlation(anonymous, timestamp_utc=NOW, outcome="succeeded")
    with pytest.raises(TraceEventError):
        RequestIngressEvent.from_correlation(bound(), timestamp_utc=NOW, outcome="started")
    with pytest.raises(TraceEventError):
        CacheDecisionEvent.from_correlation(
            bound(), timestamp_utc=NOW, outcome="hit", usage=UsageSnapshot(0, 0, 0)
        )
    with pytest.raises(TraceEventError):
        AccountingOutcomeEvent.from_correlation(
            bound(), timestamp_utc=NOW, outcome="uncertain", accounted_cost=AttemptCost(0)
        )
    with pytest.raises(TraceEventError):
        AccountingOutcomeEvent.from_correlation(bound(), timestamp_utc=NOW, outcome="settled")


def test_usage_money_and_immutable_snapshots():
    correlation = bound()
    accounting_evidence = ActualAttemptEvidence.new(
        target=ResolvedTarget("gemini", "model-a"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=correlation,
        team=TEAM,
    )
    evidence = ActualAttemptEvidence.new(
        target=ResolvedTarget("gemini", "model-a"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=correlation,
        team=TEAM,
    )
    unknown = ActualAttemptEvent.from_evidence(
        correlation, evidence, timestamp_utc=NOW, outcome="success", elapsed_ms=0
    )
    zero = replace(unknown, usage_status="known", usage=UsageSnapshot(0, 0, 0))
    assert unknown.usage is None
    assert parse_event(zero.to_bytes()) == zero
    assert zero.usage.total_tokens == 0
    with pytest.raises(FrozenInstanceError):
        zero.usage.total_tokens = 1
    with pytest.raises(TraceEventError):
        UsageSnapshot(True, 0, 1)
    with pytest.raises(TraceEventError):
        UsageSnapshot(1, 1, 1)
    for outcome, field in (("settled", "accounted_cost"), ("uncertain", "held_cost")):
        event = AccountingOutcomeEvent.from_correlation(
            correlation,
            timestamp_utc=NOW,
            outcome=outcome,
            attempt_id=accounting_evidence.attempt_id,
            **{field: AttemptCost(123)},
        )
        assert parse_event(event.to_bytes()) == event
        assert b'"123"' in event.to_bytes()


def test_accounting_attempt_association_is_consistent():
    correlation = bound()
    evidence = ActualAttemptEvidence.new(
        target=ResolvedTarget("gemini", "model-a"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=correlation,
        team=TEAM,
    )
    attempt_id = evidence.attempt_id

    for outcome, field in (
        ("authorized", "held_cost"),
        ("settled", "accounted_cost"),
        ("uncertain", "held_cost"),
    ):
        cost = AttemptCost(123)
        event = AccountingOutcomeEvent.from_correlation(
            correlation,
            timestamp_utc=NOW,
            outcome=outcome,
            attempt_id=attempt_id,
            **{field: cost},
        )
        assert parse_event(event.to_bytes()) == event

    for outcome, field in (
        ("settled", "accounted_cost"),
        ("uncertain", "held_cost"),
    ):
        with pytest.raises(TraceEventError):
            AccountingOutcomeEvent.from_correlation(
                correlation,
                timestamp_utc=NOW,
                outcome=outcome,
                attempt_id=None,
                **{field: AttemptCost(123)},
            )


def test_cross_request_and_cross_team_attempt_evidence_rejected():
    correlation = bound()
    evidence = ActualAttemptEvidence.new(
        target=ResolvedTarget("groq", "model-b"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=correlation,
        team=TEAM,
    )
    other_request = RequestCorrelation.new().bind(TEAM)
    other_team = RequestCorrelation.new().bind(AuthenticatedTeam("team_other", "Test", "key_other"))
    for wrong in (other_request, other_team):
        with pytest.raises(TraceEventError):
            ActualAttemptEvent.from_evidence(wrong, evidence, timestamp_utc=NOW, outcome="started")


def test_strict_time_duration_unicode_and_size():
    correlation = bound()
    for timestamp in (datetime(2026, 1, 1), NOW.astimezone(timezone(timedelta(hours=1)))):
        with pytest.raises(TraceEventError):
            RequestCompletionEvent.from_correlation(
                correlation, timestamp_utc=timestamp, outcome="success", elapsed_ms=1
            )
    for duration in (-1, True, 1.0, float("nan"), MAX_ELAPSED_MS + 1):
        with pytest.raises(TraceEventError):
            RequestCompletionEvent.from_correlation(
                correlation, timestamp_utc=NOW, outcome="success", elapsed_ms=duration
            )
    with pytest.raises(TraceEventError):
        RequestCompletionEvent.from_correlation(
            correlation, timestamp_utc=NOW, outcome="success", elapsed_ms=0, model="\ud800"
        )
    event = RequestCompletionEvent.from_correlation(
        correlation, timestamp_utc=NOW, outcome="success", elapsed_ms=0
    )
    assert len(event.to_bytes()) <= MAX_EVENT_BYTES
    assert parse_event(event.to_bytes()) == event
