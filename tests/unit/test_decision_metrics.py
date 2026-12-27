"""Fixed-dimension cache and guardrail operation telemetry."""

import asyncio
from dataclasses import FrozenInstanceError

import pytest
from pydantic import SecretStr

from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.guardrails.cache_storage import (
    CacheEntry,
    CacheInvalidationOutcome,
    CacheReadOutcome,
    CacheWriteOutcome,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.main import create_app
from services.gateway.observability.correlation import (
    bind_authenticated_team,
    enter_correlation,
    exit_correlation,
)
from services.gateway.observability.decision_metrics import (
    MAX_COUNTER,
    DecisionMetricConfig,
    DecisionMetricError,
    DecisionMetrics,
)
from services.gateway.observability.events import parse_event
from services.gateway.observability.queue import BoundedTraceQueue, TraceQueueConfig
from shared.config import Settings


class Tick:
    def __init__(self):
        self.value = 0

    def __call__(self):
        return self.value


def counts(snapshot, category="cache"):
    rows = snapshot.cache_outcomes if category == "cache" else snapshot.guardrail_outcomes
    return {(kind, outcome): count for kind, outcome, count in rows}


def test_strict_configuration_empty_snapshot_and_immutable_contract():
    metrics = DecisionMetrics()
    snapshot = metrics.snapshot()
    assert snapshot.cache_lookup_hit_rate is None
    assert snapshot.active == 0
    assert len(snapshot.latency) == 8
    with pytest.raises(FrozenInstanceError):
        snapshot.active = 1
    for kwargs in (
        {"max_active": True},
        {"max_active": 0},
        {"observations_per_operation": 257},
        {"max_total_observations": 7},
        {"observations_per_operation": 256, "max_total_observations": 1024},
    ):
        with pytest.raises(DecisionMetricError):
            DecisionMetricConfig(**kwargs)


def test_exact_ownership_invalid_observation_and_capacity():
    metrics = DecisionMetrics(DecisionMetricConfig(max_active=1))
    token = metrics.begin("lookup")
    assert token is not None
    assert metrics.begin("lookup") is None
    assert metrics.snapshot().dropped_capacity == 1
    assert not metrics.finish(object(), "lookup", "hit")
    assert not metrics.finish(token, "write", "stored")
    assert not metrics.finish(token, "lookup", "not-a-status")
    assert metrics.snapshot().active == 1
    assert metrics.finish(token, "lookup", "miss")
    assert not metrics.finish(token, "lookup", "hit")
    assert counts(metrics.snapshot())[("lookup", "miss")] == 1
    assert metrics.snapshot().active == 0


def test_duplicate_write_completion_is_rejected_without_second_count():
    metrics = DecisionMetrics()
    owner = metrics.begin("write")
    assert metrics.finish(owner, "write", "stored")
    assert not metrics.finish(owner, "write", "stored")
    assert counts(metrics.snapshot())[("write", "stored")] == 1
    assert metrics.snapshot().active == 0


@pytest.mark.asyncio
async def test_cache_hit_rate_excludes_bypass_errors_and_unsafe_evidence():
    metrics = DecisionMetrics()

    async def result(value):
        return value

    hit = CacheReadOutcome("hit", "hit", object.__new__(CacheEntry))
    miss = CacheReadOutcome("miss", "not_found", None)
    unsafe = CacheReadOutcome("unsafe", "invalid_entry", None)
    unavailable = CacheReadOutcome("unavailable", "redis_timeout", None)
    metrics.bypass_cache()
    assert metrics.snapshot().cache_lookup_hit_rate is None
    for value in (hit, miss, unsafe, unavailable):
        assert await metrics.run_cache("lookup", lambda value=value: result(value)) is value
    snapshot = metrics.snapshot()
    assert snapshot.cache_lookup_hit_rate == 0.5
    row = counts(snapshot)
    assert (row[("lookup", "hit")], row[("lookup", "miss")]) == (1, 1)
    assert row[("lookup", "unsafe")] == row[("lookup", "error")] == 1
    assert row[("decision", "bypass")] == 1


@pytest.mark.asyncio
async def test_write_and_invalidation_outcomes_are_actual_operations():
    metrics = DecisionMetrics()

    async def stored():
        return CacheWriteOutcome("stored", "stored")

    async def uncertain():
        return CacheWriteOutcome("uncertain", "redis_timeout")

    async def invalidated():
        return CacheInvalidationOutcome("invalidated", "deleted")

    async def not_current():
        return CacheInvalidationOutcome("not_current", "not_current")

    assert (await metrics.run_cache("write", stored)).status == "stored"
    assert (await metrics.run_cache("write", uncertain)).status == "uncertain"
    assert (await metrics.run_cache("invalidate", invalidated)).status == "invalidated"
    assert (await metrics.run_cache("invalidate", not_current)).status == "not_current"
    row = counts(metrics.snapshot())
    assert row[("write", "stored")] == row[("write", "error")] == 1
    assert row[("invalidate", "invalidated")] == row[("invalidate", "not_current")] == 1
    assert metrics.snapshot().cache_lookup_hit_rate is None


@pytest.mark.asyncio
async def test_guardrail_phases_and_evaluation_error_are_separate():
    metrics = DecisionMetrics()

    async def allowed():
        return GuardrailInputDecision(True, "allowed", "v1")

    async def blocked():
        return GuardrailInputDecision(False, "blocked_topic", "v1")

    async def failed():
        raise ValueError("synthetic-sensitive-marker")

    await metrics.run_guardrail("input_topic", allowed)
    await metrics.run_guardrail("input_topic", blocked)
    with pytest.raises(ValueError):
        await metrics.run_guardrail("input_topic", failed)
    metrics.bypass_guardrail("output_pii")
    row = counts(metrics.snapshot(), "guardrail")
    assert row[("input_topic", "allowed")] == 1
    assert row[("input_topic", "blocked")] == 1
    assert row[("input_topic", "error")] == 1
    assert row[("output_pii", "bypassed")] == 1


def test_monotonic_nearest_rank_eviction_and_counter_saturation():
    clock = Tick()
    metrics = DecisionMetrics(DecisionMetricConfig(observations_per_operation=3), clock_ns=clock)
    for duration in (1, 2, 2, 9):
        token = metrics.begin("lookup")
        assert token is not None
        clock.value += duration * 1_000_000
        assert metrics.finish(token, "lookup", "miss")
    row = next(item for item in metrics.snapshot().latency if item.operation == "lookup")
    assert (row.observations, row.p50_ms, row.p95_ms) == (3, 2.0, 9.0)
    metrics._counts[("lookup", "miss")] = MAX_COUNTER
    token = metrics.begin("lookup")
    assert metrics.finish(token, "lookup", "miss")
    assert counts(metrics.snapshot())[("lookup", "miss")] == MAX_COUNTER
    clock.value = -1
    token = metrics.begin("lookup")
    assert token is None


def test_bypass_decisions_do_not_fabricate_operation_latency():
    clock = Tick()
    metrics = DecisionMetrics(clock_ns=clock)
    metrics.bypass_cache()
    metrics.bypass_guardrail("output_pii")
    latency = {item.operation: item for item in metrics.snapshot().latency}
    assert latency["decision"].observations == 0
    assert latency["output_pii"].observations == 0
    assert counts(metrics.snapshot())[("decision", "bypass")] == 1
    assert counts(metrics.snapshot(), "guardrail")[("output_pii", "bypassed")] == 1


def test_saturated_lookup_counts_have_unavailable_hit_rate():
    metrics = DecisionMetrics()
    metrics._counts[("lookup", "hit")] = MAX_COUNTER
    metrics._counts[("lookup", "miss")] = 1
    assert metrics.snapshot().cache_lookup_hit_rate is None


def test_bad_completion_clock_releases_ownership_without_latency():
    clock = Tick()
    metrics = DecisionMetrics(clock_ns=clock)
    owner = metrics.begin("lookup")
    clock.value = -1
    assert metrics.finish(owner, "lookup", "miss")
    assert metrics.snapshot().active == 0
    assert metrics.snapshot().rejected_observations == 1
    assert (
        next(item for item in metrics.snapshot().latency if item.operation == "lookup").observations
        == 0
    )


@pytest.mark.asyncio
async def test_optional_metric_failure_and_cancellation_preserve_operation():
    metrics = DecisionMetrics()
    calls = []

    async def operation():
        calls.append("called")
        return CacheReadOutcome("miss", "not_found", None)

    def broken(_kind):
        raise ValueError("synthetic-sensitive-marker")

    metrics.begin = broken
    result = await metrics.run_cache("lookup", operation)
    assert result.status == "miss" and calls == ["called"]

    blocked = GuardrailInputDecision(False, "blocked_topic", "v1")

    async def blocked_operation():
        return blocked

    assert await metrics.run_guardrail("input_topic", blocked_operation) is blocked

    original = ValueError("synthetic-sensitive-marker")

    async def failing_operation():
        raise original

    with pytest.raises(ValueError) as raised:
        await metrics.run_cache("lookup", failing_operation)
    assert raised.value is original
    with pytest.raises(ValueError) as raised:
        await metrics.run_guardrail("input_topic", failing_operation)
    assert raised.value is original

    metrics = DecisionMetrics()
    entered = asyncio.Event()

    async def waiting():
        entered.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(metrics.run_cache("lookup", waiting))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert metrics.snapshot().active == 0
    assert counts(metrics.snapshot())[("lookup", "cancelled")] == 1


@pytest.mark.asyncio
async def test_invalid_returned_evidence_cannot_change_operation_result():
    metrics = DecisionMetrics()
    read = CacheReadOutcome("miss", "not_found", None)
    object.__setattr__(read, "status", "unexpected")
    topic = GuardrailInputDecision(True, "allowed", "v1")
    object.__setattr__(topic, "allowed", "unexpected")

    async def result(value):
        return value

    assert await metrics.run_cache("lookup", lambda: result(read)) is read
    assert await metrics.run_guardrail("input_topic", lambda: result(topic)) is topic
    assert counts(metrics.snapshot())[("lookup", "error")] == 1
    assert counts(metrics.snapshot(), "guardrail")[("input_topic", "error")] == 1
    assert metrics.snapshot().active == 0


@pytest.mark.asyncio
async def test_trace_events_use_bound_team_and_queue_overflow_is_independent():
    queue = BoundedTraceQueue(TraceQueueConfig(max_queued_events=1))
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    team = AuthenticatedTeam("team_a", "Synthetic team", "key_a")
    try:
        bound = bind_authenticated_team(scope, team)
        lookup = metrics.begin("lookup")
        assert metrics.finish(lookup, "lookup", "miss")
        pii = metrics.begin("input_pii")
        assert metrics.finish(pii, "input_pii", "redacted", redaction_findings=1)
        lease = await queue.acquire()
        assert lease is not None
        event = parse_event(lease.payload)
        assert event.event_type == "cache_decision"
        assert event.outcome == "miss"
        assert event.team_id == team.team_id
        assert event.request_id == bound.request_id
        assert metrics.snapshot().trace_submission_failures == 1
        assert counts(metrics.snapshot(), "guardrail")[("input_pii", "redacted")] == 1
        assert queue.complete(lease)
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_guardrail_redaction_event_serializes_with_fixed_sanitized_fields():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Synthetic team", "key_a"))
        owner = metrics.begin("output_pii")
        assert metrics.finish(owner, "output_pii", "redacted", redaction_findings=1)
        lease = await queue.acquire()
        assert lease is not None
        event = parse_event(lease.payload)
        assert (event.phase, event.outcome) == ("output", "redacted")
        assert b"synthetic-sensitive-marker" not in lease.payload
        assert queue.complete(lease)
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_guardrail_block_and_failure_trace_outcomes_are_fixed():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Synthetic team", "key_a"))
        blocked = metrics.begin("input_topic")
        failed = metrics.begin("input_pii")
        assert metrics.finish(blocked, "input_topic", "blocked")
        assert metrics.finish(failed, "input_pii", "error")
        leases = [await queue.acquire(), await queue.acquire()]
        assert all(lease is not None for lease in leases)
        events = [parse_event(lease.payload) for lease in leases]
        assert [(event.phase, event.outcome) for event in events] == [
            ("input", "blocked_topic"),
            ("input", "unavailable"),
        ]
        assert all(queue.complete(lease) for lease in leases)
    finally:
        exit_correlation(scope, token)


def test_trace_submission_failure_preserves_completed_measurement():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Synthetic team", "key_a"))

        def broken_submit(_event):
            raise ValueError("synthetic-sensitive-marker")

        queue.submit = broken_submit
        owner = metrics.begin("lookup")
        assert metrics.finish(owner, "lookup", "miss")
        assert metrics.snapshot().active == 0
        assert metrics.snapshot().trace_submission_failures == 1
        assert "synthetic-sensitive-marker" not in repr(metrics.snapshot())
    finally:
        exit_correlation(scope, token)


def test_unsafe_cache_lookup_and_backend_failure_have_distinct_trace_outcomes():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Synthetic team", "key_a"))
        unsafe = metrics.begin("lookup")
        assert metrics.finish(unsafe, "lookup", "unsafe")
        assert queue.snapshot().queued_events == 1
        error = metrics.begin("lookup")
        assert metrics.finish(error, "lookup", "error")
        assert queue.snapshot().queued_events == 2
        first = queue.acquire_nowait()
        second = queue.acquire_nowait()
        assert first is not None and second is not None
        assert [parse_event(item.payload).outcome for item in (first, second)] == [
            "unsafe",
            "unavailable",
        ]
        assert queue.complete(first) and queue.complete(second)
        assert counts(metrics.snapshot())[("lookup", "unsafe")] == 1
    finally:
        exit_correlation(scope, token)


def test_cache_write_and_guardrail_cancellation_have_sanitized_trace_outcomes():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Synthetic team", "key_a"))
        for kind, outcome in (
            ("write", "stored"),
            ("write", "error"),
            ("input_pii", "cancelled"),
        ):
            owner = metrics.begin(kind)
            assert metrics.finish(owner, kind, outcome)
        leases = [queue.acquire_nowait() for _ in range(3)]
        assert all(item is not None for item in leases)
        assert [
            (parse_event(item.payload).event_type, parse_event(item.payload).outcome)
            for item in leases
        ] == [
            ("cache_decision", "write_stored"),
            ("cache_decision", "write_failed"),
            ("guardrail_decision", "cancelled"),
        ]
        assert all(queue.complete(item) for item in leases)
    finally:
        exit_correlation(scope, token)


def test_invalid_redaction_evidence_does_not_consume_valid_ownership():
    metrics = DecisionMetrics()
    owner = metrics.begin("input_pii")
    assert not metrics.finish(owner, "input_pii", "allowed", redaction_findings=1)
    assert metrics.snapshot().active == 1
    assert metrics.finish(owner, "input_pii", "redacted", redaction_findings=1)
    assert dict(metrics.snapshot().redaction_findings)["input_pii"] == 1


def test_unsupported_phase_outcome_preserves_valid_ownership():
    metrics = DecisionMetrics()
    owner = metrics.begin("streaming")
    assert not metrics.finish(owner, "streaming", "redacted")
    assert metrics.snapshot().active == 1
    assert metrics.finish(owner, "streaming", "allowed")


def test_large_valid_redaction_count_releases_owned_measurement():
    metrics = DecisionMetrics()
    owner = metrics.begin("input_pii")
    assert metrics.finish(owner, "input_pii", "redacted", redaction_findings=1025)
    assert metrics.snapshot().active == 0
    assert dict(metrics.snapshot().redaction_findings)["input_pii"] == 1025


@pytest.mark.asyncio
async def test_application_owns_metrics_once_and_ordinary_bootstrap_is_disabled():
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
    )
    metrics = DecisionMetrics()
    first = create_app(settings=settings, decision_metrics=metrics)
    second = create_app(settings=settings, decision_metrics=metrics)
    async with first.router.lifespan_context(first):
        assert first.state.decision_metrics is metrics
        with pytest.raises(DecisionMetricError):
            async with second.router.lifespan_context(second):
                pass
    assert first.state.decision_metrics is None
    normal = create_app(settings=settings)
    async with normal.router.lifespan_context(normal):
        assert normal.state.decision_metrics is None

    queue = BoundedTraceQueue()
    mismatched = DecisionMetrics(trace_queue=queue)
    with pytest.raises(ValueError, match="decision metrics queue must match"):
        create_app(
            settings=settings,
            trace_queue=BoundedTraceQueue(),
            decision_metrics=mismatched,
        )
