"""Deterministic process-local provider telemetry contracts and executor boundaries."""

import asyncio
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest
from pydantic import SecretStr
from test_routing_executor import (
    TEST_TEAM,
    Adapter,
    chunk,
    complete,
    response,
    setup,
    stream,
)

from services.gateway.accounting.money import AttemptCost
from services.gateway.api.schemas import ChatCompletionChunk, TokenUsage
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.observability.attempts import ActualAttemptEvidence, ActualAttemptId
from services.gateway.observability.correlation import (
    bind_authenticated_team,
    current_correlation,
    enter_correlation,
    exit_correlation,
)
from services.gateway.observability.events import ActualAttemptEvent, UsageSnapshot, parse_event
from services.gateway.observability.metrics import (
    MAX_COUNTER,
    MAX_TELEMETRY_EXPENDITURE_UNITS,
    ProviderMetricConfig,
    ProviderMetricError,
    ProviderMetrics,
)
from services.gateway.observability.queue import BoundedTraceQueue, TraceQueueConfig
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.chaos import ChaosDirective
from services.gateway.routing.executor import ExecutionAuthorizationError
from shared.config import Settings

TARGET = ResolvedTarget("gemini", "model-a")


class Tick:
    def __init__(self):
        self.value = 0

    def __call__(self):
        return self.value


def evidence(*, retry=False, fallback=False, sequence=1):
    return ActualAttemptEvidence(ActualAttemptId.new(), TARGET, sequence, retry, fallback)


def test_configuration_and_empty_snapshot():
    config = ProviderMetricConfig((TARGET,))
    snapshot = ProviderMetrics(config).snapshot()
    row = snapshot.series[0]
    assert (row.attempts, row.active, row.completed_observations) == (0, 0, 0)
    assert (row.p50_ms, row.p95_ms, row.success_rate, row.failure_rate) == (None, None, None, None)
    assert snapshot.active == 0
    with pytest.raises(FrozenInstanceError):
        row.attempts = 5
    metrics = ProviderMetrics(config)
    with pytest.raises(ProviderMetricError):
        metrics.claim_application(None)
    metrics.claim_application(object())
    with pytest.raises(ProviderMetricError):
        metrics.claim_application(object())
    for kwargs in (
        {"max_series": True},
        {"max_active": 0},
        {"observations_per_series": 257},
        {"max_series": 32, "observations_per_series": 256},
        {"max_series": 2, "observations_per_series": 2, "max_total_observations": 4},
        {"targets": (TARGET, TARGET)},
        {"targets": (ResolvedTarget("untrusted.provider", "model-a"),)},
    ):
        with pytest.raises(ProviderMetricError):
            ProviderMetricConfig(**({"targets": (TARGET,)} | kwargs))


def test_exact_percentiles_eviction_rates_and_token_ownership():
    clock = Tick()
    metrics = ProviderMetrics(
        ProviderMetricConfig(
            (TARGET,), max_series=1, observations_per_series=3, max_total_observations=48
        ),
        clock_ns=clock,
    )
    for duration in (1, 2, 2, 9):
        item = evidence()
        token = metrics.begin(item)
        assert token is not None
        clock.value += duration * 1_000_000
        assert metrics.finish(token, item, "success")
        assert not metrics.finish(token, item, "success")
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.successes, row.active) == (4, 4, 0)
    assert (row.completed_observations, row.p50_ms, row.p95_ms) == (3, 2.0, 9.0)
    assert (row.success_rate, row.failure_rate) == (1.0, 0.0)
    foreign = evidence()
    owned = evidence(retry=True, fallback=False, sequence=2)
    token = metrics.begin(owned)
    assert not metrics.finish(token, foreign, "failure")
    assert metrics.snapshot().active == 1
    assert metrics.finish(token, owned, "cancelled")
    row = metrics.snapshot().series[0]
    assert (row.cancelled, row.retries, row.fallbacks) == (1, 1, 0)
    assert (row.retry_rate, row.fallback_rate) == (0.2, 0.0)
    assert row.success_rate == 1.0  # Cancellation is outside the known-outcome denominator.


def test_duplicate_begin_is_rejected_and_event_contract_allows_independent_flags():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence()
    first = metrics.begin(item)
    assert first is not None
    assert metrics.begin(item) is None
    assert metrics.snapshot().series[0].attempts == 1
    assert metrics.finish(first, item, "success")

    overlapping = evidence(retry=True, fallback=True, sequence=3)
    overlapping_token = metrics.begin(overlapping)
    assert overlapping_token is not None
    assert metrics.finish(overlapping_token, overlapping, "success")
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.retries, row.fallbacks) == (2, 1, 1)


def test_invalid_duration_terminal_event_validates_and_serializes():
    from datetime import UTC, datetime

    from services.gateway.observability.events import ActualAttemptEvent

    scope = {"type": "http", "state": {}}
    lease = enter_correlation(scope)
    try:
        correlation = bind_authenticated_team(scope, TEST_TEAM)
        item = ActualAttemptEvidence.new(
            target=TARGET,
            sequence=1,
            retry=False,
            fallback=False,
            correlation=current_correlation(),
            team=TEST_TEAM,
        )
        terminal = ActualAttemptEvent.from_evidence(
            correlation,
            item,
            timestamp_utc=datetime.now(UTC),
            outcome="success",
            elapsed_ms=None,
        )
        payload = terminal.to_bytes()
        assert parse_event(payload).elapsed_ms is None
    finally:
        exit_correlation(scope, lease)


def test_uninvoked_usage_and_expenditure_are_rejected():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence()
    assert not metrics.observe_usage(
        item,
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1),
    )
    assert not metrics.observe_expenditure(item, "validated", AttemptCost(123))
    assert metrics.usage_expenditure_snapshot().retained_usage_owners == 0
    assert metrics.usage_expenditure_snapshot().retained_expenditure_owners == 0


def test_usage_and_expenditure_ownership_and_duplicate_observation():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence()
    usage = TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5)
    item_token = metrics.begin(item)
    assert item_token is not None
    assert metrics.observe_usage(item, usage)
    assert not metrics.observe_usage(item, usage)
    assert not metrics.observe_usage_evidence(item, usage)
    zero = TokenUsage(prompt_tokens=0, completion_tokens=0, total_tokens=0)
    zero_item = evidence(sequence=2)
    zero_token = metrics.begin(zero_item)
    assert zero_token is not None
    assert metrics.observe_usage(zero_item, zero)
    unknown_item = evidence(sequence=3)
    unknown_token = metrics.begin(unknown_item)
    assert unknown_token is not None
    assert metrics.observe_usage(unknown_item, None)
    malformed_item = evidence(sequence=4)
    malformed_token = metrics.begin(malformed_item)
    assert malformed_token is not None
    assert metrics.observe_usage(malformed_item, "malformed")

    cost = AttemptCost(123)
    assert metrics.observe_expenditure(item, "validated", cost)
    assert not metrics.observe_expenditure(item, "settled", cost)
    snapshot = metrics.usage_expenditure_snapshot()
    row = snapshot.series[0]
    assert (row.usage_observations, row.known_usage, row.unknown_usage, row.invalid_usage) == (
        4,
        2,
        1,
        1,
    )
    assert (row.prompt_tokens, row.completion_tokens, row.total_tokens) == (2, 3, 5)
    assert row.validated_expenditure_units == 123
    assert snapshot.retained_usage_owners == 4
    assert snapshot.retained_expenditure_owners == 1


def test_uninvoked_evidence_rejects_usage_and_expenditure():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence(sequence=1)
    assert not metrics.observe_usage(
        item,
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1),
    )
    assert not metrics.observe_expenditure(item, "validated", AttemptCost(123))


def test_expenditure_missing_cost_and_unavailable_cost_are_rejected():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence()
    item_token = metrics.begin(item)
    assert item_token is not None
    assert not metrics.observe_expenditure(item, "settled", None)
    assert not metrics.observe_expenditure(item, "unavailable", AttemptCost(1))
    assert metrics.observe_expenditure(item, "unavailable", None)


@pytest.mark.asyncio
async def test_json_success_observes_usage_in_executor():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    usage = TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5)
    first.actions = [response("model-a").model_copy(update={"usage": usage})]
    await complete(executor, candidates, ordered=("gemini",))
    row = metrics.usage_expenditure_snapshot().series[0]
    assert (row.known_usage, row.prompt_tokens, row.completion_tokens, row.total_tokens) == (
        1,
        2,
        3,
        5,
    )


@pytest.mark.asyncio
async def test_stream_success_observes_usage_once():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    usage_chunk = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [],
            "usage": {"prompt_tokens": 4, "completion_tokens": 6, "total_tokens": 10},
        }
    )

    async def provider_stream(_request, *, model):
        yield chunk(model, finish="stop")
        yield usage_chunk

    first.stream = provider_stream
    output = stream(executor, candidates, ordered=("gemini",))
    received = [item async for item in output]
    assert len(received) == 2
    row = metrics.usage_expenditure_snapshot().series[0]
    assert (row.known_usage, row.prompt_tokens, row.completion_tokens, row.total_tokens) == (
        1,
        4,
        6,
        10,
    )


def test_terminal_finish_observes_usage_and_validated_expenditure():
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    item = evidence()
    token = metrics.begin(item)
    usage = TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5)
    assert metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    snapshot = metrics.usage_expenditure_snapshot()
    row = snapshot.series[0]
    assert row.known_usage == 1
    assert (row.prompt_tokens, row.completion_tokens, row.total_tokens) == (2, 3, 5)
    assert row.validated_expenditure_units == 123


def test_genuine_usage_eviction_replay_requires_lifecycle_ownership():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    first = evidence(sequence=1)
    first_token = metrics.begin(first)
    assert first_token is not None
    assert metrics.observe_usage(
        first, TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1)
    )
    assert metrics.finish(first_token, first, "success")
    for number in range(1024):
        extra = evidence(sequence=(number % 32) + 1)
        extra_token = metrics.begin(extra)
        assert extra_token is not None
        assert metrics.observe_usage(
            extra,
            TokenUsage(prompt_tokens=0, completion_tokens=0, total_tokens=0),
        )
        assert metrics.finish(extra_token, extra, "success")
    assert not metrics.observe_usage(
        first, TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1)
    )
    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.prompt_tokens == 1


def test_genuine_expenditure_eviction_replay_requires_lifecycle_ownership():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    first = evidence(sequence=1)
    first_token = metrics.begin(first)
    assert first_token is not None
    assert metrics.observe_expenditure(first, "validated", AttemptCost(123))
    assert metrics.finish(first_token, first, "success")
    for number in range(1024):
        extra = evidence(sequence=(number % 32) + 1)
        extra_token = metrics.begin(extra)
        assert extra_token is not None
        assert metrics.observe_expenditure(extra, "unavailable", None)
        assert metrics.finish(extra_token, extra, "success")
    assert not metrics.observe_expenditure(first, "validated", AttemptCost(123))


def test_runtime_terminal_finish_prevents_replay_after_window_eviction():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    item = evidence(sequence=1)
    token = metrics.begin(item)
    usage = TokenUsage(prompt_tokens=1, completion_tokens=1, total_tokens=2)
    assert metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    for number in range(1024):
        extra = evidence(sequence=(number % 32) + 1)
        extra_token = metrics.begin(extra)
        assert extra_token is not None
        assert metrics.finish(extra_token, extra, "unknown")
    assert not metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.known_usage == 1
    assert row.validated_expenditure_units == 123


def test_expenditure_category_transition_is_not_supported():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    item = evidence(sequence=1)
    token = metrics.begin(item)
    assert metrics.finish(
        token,
        item,
        "success",
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    assert not metrics.observe_expenditure(item, "settled", AttemptCost(123))
    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.validated_expenditure_units == 123
    assert row.settled_expenditure_units == 0
    for number in range(1024):
        extra = evidence(sequence=(number % 32) + 1)
        extra_token = metrics.begin(extra)
        assert extra_token is not None
        assert metrics.observe_expenditure(extra, "unavailable", None)
        assert metrics.finish(extra_token, extra, "unknown")
    replay_token = metrics.begin(item)
    assert replay_token is not None
    assert metrics.observe_expenditure(item, "validated", AttemptCost(123))
    assert metrics.finish(replay_token, item, "success")


def test_terminal_replay_after_window_eviction_requires_lifecycle_ownership():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    item = evidence()
    token = metrics.begin(item)
    usage = TokenUsage(prompt_tokens=1, completion_tokens=1, total_tokens=2)
    assert metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    for number in range(1024):
        metrics.observe_usage(
            evidence(sequence=(number % 32) + 1),
            TokenUsage(prompt_tokens=0, completion_tokens=0, total_tokens=0),
        )
        metrics.observe_expenditure(
            evidence(sequence=(number % 32) + 1),
            "unavailable",
            None,
        )
    assert not metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.known_usage == 1
    assert row.validated_expenditure_units == 123


def test_failed_and_cancelled_terminal_usage_is_unknown_and_expenditure_unavailable():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))

    failed = evidence(sequence=1)
    failed_token = metrics.begin(failed)
    assert metrics.finish(
        failed_token,
        failed,
        "provider_timeout",
        usage=None,
        expenditure_status="unavailable",
    )

    cancelled = evidence(sequence=2)
    cancelled_token = metrics.begin(cancelled)
    assert metrics.finish(
        cancelled_token,
        cancelled,
        "cancelled",
        usage=None,
        expenditure_status="unavailable",
    )

    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.unknown_usage == 2
    assert row.unknown_expenditure == 2
    assert row.known_usage == 0


def test_double_terminal_usage_and_expenditure_is_not_double_counted():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    item = evidence()
    token = metrics.begin(item)
    usage = TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5)
    assert metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    assert not metrics.finish(
        token,
        item,
        "success",
        usage=usage,
        expenditure_status="validated",
        expenditure_cost=AttemptCost(123),
    )
    row = metrics.usage_expenditure_snapshot().series[0]
    assert (row.known_usage, row.prompt_tokens, row.completion_tokens, row.total_tokens) == (
        1,
        2,
        3,
        5,
    )
    assert row.validated_expenditure_units == 123


def test_usage_expenditure_capacity_and_monetary_saturation():
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_series=1))
    for number in range(1025):
        item = evidence(sequence=(number % 32) + 1)
        token = metrics.begin(item)
        assert token is not None
        assert metrics.observe_usage(item, None)
        assert metrics.finish(token, item, "success")
    snapshot = metrics.usage_expenditure_snapshot()
    assert snapshot.retained_usage_owners == 1024

    item = evidence(sequence=1)
    cost = AttemptCost(123)
    item_token = metrics.begin(item)
    assert item_token is not None
    assert metrics.observe_expenditure(item, "settled", cost)
    assert metrics.finish(item_token, item, "success")
    internal = metrics._usage_expenditure_series[(TARGET.provider, TARGET.model)]
    internal.settled_expenditure_units = MAX_TELEMETRY_EXPENDITURE_UNITS
    second = evidence(sequence=2)
    second_token = metrics.begin(second)
    assert second_token is not None
    assert metrics.observe_expenditure(second, "settled", cost)
    assert metrics.finish(second_token, second, "success")
    row = metrics.usage_expenditure_snapshot().series[0]
    assert row.settled_expenditure_units == MAX_TELEMETRY_EXPENDITURE_UNITS


def test_capacity_unknown_durations_and_counter_saturation():
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_active=1), clock_ns=clock)
    first = evidence()
    token = metrics.begin(first)
    dropped = evidence()
    dropped_token = metrics.begin(dropped)
    assert dropped_token is not None
    assert metrics.snapshot().dropped_capacity == 1
    fully_rejected = evidence()
    assert metrics.begin(fully_rejected) is None
    assert not metrics.finish(dropped_token, fully_rejected, "success")
    assert (
        metrics.begin(
            ActualAttemptEvidence(
                ActualAttemptId.new(), ResolvedTarget("groq", "m"), 1, False, False
            )
        )
        is None
    )
    assert metrics.snapshot().rejected_dimension == 1
    clock.value = -1
    assert metrics.finish(token, first, "unknown")
    assert metrics.finish(dropped_token, dropped, "success")
    assert not metrics.finish(dropped_token, dropped, "success")
    row = metrics.snapshot().series[0]
    assert (row.unknown, row.completed_observations, row.active) == (1, 0, 0)
    assert (row.success_rate, row.failure_rate) == (1.0, 0.0)
    metrics._diagnostics["dropped_capacity"] = MAX_COUNTER
    metrics._count("dropped_capacity")
    assert metrics.snapshot().dropped_capacity == MAX_COUNTER
    metrics._series[(TARGET.provider, TARGET.model)].attempts = MAX_COUNTER
    clock.value = 0
    second = evidence()
    second_token = metrics.begin(second)
    assert second_token is not None
    assert metrics.snapshot().series[0].attempts == MAX_COUNTER
    assert metrics.finish(second_token, second, "success")


@pytest.mark.asyncio
async def test_json_success_observes_validated_usage_without_financial_settlement():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    usage = TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5)
    result = response("model-a").model_copy(update={"usage": usage})
    first.actions = [result]
    await complete(executor, candidates, ordered=("gemini",))
    snapshot = metrics.usage_expenditure_snapshot()
    row = snapshot.series[0]
    assert (row.known_usage, row.prompt_tokens, row.completion_tokens, row.total_tokens) == (
        1,
        2,
        3,
        5,
    )
    assert row.validated_expenditure_units == 0
    assert row.unknown_expenditure == 1


@pytest.mark.asyncio
async def test_json_attempts_count_only_actual_adapter_invocations():
    executor, _, _, _, first, second, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(
        ProviderMetricConfig((TARGET, ResolvedTarget("groq", "model-b"))),
        clock_ns=clock,
    )
    executor._provider_metrics = metrics
    first.actions = [ProviderTimeoutError("gemini"), response("model-a")]
    output = await complete(executor, candidates, ordered=("gemini",))
    assert [item.outcome for item in output.attempts] == ["provider_timeout", "success"]
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.failures, row.successes, row.retries) == (2, 1, 1, 1)
    assert dict(row.failure_outcomes)["provider_timeout"] == 1
    assert (first.calls, second.calls, metrics.snapshot().active) == (2, 0, 0)


@pytest.mark.asyncio
async def test_json_attempt_latency_uses_injected_monotonic_nanoseconds():
    executor, _, _, _, first, _, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    executor._provider_metrics = metrics

    async def invoke():
        clock.value = 3_250_000
        return response("model-a")

    first.actions = [invoke]
    await complete(executor, candidates, ordered=("gemini",))
    row = metrics.snapshot().series[0]
    assert (row.p50_ms, row.p95_ms) == (3.25, 3.25)


@pytest.mark.asyncio
async def test_retry_and_fallback_count_only_actual_invocations():
    executor, _, _, _, first, second, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET, ResolvedTarget("groq", "model-b"))))
    executor._provider_metrics = metrics
    first.actions = [ProviderTimeoutError("gemini"), ProviderTimeoutError("gemini")]
    second.actions = [ProviderTimeoutError("groq"), response("model-b")]
    result = await complete(executor, candidates)
    assert len(result.attempts) == 4
    assert len({item.actual_attempt.attempt_id for item in result.attempts}) == 4
    gemini, groq = metrics.snapshot().series
    assert (gemini.attempts, gemini.failures, gemini.retries, gemini.fallbacks) == (2, 2, 1, 0)
    assert gemini.initial_invocations == 1
    assert (groq.attempts, groq.failures, groq.successes) == (2, 1, 1)
    assert (groq.retries, groq.fallbacks) == (1, 1)
    assert groq.initial_invocations == 0
    assert all(not (item.retry and item.fallback) for item in result.attempts)
    assert (first.calls, second.calls) == (2, 2)


@pytest.mark.asyncio
async def test_unknown_programming_failure_is_not_provider_failure():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    first.actions = [RuntimeError("synthetic-sensitive-marker")]
    with pytest.raises(RuntimeError):
        await complete(executor, candidates, ordered=("gemini",))
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.unknown, row.failures, row.active) == (1, 1, 0, 0)


@pytest.mark.asyncio
async def test_stream_terminal_usage_observes_once():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    usage_chunk = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [],
            "usage": {"prompt_tokens": 4, "completion_tokens": 6, "total_tokens": 10},
        }
    )
    finish_chunk = chunk("model-a", finish="stop")

    async def provider_stream(_request, *, model):
        first.stream_calls += 1
        yield finish_chunk
        yield usage_chunk

    first.stream = provider_stream
    output = stream(executor, candidates, ordered=("gemini",))
    received = [item async for item in output]
    assert len(received) == 2
    row = metrics.usage_expenditure_snapshot().series[0]
    assert (row.known_usage, row.prompt_tokens, row.completion_tokens, row.total_tokens) == (
        1,
        4,
        6,
        10,
    )


@pytest.mark.asyncio
async def test_stream_metadata_only_chunk_does_not_set_first_content_chunk_latency():
    executor, _, _, _, first, _, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    executor._provider_metrics = metrics
    metadata = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [],
            "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
        }
    )

    async def provider_stream(_request, *, model):
        first.stream_calls += 1
        try:
            clock.value = 1_000_000
            yield metadata
            clock.value = 4_000_000
            yield chunk(model, finish="stop")
        finally:
            first.closes += 1

    first.stream = provider_stream
    output = stream(executor, candidates, ordered=("gemini",))
    received = [item async for item in output]
    assert received[0] is metadata
    row = metrics.snapshot().series[0]
    assert (row.first_chunk_observations, row.first_chunk_p50_ms) == (1, 4.0)
    assert row.p50_ms == 4.0


@pytest.mark.asyncio
async def test_stream_finish_only_chunk_does_not_set_first_content_chunk_latency():
    executor, _, _, _, first, _, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    executor._provider_metrics = metrics

    finish_only = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": None, "content": None, "tool_calls": None},
                    "finish_reason": "stop",
                }
            ],
        }
    )

    async def provider_stream(_request, *, model):
        first.stream_calls += 1
        try:
            yield finish_only
        finally:
            first.closes += 1

    first.stream = provider_stream
    output = stream(executor, candidates, ordered=("gemini",))
    received = [item async for item in output]
    assert len(received) == 1
    row = metrics.snapshot().series[0]
    assert row.first_chunk_observations == 0
    assert row.first_chunk_p50_ms is None
    assert row.successes == 1


@pytest.mark.asyncio
async def test_stream_empty_content_and_empty_tool_calls_are_not_first_content():
    executor, _, _, _, first, _, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    executor._provider_metrics = metrics
    empty = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": None, "content": "", "tool_calls": []},
                    "finish_reason": None,
                }
            ],
        }
    )

    async def provider_stream(_request, *, model):
        first.stream_calls += 1
        try:
            yield empty
            yield chunk(model, finish="stop")
        finally:
            first.closes += 1

    first.stream = provider_stream
    output = stream(executor, candidates, ordered=("gemini",))
    received = [item async for item in output]
    assert len(received) == 2
    row = metrics.snapshot().series[0]
    assert row.first_chunk_observations == 1


@pytest.mark.asyncio
async def test_stream_cancellation_finalizes_active_measurement_once():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics
    entered = asyncio.Event()

    async def waiting_stream(_request, *, model):
        first.stream_calls += 1
        try:
            yield chunk(model)
            entered.set()
            await asyncio.Event().wait()
        finally:
            first.closes += 1

    first.stream = waiting_stream
    output = stream(executor, candidates, ordered=("gemini",))
    await anext(output)
    task = asyncio.create_task(anext(output))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.cancelled, row.failures, row.active) == (1, 1, 0, 0)
    assert metrics.snapshot().active == 0


@pytest.mark.asyncio
async def test_stream_precommit_retry_and_postcommit_failure_are_distinct():
    executor, _, _, _, first, second, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET, ResolvedTarget("groq", "model-b"))))
    executor._provider_metrics = metrics
    first.stream_actions = [
        ProviderTimeoutError("gemini"),
        [chunk("model-a"), ProviderTimeoutError("gemini")],
    ]
    second.stream_actions = [[chunk("model-b", finish="stop")]]
    output = stream(executor, candidates)
    assert (await anext(output)).model == "model-a"
    with pytest.raises(ProviderTimeoutError):
        await anext(output)
    gemini, groq = metrics.snapshot().series
    assert (gemini.attempts, gemini.failures, gemini.first_chunk_observations) == (2, 2, 1)
    assert (groq.attempts, second.stream_calls, metrics.snapshot().active) == (0, 0, 0)


@pytest.mark.asyncio
async def test_authorization_denial_does_not_create_metric_attempt():
    executor, _, _, _, first, second, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET, ResolvedTarget("groq", "model-b"))))
    executor._provider_metrics = metrics

    async def deny(_target, _sequence):
        return False

    with pytest.raises(ExecutionAuthorizationError):
        await complete(executor, candidates, authorize=deny)
    assert (first.calls, second.calls) == (0, 0)
    assert all(row.attempts == 0 for row in metrics.snapshot().series)


@pytest.mark.asyncio
async def test_synthetic_skip_is_excluded_while_real_fallback_is_counted():
    executor, _, _, _, first, second, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET, ResolvedTarget("groq", "model-b"))))
    executor._provider_metrics = metrics
    second.actions = [response("model-b")]
    result = await complete(executor, candidates, chaos=ChaosDirective("gemini"))
    assert result.response.model == "model-b"
    gemini, groq = metrics.snapshot().series
    assert (gemini.attempts, first.calls) == (0, 0)
    assert (groq.attempts, second.calls) == (1, 1)


@pytest.mark.asyncio
async def test_active_metric_capacity_does_not_block_second_provider_invocation():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,), max_active=1))
    executor._provider_metrics = metrics
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked():
        entered.set()
        await release.wait()
        return response("model-a")

    first.actions = [blocked, response("model-a")]
    first_task = asyncio.create_task(complete(executor, candidates, ordered=("gemini",)))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        second = await complete(executor, candidates, ordered=("gemini",))
        assert second.response.model == "model-a"
        assert (metrics.snapshot().active, metrics.snapshot().dropped_capacity) == (1, 1)
        assert first.calls == 2
    finally:
        release.set()
        await first_task
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.successes, row.active) == (2, 2, 0)


@pytest.mark.asyncio
async def test_lazy_stream_first_chunk_and_terminal_completion():
    executor, _, _, _, first, _, candidates = setup()
    clock = Tick()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), clock_ns=clock)
    executor._provider_metrics = metrics
    first.stream_actions = [[chunk("model-a", finish="stop")]]
    output = stream(executor, candidates, ordered=("gemini",))
    assert metrics.snapshot().series[0].attempts == 0
    clock.value = 2_000_000
    received = [item async for item in output]
    assert len(received) == 1
    row = metrics.snapshot().series[0]
    assert (row.attempts, row.successes, row.first_chunk_observations) == (1, 1, 1)
    assert row.first_chunk_p50_ms == 0.0
    assert metrics.snapshot().active == 0


@pytest.mark.asyncio
async def test_optional_metric_failure_does_not_change_invocation():
    executor, _, _, _, first, _, candidates = setup()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    executor._provider_metrics = metrics

    def broken(_evidence):
        raise ValueError("synthetic-sensitive-marker")

    metrics.begin = broken
    first.actions = [response("model-a")]
    result = await complete(executor, candidates, ordered=("gemini",))
    assert result.response.model == "model-a"
    assert first.calls == 1


@pytest.mark.asyncio
async def test_trace_events_use_trusted_identity_and_queue_drop_is_independent():
    queue = BoundedTraceQueue(TraceQueueConfig(max_queued_events=1))
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        correlation = bind_authenticated_team(scope, TEST_TEAM)
        item = ActualAttemptEvidence.new(
            target=TARGET,
            sequence=1,
            retry=False,
            fallback=False,
            correlation=current_correlation(),
            team=TEST_TEAM,
        )
        owner = metrics.begin(item)
        assert owner is not None
        assert metrics.finish(owner, item, "success")
        lease = await queue.acquire()
        assert lease is not None
        event = parse_event(lease.payload)
        assert event.attempt_id == item.attempt_id
        assert event.request_id == correlation.request_id
        assert event.trace_id == correlation.trace_id
        assert event.team_id == TEST_TEAM.team_id
        assert event.outcome == "started"
        assert metrics.snapshot().trace_submission_failures == 1
        assert metrics.snapshot().series[0].successes == 1
        assert queue.complete(lease)
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_terminal_attempt_event_carries_known_usage_without_expenditure():
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        correlation = bind_authenticated_team(scope, TEST_TEAM)
        item = ActualAttemptEvidence.new(
            target=TARGET,
            sequence=1,
            retry=False,
            fallback=False,
            correlation=current_correlation(),
            team=TEST_TEAM,
        )
        terminal = ActualAttemptEvent.from_evidence(
            correlation,
            item,
            timestamp_utc=datetime.now(UTC),
            outcome="success",
            elapsed_ms=1,
            usage_status="known",
            usage=UsageSnapshot(prompt_tokens=2, completion_tokens=3, total_tokens=5),
        )
        payload = terminal.to_bytes()
        parsed = parse_event(payload)
        assert parsed.usage_status == "known"
        assert parsed.usage.prompt_tokens == 2
        assert parsed.usage.completion_tokens == 3
        assert parsed.usage.total_tokens == 5
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_start_and_terminal_trace_events_share_trusted_attempt_identity():
    queue = BoundedTraceQueue(TraceQueueConfig(max_queued_events=2))
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), trace_queue=queue)
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, TEST_TEAM)
        item = ActualAttemptEvidence.new(
            target=TARGET,
            sequence=1,
            retry=False,
            fallback=False,
            correlation=current_correlation(),
            team=TEST_TEAM,
        )
        owner = metrics.begin(item)
        assert owner is not None
        assert metrics.finish(owner, item, "provider_timeout")
        first = await queue.acquire()
        second = await queue.acquire()
        assert first is not None and second is not None
        started, terminal = parse_event(first.payload), parse_event(second.payload)
        assert (started.outcome, terminal.outcome) == ("started", "provider_timeout")
        assert started.event_id != terminal.event_id
        assert started.attempt_id == terminal.attempt_id == item.attempt_id
        assert started.request_id == terminal.request_id == item.request_id
        assert started.team_id == terminal.team_id == TEST_TEAM.team_id
        assert queue.complete(first) and queue.complete(second)
    finally:
        exit_correlation(scope, token)


def test_trace_serialization_failure_does_not_change_metric_outcome():
    queue = BoundedTraceQueue()
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)), trace_queue=queue)

    def broken(_event):
        raise ValueError("synthetic-sensitive-marker")

    queue.submit = broken
    item = evidence()
    owner = metrics.begin(item)
    assert owner is not None
    assert metrics.finish(owner, item, "success")
    assert metrics.snapshot().series[0].successes == 1
    assert metrics.snapshot().active == 0


@pytest.mark.asyncio
async def test_application_metric_ownership_and_disabled_bootstrap():
    registry = ProviderRegistry()
    registry.register(Adapter("gemini", "model-a"))
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
    )
    metrics = ProviderMetrics(ProviderMetricConfig((TARGET,)))
    app = create_app(settings=settings, provider_registry=registry, provider_metrics=metrics)
    second = create_app(settings=settings, provider_registry=registry, provider_metrics=metrics)
    async with app.router.lifespan_context(app):
        assert app.state.provider_metrics is metrics
        assert app.state.resilience_executor._provider_metrics is metrics
        with pytest.raises(ProviderMetricError):
            async with second.router.lifespan_context(second):
                pass
    assert app.state.provider_metrics is None
    normal = create_app(settings=settings)
    async with normal.router.lifespan_context(normal):
        assert normal.state.provider_metrics is None


@pytest.mark.asyncio
async def test_application_rejects_unregistered_metric_target_and_wrong_queue():
    registry = ProviderRegistry()
    registry.register(Adapter("gemini", "model-a"))
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
    )
    unknown = ProviderMetrics(ProviderMetricConfig((ResolvedTarget("groq", "model-b"),)))
    app = create_app(settings=settings, provider_registry=registry, provider_metrics=unknown)
    with pytest.raises(ValueError, match="metric target is not registered"):
        async with app.router.lifespan_context(app):
            pass
    queue = BoundedTraceQueue()
    mismatched = ProviderMetrics(ProviderMetricConfig((TARGET,)), trace_queue=queue)
    with pytest.raises(ValueError, match="provider metrics queue must match"):
        create_app(
            settings=settings,
            provider_registry=registry,
            trace_queue=BoundedTraceQueue(),
            provider_metrics=mismatched,
        )
