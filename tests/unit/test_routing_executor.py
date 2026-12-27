"""Offline resilience execution over authorized ranked plans."""

import asyncio
import copy
from contextlib import suppress
from dataclasses import FrozenInstanceError, replace
from decimal import Decimal

import anyio
import pytest

from services.gateway.accounting.budget import (
    AttemptAccountingAuthorization,
    AttemptAccountingDecision,
    ReservationId,
    ReservationRecord,
    ReservationRequest,
    SettlementDecision,
    TransitionDecision,
    UncertainDecision,
)
from services.gateway.accounting.pricing import PricingSnapshot, estimate_request_cost
from services.gateway.api.chaos import ChaosAuthorizationError, authorize_chaos_header
from services.gateway.api.eval_hooks import EvaluationPolicy, EvaluationPolicyStore
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
    StreamOptions,
    TokenUsage,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.attempts import ActualAttemptEvidence, AttemptIdentityError
from services.gateway.observability.correlation import (
    bind_authenticated_team,
    enter_correlation,
    exit_correlation,
)
from services.gateway.observability.events import parse_event
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import (
    ProviderAuthenticationError,
    ProviderProtocolError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing import (
    ChaosDirective,
    ChaosDirectiveError,
    ChaosEvidence,
    CircuitBreakerPolicy,
    CircuitState,
    InMemoryCircuitBreaker,
    ModelProfile,
    RankedCandidate,
    RankedPlan,
    RetryPolicy,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
    TokenEstimate,
    classify_failure,
    parse_chaos_header,
)
from services.gateway.routing.executor import (
    _MAX_EXECUTION_EVIDENCE_BYTES,
    _MAX_EXECUTION_EVIDENCE_DEPTH,
    _MAX_EXECUTION_EVIDENCE_NODES,
    AttemptRecord,
    ExecutionAccountingError,
    ExecutionAuthorizationError,
    ExecutionCleanupError,
    ExecutionDeadlineError,
    ExecutionPolicy,
    ExecutionResult,
    ExecutionStream,
    ExecutionUnavailableError,
    ResilienceExecutor,
    _evidence_fingerprint,
)

CAPS = ModelCapabilities(*(True for _ in range(8)))
TEST_TEAM = AuthenticatedTeam("team_test", "Synthetic test team", "key_test")


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class Adapter(ProviderAdapter):
    def __init__(self, name, model):
        self._name = name
        self.model = model
        self.caps = CAPS
        self.extra_models = {}
        self.actions = []
        self.stream_actions = []
        self.calls = 0
        self.stream_calls = 0
        self.complete_requests = []
        self.stream_requests = []
        self.closes = 0

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {self.model: self.caps, **self.extra_models}

    async def complete(self, request, *, model):
        self.calls += 1
        self.complete_requests.append(request)
        action = self.actions.pop(0)
        if isinstance(action, BaseException):
            raise action
        if callable(action):
            return await action()
        return action

    async def stream(self, request, *, model):
        self.stream_calls += 1
        self.stream_requests.append(request)
        action = self.stream_actions.pop(0)
        try:
            if isinstance(action, BaseException):
                raise action
            for item in action:
                if isinstance(item, BaseException):
                    raise item
                yield item
        finally:
            self.closes += 1


def request(*, stream=False, model="auto"):
    return ChatCompletionRequest.model_validate(
        {
            "model": model,
            "messages": [{"role": "user", "content": "synthetic-sensitive-marker"}],
            "stream": stream,
        }
    )


def response(model):
    return ChatCompletionResponse.model_validate(
        {
            "id": "r1",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
        }
    )


def chunk(model, *, finish=None, usage=None):
    data = {
        "id": "c1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": finish}],
    }
    if usage is not None:
        data["usage"] = usage
    return ChatCompletionChunk.model_validate(data)


def setup(*, policy=None, breaker_policy=None, accounting=None, trace_queue=None):
    registry = ProviderRegistry()
    first = Adapter("gemini", "model-a")
    second = Adapter("groq", "model-b")
    registry.register(first)
    registry.register(second)
    clock = Clock()
    breaker = InMemoryCircuitBreaker(
        registry, breaker_policy or CircuitBreakerPolicy(2, 5), clock=clock
    )
    waits = []

    async def sleep(delay):
        waits.append(delay)
        clock.now += delay

    executor = ResilienceExecutor(
        registry,
        breaker,
        policy,
        clock=clock,
        sleeper=sleep,
        jitter=lambda: 1.0,
        accounting=accounting,
        trace_queue=trace_queue,
    )
    candidates = {}
    for adapter in (first, second):
        target = ResolvedTarget(adapter.name, adapter.model)
        candidates[adapter.name] = RoutingCandidate(ModelProfile(target), CAPS)
    return executor, breaker, clock, waits, first, second, candidates


@pytest.mark.asyncio
async def test_accounting_trace_uses_confirmed_authorization_and_settlement_evidence():
    queue = BoundedTraceQueue()
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting, trace_queue=queue)
    first.actions = [response("model-a")]
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    try:
        bind_authenticated_team(scope, team)
        result = await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
        leases = []
        while (item := queue.acquire_nowait()) is not None:
            leases.append(item)
        events = [
            event
            for item in leases
            if (event := parse_event(item.payload)).event_type == "accounting_outcome"
        ]
        assert [event.outcome for event in events] == ["authorized", "settled"]
        assert {event.attempt_id for event in events} == {
            result.attempts[0].actual_attempt.attempt_id
        }
        assert events[0].held_cost.units > 0
        assert events[1].accounted_cost.units == 0
        assert all(queue.complete(item) for item in leases)
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_accounting_trace_preserves_uncertain_and_pre_invocation_denial():
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    for status in ("AUTHORIZED", "INSUFFICIENT"):
        queue = BoundedTraceQueue()
        accounting = TrackingAccounting() if status == "AUTHORIZED" else Accounting(status)
        executor, _, _, _, first, _, candidates = setup(accounting=accounting, trace_queue=queue)
        first.actions = [response("model-a").model_copy(update={"usage": None})]
        scope = {"type": "http", "state": {}}
        token = enter_correlation(scope)
        try:
            bind_authenticated_team(scope, team)
            if status == "INSUFFICIENT":
                with pytest.raises(ExecutionAccountingError):
                    await executor.complete(
                        request(),
                        priced_plan(candidates, "gemini"),
                        authorize=allow,
                        committed=uncommitted,
                        replay_permitted=True,
                        team=team,
                    )
                assert first.calls == 0
            else:
                result = await executor.complete(
                    request(),
                    priced_plan(candidates, "gemini"),
                    authorize=allow,
                    committed=uncommitted,
                    replay_permitted=True,
                    team=team,
                )
                assert result.attempts[0].actual_attempt is not None
            leases = []
            while (item := queue.acquire_nowait()) is not None:
                leases.append(item)
            events = [
                event
                for item in leases
                if (event := parse_event(item.payload)).event_type == "accounting_outcome"
            ]
            if status == "INSUFFICIENT":
                assert [event.outcome for event in events] == ["denied"]
                assert events[0].attempt_id is None
            else:
                assert [event.outcome for event in events] == ["authorized", "uncertain"]
                assert events[1].held_cost == events[0].held_cost
                assert events[1].accounted_cost is None
            assert all(queue.complete(item) for item in leases)
        finally:
            exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_circuit_open_trace_skips_provider_without_actual_attempt_identity():
    queue = BoundedTraceQueue()
    executor, breaker, _, _, first, second, candidates = setup(
        breaker_policy=CircuitBreakerPolicy(1, 5), trace_queue=queue
    )
    permit = (await breaker.acquire("gemini")).permit
    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
    second.actions = [response("model-b")]
    scope = {"type": "http", "state": {}}
    token = enter_correlation(scope)
    try:
        bind_authenticated_team(scope, AuthenticatedTeam("team_a", "Team A", "key_a"))
        result = await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
        )
        leases = []
        while (item := queue.acquire_nowait()) is not None:
            leases.append(item)
        circuit = [
            event
            for item in leases
            if (event := parse_event(item.payload)).event_type == "circuit_decision"
        ]
        assert [(event.provider, event.outcome) for event in circuit] == [
            ("gemini", "denied"),
            ("groq", "admitted"),
            ("groq", "success"),
        ]
        assert first.calls == 0 and second.calls == 1
        assert len(result.attempts) == 1 and result.attempts[0].provider == "groq"
        assert all(queue.complete(item) for item in leases)
    finally:
        exit_correlation(scope, token)


def plan(candidates, *ordered):
    lexical = tuple(candidates[name] for name in sorted(ordered))
    discovery = RoutingPlan(RoutingPolicy("cheapest"), lexical)
    return RankedPlan(
        discovery,
        TokenEstimate(1, 1),
        tuple(
            RankedCandidate(candidates[name], Decimal(index)) for index, name in enumerate(ordered)
        ),
    )


async def allow(_target, _sequence):
    return True


def uncommitted():
    return False


class AccountingDecision:
    def __init__(self, status, authorization=None):
        self.status = status
        self.authorization = authorization

    @property
    def newly_authorized(self):
        return self.status == "AUTHORIZED" and self.authorization is not None


class Accounting:
    def __init__(self, status="AUTHORIZED"):
        self.status = status
        self.calls = []

    async def authorize(self, team, request, target, pricing):
        self.calls.append((team, request, target, pricing))
        if self.status != "AUTHORIZED":
            return AccountingDecision(self.status)
        estimated = estimate_request_cost(request, pricing)
        reservation = ReservationRequest(
            team.team_id,
            ReservationId.new(),
            ReservationId.new(),
            estimated.cost,
            pricing,
        )
        transition = ReservationId.new()
        record = ReservationRecord(
            reservation,
            "a" * 32,
            1,
            "IN_FLIGHT",
            transition,
        )
        authorization = AttemptAccountingAuthorization._issue_from_new_transition(
            TransitionDecision("NEW", record=record), transition
        )
        return AttemptAccountingDecision(
            "AUTHORIZED",
            authorization,
        )

    async def settle(self, authorization, usage):
        record = ReservationRecord(
            authorization.record.request,
            authorization.record.generation,
            authorization.record.state_version,
            "SETTLED",
            authorization.record.transition_id,
            evidence_id=ReservationId.new(),
            actual_cost_units=0,
            usage=usage,
            reconciliation_provenance="test",
        )
        return SettlementDecision("SETTLED", record=record)

    async def uncertain(self, authorization, reason):
        record = ReservationRecord(
            authorization.record.request,
            authorization.record.generation,
            authorization.record.state_version,
            "UNCERTAIN",
            authorization.record.transition_id,
            evidence_id=ReservationId.new(),
            reason=reason,
            reconciliation_provenance="test",
        )
        return UncertainDecision("UNCERTAIN", record=record)


async def complete(
    executor,
    candidates,
    *,
    ordered=("gemini", "groq"),
    authorize=allow,
    replay_permitted=True,
    req=None,
    team=None,
    chaos=None,
    on_synthetic=None,
    on_attempt=None,
):
    return await executor.complete(
        req or request(),
        plan(candidates, *ordered),
        authorize=authorize,
        committed=uncommitted,
        replay_permitted=replay_permitted,
        team=team,
        chaos=chaos,
        on_synthetic=on_synthetic,
        on_attempt=on_attempt,
    )


def stream(
    executor,
    candidates,
    *,
    ordered=("gemini", "groq"),
    authorize=allow,
    committed=uncommitted,
    replay_permitted=True,
    req=None,
    team=None,
    with_pricing=False,
    chaos=None,
    on_synthetic=None,
):
    ranked = priced_plan(candidates, *ordered) if with_pricing else plan(candidates, *ordered)
    return executor.stream(
        req or request(stream=True),
        ranked,
        authorize=authorize,
        committed=committed,
        replay_permitted=replay_permitted,
        team=team,
        chaos=chaos,
        on_synthetic=on_synthetic,
    )


def test_policy_and_metadata_contracts_are_bounded_and_safe():
    assert ExecutionPolicy().max_total_attempts == 4
    assert ExecutionPolicy().overall_timeout_seconds == 30
    with pytest.raises(FrozenInstanceError):
        ExecutionPolicy().max_total_attempts = 9
    for field, value in (
        ("max_total_attempts", 0),
        ("max_total_attempts", 33),
        ("max_total_attempts", True),
        ("overall_timeout_seconds", 0),
        ("overall_timeout_seconds", float("nan")),
        ("overall_timeout_seconds", 10**1000),
    ):
        with pytest.raises(ValueError, match=field):
            ExecutionPolicy(**{field: value})
    with pytest.raises(ValueError, match="attempt record"):
        AttemptRecord("gemini", "model-a", True, "success", False, False)
    with pytest.raises(ValueError, match="attempt record") as error:
        AttemptRecord("synthetic-sensitive-marker", "model-a", 1, "raw-error", False, False)
    assert "synthetic-sensitive-marker" not in str(error.value)


def test_execution_evidence_fingerprint_is_deterministic_and_bounded(monkeypatch):
    domain = b"synthetic-domain"
    assert _evidence_fingerprint({"b": 2, "a": 1}, domain) == _evidence_fingerprint(
        {"a": 1, "b": 2},
        domain,
    )
    assert len(_evidence_fingerprint("x" * (_MAX_EXECUTION_EVIDENCE_BYTES - 2), domain)) == 64
    with pytest.raises(ValueError):
        _evidence_fingerprint("x" * (_MAX_EXECUTION_EVIDENCE_BYTES - 1), domain)

    nested = None
    for _ in range(_MAX_EXECUTION_EVIDENCE_DEPTH):
        nested = [nested]
    _evidence_fingerprint(nested, domain)
    with pytest.raises(ValueError):
        _evidence_fingerprint([nested], domain)

    monkeypatch.setattr(
        "services.gateway.routing.executor._MAX_EXECUTION_EVIDENCE_BYTES",
        1_000_000,
    )
    exact_nodes = [None] * (_MAX_EXECUTION_EVIDENCE_NODES - 1)
    _evidence_fingerprint(exact_nodes, domain)
    with pytest.raises(ValueError):
        _evidence_fingerprint([*exact_nodes, None], domain)

    cyclic = []
    cyclic.append(cyclic)
    with pytest.raises(ValueError):
        _evidence_fingerprint(cyclic, domain)
    with pytest.raises(UnicodeEncodeError):
        _evidence_fingerprint("\ud800", domain)


@pytest.mark.asyncio
async def test_first_candidate_success_preserves_response_and_request():
    executor, breaker, _, _, first, second, candidates = setup()
    original = request()
    payload = original.model_dump(mode="json", by_alias=True)
    answer = response("model-a")
    first.actions = [answer]
    result = await complete(executor, candidates, req=original, team=TEST_TEAM)
    assert result.response is answer
    assert result.response.usage.total_tokens == 3
    assert [item.outcome for item in result.attempts] == ["success"]
    assert result._is_bound_success_for(
        TEST_TEAM,
        original,
        ResolvedTarget("gemini", "model-a"),
    )
    different_request = request().model_copy(deep=True)
    different_request.messages[0].content = "different synthetic input"
    assert not result._is_bound_success_for(
        TEST_TEAM,
        different_request,
        ResolvedTarget("gemini", "model-a"),
    )
    for copied in (copy.copy(result), copy.deepcopy(result), replace(result)):
        assert not copied._is_bound_success_for(
            TEST_TEAM,
            original,
            ResolvedTarget("gemini", "model-a"),
        )
    assert "synthetic-sensitive-marker" not in repr(result)
    assert original.model_dump(mode="json", by_alias=True) == payload
    assert second.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_caller_mutation_during_provider_call_cannot_change_attempt_request():
    executor, _, _, _, first, _, candidates = setup()
    original = request()
    expected_provider_request = original.model_copy(deep=True)
    team = AuthenticatedTeam("team_evidence", "Synthetic team", "key_evidence")
    entered_provider = asyncio.Event()
    continue_provider = asyncio.Event()

    async def delayed_success():
        entered_provider.set()
        await continue_provider.wait()
        return response("model-a")

    first.actions = [delayed_success]
    completion = asyncio.create_task(complete(executor, candidates, req=original, team=team))
    await entered_provider.wait()
    original.messages[0].content = "mutated while provider awaited"
    continue_provider.set()
    result = await completion

    assert first.complete_requests[0].messages[0].content == "synthetic-sensitive-marker"
    assert result._is_bound_success_for(
        team,
        expected_provider_request,
        ResolvedTarget("gemini", "model-a"),
    )


@pytest.mark.asyncio
async def test_success_without_authenticated_team_remains_successful_but_unbound():
    executor, _, _, _, first, _, candidates = setup()
    original = request()
    first.actions = [response("model-a")]

    result = await complete(executor, candidates, req=original)

    assert first.calls == 1
    assert result.response.model == "model-a"
    assert not result._is_bound_success_for(
        TEST_TEAM,
        original,
        ResolvedTarget("gemini", "model-a"),
    )


@pytest.mark.asyncio
async def test_oversized_request_completes_without_issuing_cache_evidence():
    executor, _, _, _, first, _, candidates = setup()
    oversized = request()
    oversized.messages[0].content = "x" * (_MAX_EXECUTION_EVIDENCE_BYTES + 1)
    first.actions = [response("model-a")]

    result = await complete(executor, candidates, req=oversized, team=TEST_TEAM)

    assert first.calls == 1
    assert result.response.model == "model-a"
    assert not result._is_bound_success_for(
        TEST_TEAM,
        oversized,
        ResolvedTarget("gemini", "model-a"),
    )


@pytest.mark.asyncio
async def test_ranked_candidate_order_is_used_without_reordering():
    executor, _, _, _, first, second, candidates = setup()
    second.actions = [response("model-b")]
    result = await complete(executor, candidates, ordered=("groq", "gemini"))
    assert result.response.model == "model-b"
    assert (first.calls, second.calls) == (0, 1)


@pytest.mark.asyncio
async def test_empty_plan_and_explicit_model_restriction_are_safe():
    executor, _, _, _, first, second, candidates = setup()
    with pytest.raises(ExecutionUnavailableError):
        await complete(executor, candidates, ordered=())
    with pytest.raises(ValueError, match="explicit model"):
        await complete(executor, candidates, req=request(model="model-a"))
    assert first.calls == second.calls == 0


@pytest.mark.asyncio
async def test_explicit_model_executes_only_its_sole_ranked_target():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [response("model-a")]
    result = await complete(executor, candidates, ordered=("gemini",), req=request(model="model-a"))
    assert result.response.model == "model-a"
    assert (first.calls, second.calls) == (1, 0)


@pytest.mark.asyncio
async def test_unknown_model_uses_only_trusted_single_default_target():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [response("model-a")]
    result = await complete(
        executor, candidates, ordered=("gemini",), req=request(model="unknown-model")
    )
    assert result.response.model == "model-a"
    assert (first.calls, second.calls) == (1, 0)


@pytest.mark.asyncio
async def test_unregistered_or_incompatible_ranked_target_fails_before_io():
    executor, _, _, _, first, second, candidates = setup()
    rogue = ResolvedTarget("unknown_provider", "rogue-model")
    candidates["unknown_provider"] = RoutingCandidate(ModelProfile(rogue), CAPS)
    with pytest.raises(ValueError, match="unregistered provider"):
        await complete(executor, candidates, ordered=("unknown_provider",))
    first.caps = ModelCapabilities(False, True, True, True, True, True, True, True)
    with pytest.raises(ValueError, match="incompatible model"):
        await complete(executor, candidates, ordered=("gemini",))
    candidate = candidates["groq"]
    restricted = RankedPlan(
        RoutingPlan(RoutingPolicy("cheapest", frozenset()), (candidate,)),
        TokenEstimate(1, 1),
        (RankedCandidate(candidate, Decimal(0)),),
    )
    with pytest.raises(ValueError, match="allowed providers"):
        await executor.complete(
            request(),
            restricted,
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
        )
    assert (first.calls, second.calls) == (0, 0)


@pytest.mark.asyncio
async def test_candidate_traversal_bound_rejects_oversized_ranked_plan():
    executor, _, _, _, first, _, candidates = setup()
    names = tuple(f"candidate_{index:03d}" for index in range(257))
    for name in names:
        first.extra_models[name] = CAPS
        candidates[name] = RoutingCandidate(ModelProfile(ResolvedTarget("gemini", name)), CAPS)
    with pytest.raises(ValueError, match="candidate bound"):
        await complete(executor, candidates, ordered=names)
    assert first.calls == 0


@pytest.mark.asyncio
async def test_transient_retry_uses_backoff_and_reacquires_circuit_permit():
    executor, breaker, _, waits, first, _, candidates = setup()
    first.actions = [ProviderTimeoutError("gemini"), response("model-a")]
    result = await complete(executor, candidates)
    assert first.calls == 2 and waits == [0.5]
    assert [item.retry for item in result.attempts] == [False, True]
    assert [item.outcome for item in result.attempts] == ["provider_timeout", "success"]
    assert all(item.actual_attempt is not None for item in result.attempts)
    assert len({item.actual_attempt.attempt_id for item in result.attempts}) == 2
    assert [item.actual_attempt.retry for item in result.attempts] == [False, True]
    assert all(item.actual_attempt.request_id is None for item in result.attempts)
    assert (await breaker.snapshot("gemini")).consecutive_failures == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_actual_attempt_binds_gateway_correlation_without_changing_observer_contract():
    executor, _, _, _, first, _, candidates = setup()
    first.actions = [response("model-a")]
    scope = {"state": {}}
    token = enter_correlation(scope)
    try:
        correlation = bind_authenticated_team(scope, TEST_TEAM)
        observed = []
        result = await complete(
            executor,
            candidates,
            ordered=("gemini",),
            team=TEST_TEAM,
            on_attempt=observed.append,
        )
        evidence = result.attempts[0].actual_attempt
        assert evidence.request_id == correlation.request_id
        assert evidence.trace_id == correlation.trace_id
        assert evidence.team_id == TEST_TEAM.team_id
        assert evidence.target == ResolvedTarget("gemini", "model-a")
        assert observed == list(result.attempts)
    finally:
        exit_correlation(scope, token)


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_attempt_identity_failure_prevents_invocation_and_retains_liability(
    monkeypatch, streaming
):
    class TrackedAccounting(Accounting):
        def __init__(self):
            super().__init__()
            self.uncertain_reasons = []

        async def uncertain(self, authorization, reason):
            self.uncertain_reasons.append(reason)
            return await super().uncertain(authorization, reason)

    def unavailable(_cls, **_kwargs):
        raise AttemptIdentityError

    monkeypatch.setattr(ActualAttemptEvidence, "new", classmethod(unavailable))
    accounting = TrackedAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    if streaming:
        output = stream(
            executor,
            candidates,
            ordered=("gemini",),
            team=TEST_TEAM,
            with_pricing=True,
        )
        with pytest.raises(AttemptIdentityError):
            await anext(output)
        assert first.stream_calls == 0
        assert all(item.actual_attempt is None for item in output.attempts)
    else:
        with pytest.raises(AttemptIdentityError):
            await executor.complete(
                request(),
                priced_plan(candidates, "gemini"),
                authorize=allow,
                committed=uncommitted,
                replay_permitted=True,
                team=TEST_TEAM,
            )
        assert first.calls == 0
    assert len(accounting.calls) == 1
    assert accounting.uncertain_reasons == ["accounting_failure"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_retry_exhaustion_falls_back_to_next_provider_only():
    policy = ExecutionPolicy(RetryPolicy(max_attempts=2), 4, 30)
    executor, _, _, _, first, second, candidates = setup(policy=policy)
    first.actions = [ProviderTimeoutError("gemini"), ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    original = request()
    result = await complete(executor, candidates, req=original, team=TEST_TEAM)
    assert result.response.model == "model-b"
    assert (first.calls, second.calls) == (2, 1)
    assert [item.fallback for item in result.attempts] == [False, False, True]
    assert len({item.actual_attempt.attempt_id for item in result.attempts}) == 3
    assert [item.actual_attempt.target.provider for item in result.attempts] == [
        "gemini",
        "gemini",
        "groq",
    ]
    assert result._is_bound_success_for(
        TEST_TEAM,
        original,
        ResolvedTarget("groq", "model-b"),
    )
    assert not result._is_bound_success_for(
        TEST_TEAM,
        original,
        ResolvedTarget("gemini", "model-a"),
    )


@pytest.mark.asyncio
async def test_provider_wide_retry_after_cannot_be_bypassed_by_another_same_provider_model():
    from services.gateway.providers.errors import ProviderRateLimitError

    executor, _, _, waits, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=2), 4, 2)
    )
    first.extra_models["model-alt"] = CAPS
    target = ResolvedTarget("gemini", "model-alt")
    candidates["gemini_alt"] = RoutingCandidate(ModelProfile(target), CAPS)
    first.actions = [ProviderRateLimitError("gemini", retry_after_seconds=3)]
    second.actions = [response("model-b")]
    result = await complete(executor, candidates, ordered=("gemini", "gemini_alt", "groq"))
    assert result.response.model == "model-b"
    assert (first.calls, second.calls, waits) == (1, 1, [])


@pytest.mark.asyncio
async def test_interleaved_ranked_targets_cannot_revisit_failed_provider():
    from services.gateway.providers.errors import ProviderRateLimitError

    executor, _, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 2)
    )
    first.extra_models["model-alt"] = CAPS
    target = ResolvedTarget("gemini", "model-alt")
    candidates["gemini_alt"] = RoutingCandidate(ModelProfile(target), CAPS)
    first.actions = [
        ProviderRateLimitError("gemini", retry_after_seconds=3),
        response("model-alt"),
    ]
    second.actions = [ProviderTimeoutError("groq")]
    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates, ordered=("gemini", "groq", "gemini_alt"))
    assert (first.calls, second.calls) == (1, 1)


@pytest.mark.asyncio
async def test_nonretryable_and_disabled_replay_stop_without_fallback():
    for error, permitted in (
        (ProviderAuthenticationError("gemini"), True),
        (ProviderTimeoutError("gemini"), False),
    ):
        executor, _, _, _, first, second, candidates = setup()
        first.actions = [error]
        with pytest.raises(type(error)):
            await complete(executor, candidates, replay_permitted=permitted)
        assert (first.calls, second.calls) == (1, 0)


@pytest.mark.asyncio
async def test_open_circuit_skips_primary_and_all_unavailable_fails_safely():
    executor, breaker, _, _, first, second, candidates = setup(
        breaker_policy=CircuitBreakerPolicy(1, 5)
    )
    permit = (await breaker.acquire("gemini")).permit
    from services.gateway.routing import classify_failure

    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
    second.actions = [response("model-b")]
    result = await complete(executor, candidates)
    assert result.response.model == "model-b" and first.calls == 0
    assert len(result.attempts) == 1 and result.attempts[0].sequence == 1
    permit = (await breaker.acquire("groq")).permit
    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("groq")))
    with pytest.raises(ExecutionUnavailableError):
        await complete(executor, candidates)


@pytest.mark.asyncio
async def test_half_open_success_closes_and_failed_probe_reopens():
    from services.gateway.routing import classify_failure

    executor, breaker, clock, _, first, second, candidates = setup(
        breaker_policy=CircuitBreakerPolicy(1, 5)
    )
    permit = (await breaker.acquire("gemini")).permit
    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
    clock.now = 5.0
    first.actions = [response("model-a")]
    await complete(executor, candidates)
    assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED
    permit = (await breaker.acquire("gemini")).permit
    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
    clock.now = 10.0
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    result = await complete(executor, candidates)
    assert result.response.model == "model-b"
    assert (await breaker.snapshot("gemini")).state is CircuitState.OPEN


@pytest.mark.asyncio
async def test_stale_permit_rejection_does_not_turn_success_into_provider_failure():
    from services.gateway.routing import classify_failure

    executor, breaker, _, _, first, _, candidates = setup(breaker_policy=CircuitBreakerPolicy(1, 5))
    entered = asyncio.Event()
    release = asyncio.Event()

    async def pending_success():
        entered.set()
        await release.wait()
        return response("model-a")

    first.actions = [pending_success]
    task = asyncio.create_task(complete(executor, candidates))
    await entered.wait()
    other = (await breaker.acquire("gemini")).permit
    await breaker.record_failure(other, classify_failure(ProviderTimeoutError("gemini")))
    release.set()
    result = await task
    assert result.response.model == "model-a"
    assert result.attempts[-1].outcome == "success"
    assert (await breaker.snapshot("gemini")).state is CircuitState.OPEN


@pytest.mark.asyncio
async def test_overall_attempt_limit_and_exact_candidate_limit():
    policy = ExecutionPolicy(RetryPolicy(max_attempts=1), 1, 30)
    executor, _, _, _, first, second, candidates = setup(policy=policy)
    first.actions = [ProviderTimeoutError("gemini")]
    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates)
    assert (first.calls, second.calls) == (1, 0)


@pytest.mark.asyncio
async def test_total_limit_counts_retries_and_fallback_invocations():
    executor, _, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=2), 3, 30)
    )
    first.actions = [ProviderTimeoutError("gemini"), ProviderTimeoutError("gemini")]
    second.actions = [ProviderTimeoutError("groq")]
    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates)
    assert (first.calls, second.calls) == (2, 1)


@pytest.mark.asyncio
async def test_authorization_denial_before_initial_retry_and_fallback():
    for denied_sequence, initial in (
        (1, []),
        (2, [ProviderTimeoutError("gemini")]),
        (3, [ProviderTimeoutError("gemini"), ProviderTimeoutError("gemini")]),
    ):
        executor, breaker, _, _, first, second, candidates = setup(
            policy=ExecutionPolicy(RetryPolicy(max_attempts=2), 4, 30)
        )
        first.actions = initial

        async def authorize(_target, sequence, denied_sequence=denied_sequence):
            return sequence != denied_sequence

        with pytest.raises(ExecutionAuthorizationError):
            await complete(executor, candidates, authorize=authorize)
        assert (first.calls, second.calls) == (denied_sequence - 1, 0)
        assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_invalid_authorization_result_rejects_before_permit_or_io():
    executor, breaker, _, _, first, _, candidates = setup()

    async def invalid(_target, _sequence):
        return 1

    with pytest.raises(ValueError, match="authorization"):
        await complete(executor, candidates, authorize=invalid)
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_retry_after_is_respected_and_deadline_rejects_same_target_retry():
    from services.gateway.providers.errors import ProviderRateLimitError

    executor, _, _, waits, first, second, candidates = setup()
    first.actions = [ProviderRateLimitError("gemini", retry_after_seconds=3), response("model-a")]
    await complete(executor, candidates)
    assert waits == [3]
    policy = ExecutionPolicy(RetryPolicy(max_attempts=2), 4, 2)
    executor, _, _, waits, first, second, candidates = setup(policy=policy)
    first.actions = [ProviderRateLimitError("gemini", retry_after_seconds=3)]
    second.actions = [response("model-b")]
    result = await complete(executor, candidates)
    assert result.response.model == "model-b" and waits == []


@pytest.mark.asyncio
async def test_commitment_during_retry_wait_blocks_fallback():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"committed": False}

    async def mark_committed(_delay):
        state["committed"] = True

    executor._sleeper = mark_committed
    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=lambda: state["committed"],
            replay_permitted=True,
        )
    assert (first.calls, second.calls) == (1, 0)


@pytest.mark.asyncio
async def test_commitment_during_fallback_authorization_blocks_provider_call():
    executor, breaker, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"committed": False}

    async def authorize(_target, sequence):
        if sequence == 2:
            state["committed"] = True
        return True

    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=authorize,
            committed=lambda: state["committed"],
            replay_permitted=True,
        )
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_replay_revoked_during_fallback_authorization_blocks_provider_call():
    executor, breaker, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"permitted": True}

    async def authorize(_target, sequence):
        if sequence == 2:
            state["permitted"] = False
        return True

    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=authorize,
            committed=uncommitted,
            replay_permitted=lambda: state["permitted"],
        )
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_commitment_during_fallback_circuit_admission_releases_permit():
    executor, breaker, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"committed": False}
    original = breaker.acquire

    async def acquire(provider):
        admission = await original(provider)
        if provider == "groq":
            state["committed"] = True
        return admission

    breaker.acquire = acquire
    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=lambda: state["committed"],
            replay_permitted=True,
        )
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_deadline_after_provider_completion_abandons_permit():
    policy = ExecutionPolicy(RetryPolicy(), 4, 1)
    executor, breaker, clock, _, first, _, candidates = setup(policy=policy)

    async def slow_result():
        clock.now = 1.0
        return response("model-a")

    first.actions = [slow_result]
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.parametrize("invalid", [True, float("nan"), float("inf"), 1e20])
@pytest.mark.asyncio
async def test_invalid_or_unrepresentable_execution_clock_stops_before_io(invalid):
    executor, breaker, clock, _, first, _, candidates = setup()
    clock.now = invalid
    with pytest.raises(ValueError, match="clock|deadline"):
        await complete(executor, candidates)
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_deadline_immediately_after_admission_abandons_permit_before_provider_io():
    executor, breaker, clock, _, first, _, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 4, 1)
    )
    original = breaker.acquire

    async def late_acquire(provider):
        admission = await original(provider)
        clock.now = 1.0
        return admission

    breaker.acquire = late_acquire
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates)
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_permit_finalization_failure_abandons_and_preserves_provider_failure(caplog):
    executor, breaker, _, _, first, _, candidates = setup()
    first.actions = [ProviderTimeoutError("gemini")]

    async def broken_record_failure(_permit, _classification):
        raise RuntimeError("synthetic-sensitive-marker")

    breaker.record_failure = broken_record_failure
    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates, replay_permitted=False)
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert "synthetic-sensitive-marker" not in caplog.text


@pytest.mark.asyncio
async def test_plan_validation_is_inside_overall_deadline():
    executor, breaker, clock, _, first, _, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 4, 1)
    )
    first.actions = [response("model-a")]
    original = breaker.snapshot

    async def late_snapshot(provider):
        result = await original(provider)
        clock.now = 1.0
        return result

    breaker.snapshot = late_snapshot
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates, ordered=("gemini",))
    assert first.calls == 0


@pytest.mark.asyncio
async def test_stream_deadline_starts_on_first_iteration():
    executor, _, clock, _, first, _, candidates = setup(policy=ExecutionPolicy(RetryPolicy(), 4, 1))
    first.stream_actions = [[chunk("model-a", finish="stop")]]
    output = stream(executor, candidates)
    clock.now = 5.0
    assert [item.model async for item in output] == ["model-a"]


@pytest.mark.asyncio
async def test_replay_permission_revoked_during_retry_wait_blocks_fallback():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"permitted": True}

    async def revoke(_delay):
        state["permitted"] = False

    executor._sleeper = revoke
    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=lambda: state["permitted"],
        )
    assert (first.calls, second.calls) == (1, 0)


def test_direct_result_rejects_inconsistent_attempt_sequence():
    record = AttemptRecord("gemini", "model-a", 2, "success", False, False)
    with pytest.raises(ValueError, match="execution result"):
        ExecutionResult(response("model-a"), (record,))


def test_first_attempt_record_cannot_claim_retry_or_fallback():
    for retry, fallback in ((True, False), (False, True)):
        with pytest.raises(ValueError, match="attempt record"):
            AttemptRecord("gemini", "model-a", 1, "success", retry, fallback)


def test_direct_stream_does_not_share_caller_mutable_record_list():
    async def events():
        yield chunk("model-a", finish="stop")

    records = [AttemptRecord("gemini", "model-a", 1, "success", False, False)]
    with pytest.raises(TypeError):
        ExecutionStream(events(), records)
    owned = ExecutionStream(lambda _owned_records: events())
    records.append(AttemptRecord("groq", "model-b", 2, "success", False, True))
    assert owned.attempts == ()
    with pytest.raises(ValueError, match="closeable async iterator"):
        ExecutionStream(lambda _owned_records: object())


@pytest.mark.asyncio
async def test_deadline_expiring_during_authorization_starts_no_provider_call():
    executor, breaker, clock, _, first, _, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 4, 1)
    )

    async def authorize(_target, _sequence):
        clock.now = 1.0
        return True

    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates, ordered=("gemini",), authorize=authorize)
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_replay_permission_revoked_during_fallback_admission_releases_permit():
    executor, breaker, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    state = {"permitted": True}
    original = breaker.acquire

    async def acquire(provider):
        admission = await original(provider)
        if provider == "groq":
            state["permitted"] = False
        return admission

    breaker.acquire = acquire
    with pytest.raises(ProviderTimeoutError):
        await executor.complete(
            request(),
            plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=lambda: state["permitted"],
        )
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_iteration_deadline_after_first_chunk_abandons_permit():
    executor, breaker, clock, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 4, 1)
    )
    first.stream_actions = [[chunk("model-a"), chunk("model-a", finish="stop")]]
    output = stream(executor, candidates)
    assert (await anext(output)).model == "model-a"
    clock.now = 1.0
    with pytest.raises(ExecutionDeadlineError):
        await anext(output)
    assert second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_repeated_close_is_safe_before_and_after_first_iteration():
    executor, breaker, _, _, first, _, candidates = setup()
    unopened = stream(executor, candidates)
    await unopened.aclose()
    await unopened.aclose()
    assert first.stream_calls == 0
    assert unopened.attempts == ()
    first.stream_actions = [[chunk("model-a")]]
    active = stream(executor, candidates)
    await anext(active)
    await active.aclose()
    await active.aclose()
    assert len(active.attempts) == 1
    assert active.attempts[0].actual_attempt is not None
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_concurrent_stream_iteration_and_close_are_rejected_then_cleaned_up():
    executor, breaker, _, _, first, _, candidates = setup()
    entered = asyncio.Event()

    async def blocked(_request, *, model):
        first.stream_calls += 1
        try:
            yield chunk(model)
            entered.set()
            await asyncio.Event().wait()
        finally:
            first.closes += 1

    first.stream = blocked
    output = stream(executor, candidates)
    await anext(output)
    pending = asyncio.create_task(anext(output))
    await entered.wait()
    with pytest.raises(RuntimeError, match="already running"):
        await anext(output)
    with pytest.raises(RuntimeError, match="already running"):
        await output.aclose()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    await output.aclose()
    assert first.closes == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_preinvoke_deadline_does_not_record_an_unstarted_provider_attempt(monkeypatch):
    import services.gateway.routing.executor as executor_module

    executor, breaker, _, _, first, _, candidates = setup()
    original_record = executor_module.AttemptRecord
    constructed = []

    def capture_record(*args):
        constructed.append(args)
        return original_record(*args)

    monkeypatch.setattr(executor_module, "AttemptRecord", capture_record)
    original_timed = executor._timed
    calls = 0

    async def timed(deadline, operation):
        nonlocal calls
        calls += 1
        if calls == 3:
            raise ExecutionDeadlineError
        return await original_timed(deadline, operation)

    executor._timed = timed
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates, ordered=("gemini",))
    assert first.calls == 0
    assert constructed == []
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_success_finalization_failure_abandons_and_uses_safe_error():
    executor, breaker, _, _, first, _, candidates = setup()
    first.actions = [response("model-a")]

    async def broken_record_success(_permit):
        raise RuntimeError("synthetic-sensitive-marker")

    breaker.record_success = broken_record_success
    with pytest.raises(ExecutionCleanupError) as error:
        await complete(executor, candidates)
    assert "synthetic-sensitive-marker" not in str(error.value)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_deadline_during_provider_execution_cancels_attempt():
    executor, breaker, _, _, first, _, candidates = setup()
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def pending():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    first.actions = [pending]
    calls = 0

    async def runner(operation, _remaining):
        nonlocal calls
        calls += 1
        if calls != 4:
            return await operation()
        task = asyncio.create_task(operation())
        await entered.wait()
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        raise TimeoutError

    executor._timeout_runner = runner
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates)
    assert cancelled.is_set()
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_external_cancellation_during_provider_execution_abandons_permit():
    executor, breaker, _, _, first, _, candidates = setup()
    entered = asyncio.Event()

    async def pending():
        entered.set()
        await asyncio.Event().wait()

    first.actions = [pending]
    task = asyncio.create_task(complete(executor, candidates))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_anyio_cancellation_during_provider_execution_abandons_permit():
    executor, breaker, _, _, first, _, candidates = setup()
    entered = anyio.Event()
    cancelled = False

    async def pending():
        entered.set()
        await anyio.Event().wait()

    async def worker():
        nonlocal cancelled
        try:
            await complete(executor, candidates)
        except asyncio.CancelledError:
            cancelled = True
            raise

    first.actions = [pending]
    with anyio.CancelScope() as scope:
        async with anyio.create_task_group() as group:
            group.start_soon(worker)
            await entered.wait()
            scope.cancel()
    assert cancelled
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_while_waiting_for_circuit_admission_leaves_no_permit():
    executor, breaker, _, _, first, _, candidates = setup()
    authorized = asyncio.Event()
    continue_authorization = asyncio.Event()
    entered = asyncio.Event()
    original = breaker.acquire

    async def authorize(_target, _sequence):
        authorized.set()
        await continue_authorization.wait()
        return True

    async def waiting_acquire(provider):
        entered.set()
        return await original(provider)

    breaker.acquire = waiting_acquire
    task = asyncio.create_task(complete(executor, candidates, authorize=authorize))
    await authorized.wait()
    async with breaker._lock:
        continue_authorization.set()
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_after_admission_before_provider_invocation_abandons_permit():
    executor, breaker, _, _, first, _, candidates = setup()

    class CancellingClock:
        def __init__(self):
            self.reads = 0

        def __call__(self):
            self.reads += 1
            if self.reads == 7:
                raise asyncio.CancelledError
            return 0.0

    executor._clock = CancellingClock()
    with pytest.raises(asyncio.CancelledError):
        await complete(executor, candidates)
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_during_retry_wait_keeps_completed_permit_retired():
    executor, breaker, _, _, first, second, candidates = setup()
    first.actions = [ProviderTimeoutError("gemini")]
    entered = asyncio.Event()

    async def waiting_sleep(_delay):
        entered.set()
        await asyncio.Event().wait()

    executor._sleeper = waiting_sleep
    task = asyncio.create_task(complete(executor, candidates))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_during_permit_finalization_joins_cleanup():
    executor, breaker, _, _, first, _, candidates = setup()
    first.actions = [response("model-a")]
    entered = asyncio.Event()
    release = asyncio.Event()
    original = breaker.record_success

    async def delayed_finish(permit):
        entered.set()
        await release.wait()
        return await original(permit)

    breaker.record_success = delayed_finish
    task = asyncio.create_task(complete(executor, candidates))
    await entered.wait()
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_retry_wait_expiring_deadline_stops_before_fallback():
    executor, breaker, clock, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=2), 4, 1)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]

    async def expire(_delay):
        clock.now = 1.0

    executor._sleeper = expire
    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates)
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_prefetch_failure_retries_without_mixing_providers():
    executor, breaker, _, waits, first, second, candidates = setup()
    first.stream_actions = [ProviderTimeoutError("gemini"), [chunk("model-a", finish="stop")]]
    output = stream(executor, candidates)
    received = [item async for item in output]
    assert [item.model for item in received] == ["model-a"]
    assert [item.outcome for item in output.attempts] == ["provider_timeout", "success"]
    assert len({item.actual_attempt.attempt_id for item in output.attempts}) == 2
    assert waits == [0.5] and second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_prefetch_retry_exhaustion_falls_back_before_first_chunk():
    executor, _, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.stream_actions = [ProviderTimeoutError("gemini")]
    second.stream_actions = [[chunk("model-b", finish="stop")]]
    output = stream(executor, candidates)
    received = [item async for item in output]
    assert [item.model for item in received] == ["model-b"]
    assert [item.fallback for item in output.attempts] == [False, True]
    assert len({item.actual_attempt.attempt_id for item in output.attempts}) == 2


@pytest.mark.asyncio
async def test_stream_returns_original_chunks_and_actual_usage_unchanged():
    executor, _, _, _, first, _, candidates = setup()
    finished = chunk("model-a", finish="stop")
    usage_only = ChatCompletionChunk.model_validate(
        {
            "id": "c1",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "model-a",
            "choices": [],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
        }
    )
    first.stream_actions = [[finished, usage_only]]
    output = stream(executor, candidates)
    received = [item async for item in output]
    assert received == [finished, usage_only]
    assert received[0] is finished and received[1] is usage_only
    assert output.attempts[-1].outcome == "success"


@pytest.mark.asyncio
async def test_stream_post_yield_failure_never_switches_provider():
    executor, breaker, _, _, first, second, candidates = setup()
    first.stream_actions = [[chunk("model-a"), ProviderTimeoutError("gemini")]]
    output = stream(executor, candidates)
    assert (await anext(output)).model == "model-a"
    with pytest.raises(ProviderTimeoutError):
        await anext(output)
    assert second.stream_calls == 0 and first.closes == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_early_close_abandons_live_permit():
    executor, breaker, _, _, first, _, candidates = setup()
    first.stream_actions = [[chunk("model-a"), chunk("model-a", finish="stop")]]
    output = stream(executor, candidates)
    await anext(output)
    assert (await breaker.snapshot("gemini")).in_flight == 1
    await output.aclose()
    assert first.closes == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert output.attempts[-1].outcome == "abandoned"


@pytest.mark.asyncio
async def test_stream_iteration_cancellation_closes_iterator_and_permit():
    executor, breaker, _, _, first, _, candidates = setup()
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
    output = stream(executor, candidates)
    await anext(output)
    task = asyncio.create_task(anext(output))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert first.closes == 1
    assert len(output.attempts) == 1
    assert output.attempts[0].actual_attempt is not None
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_closure_interrupted_by_cancellation_joins_cleanup():
    executor, breaker, _, _, first, _, candidates = setup()
    entered = asyncio.Event()
    release = asyncio.Event()

    class SlowCloseIterator:
        def __init__(self):
            self.first = True

        async def __anext__(self):
            if self.first:
                self.first = False
                return chunk("model-a")
            await asyncio.Event().wait()

        async def aclose(self):
            entered.set()
            await release.wait()
            first.closes += 1

    first.stream = lambda _request, *, model: SlowCloseIterator()
    output = stream(executor, candidates)
    await anext(output)
    closing = asyncio.create_task(output.aclose())
    await entered.wait()
    closing.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert first.closes == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_empty_stream_is_protocol_failure_and_does_not_fallback():
    executor, breaker, _, _, first, second, candidates = setup()
    first.stream_actions = [[]]
    output = stream(executor, candidates)
    from services.gateway.providers.errors import ProviderProtocolError

    with pytest.raises(ProviderProtocolError):
        await anext(output)
    assert second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_truncated_stream_after_first_chunk_is_not_success_or_fallback():
    from services.gateway.providers.errors import ProviderProtocolError

    executor, breaker, _, _, first, second, candidates = setup()
    first.stream_actions = [[chunk("model-a")]]
    second.stream_actions = [[chunk("model-b", finish="stop")]]
    output = stream(executor, candidates)
    assert (await anext(output)).model == "model-a"
    with pytest.raises(ProviderProtocolError):
        await anext(output)
    assert second.stream_calls == 0
    assert output.attempts[-1].outcome == "provider_protocol_error"
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_stream_cleanup_failure_preserves_original_provider_error(caplog):
    executor, breaker, _, _, first, second, candidates = setup()

    class FailingIterator:
        async def __anext__(self):
            raise ProviderTimeoutError("gemini")

        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-marker")

    first.stream = lambda _request, *, model: FailingIterator()
    output = stream(executor, candidates, replay_permitted=False)
    with pytest.raises(ProviderTimeoutError):
        await anext(output)
    assert second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert "synthetic-sensitive-marker" not in caplog.text


def test_chaos_header_is_exact_bounded_and_registered():
    registry = ProviderRegistry()
    registry.register(Adapter("gemini", "model-a"))
    assert parse_chaos_header([], registry) is None
    assert parse_chaos_header([(b"X-Tomato-Chaos", b"fail-provider=gemini")], registry) == (
        ChaosDirective("gemini")
    )
    bad = (
        b"",
        b"fail-provider=",
        b"fail-provider=groq",
        b"fail-provider=*",
        b"fail-provider=Gemini",
        b"fail-provider=gemini ",
        b" fail-provider=gemini",
        b"fail-provider=gemini,fail-provider=groq",
        b"fail-provider=gemini;other=1",
        b"disconnect=gemini",
        b"fail-provider=" + b"x" * 100,
        b"fail-provider=\xff",
    )
    for value in bad:
        with pytest.raises(ChaosDirectiveError) as error:
            parse_chaos_header([(b"x-tomato-chaos", value)], registry)
        if value:
            assert value.decode("latin1") not in str(error.value)
    with pytest.raises(ChaosDirectiveError):
        parse_chaos_header([(b"x-tomato-chaos", b"fail-provider=gemini")] * 2, registry)
    with pytest.raises(ChaosDirectiveError):
        parse_chaos_header(
            [
                (b"X-Tomato-Chaos", b"fail-provider=gemini"),
                (b"x-tomato-chaos", b"fail-provider=gemini"),
            ],
            registry,
        )
    with pytest.raises(ChaosDirectiveError):
        parse_chaos_header([(b"X-Tomato-Chaos ", b"fail-provider=gemini")], registry)
    with pytest.raises(ChaosDirectiveError):
        parse_chaos_header([(b"x-tomato-chaos", b"fail-provider=gemini,groq")], registry)


def test_chaos_authorization_requires_enabled_authenticated_policy_member():
    registry = ProviderRegistry()
    registry.register(Adapter("gemini", "model-a"))
    raw = [(b"x-tomato-chaos", b"fail-provider=gemini")]
    policies = EvaluationPolicyStore()
    policies.store("eval_one", EvaluationPolicy(60, 1000, ()))
    evaluation = AuthenticatedTeam("eval_one", "Evaluation team", "key_one")
    ordinary = AuthenticatedTeam("ordinary", "Ordinary team", "key_two")
    forged_prefix = AuthenticatedTeam("eval_unprovisioned", "Other team", "key_three")
    assert authorize_chaos_header(
        raw, registry, enable_eval_hooks=True, team=evaluation, policies=policies
    ) == ChaosDirective("gemini")
    for enabled, team, store in (
        (False, evaluation, policies),
        (True, ordinary, policies),
        (True, forged_prefix, policies),
        (True, None, policies),
        (True, evaluation, None),
    ):
        with pytest.raises(ChaosAuthorizationError, match="unavailable"):
            authorize_chaos_header(
                raw, registry, enable_eval_hooks=enabled, team=team, policies=store
            )
    assert (
        authorize_chaos_header([], registry, enable_eval_hooks=False, team=None, policies=None)
        is None
    )


@pytest.mark.asyncio
async def test_concurrent_chaos_authorization_keeps_team_membership_isolated():
    registry = ProviderRegistry()
    registry.register(Adapter("gemini", "model-a"))
    policies = EvaluationPolicyStore()
    policies.store("eval_one", EvaluationPolicy(60, 1000, ()))
    raw = [(b"x-tomato-chaos", b"fail-provider=gemini")]
    ready = (asyncio.Event(), asyncio.Event())
    release = asyncio.Event()

    async def decide(team, index):
        ready[index].set()
        await release.wait()
        try:
            return authorize_chaos_header(
                raw, registry, enable_eval_hooks=True, team=team, policies=policies
            )
        except ChaosAuthorizationError:
            return None

    allowed = asyncio.create_task(
        decide(AuthenticatedTeam("eval_one", "Evaluation team", "key_one"), 0)
    )
    denied = asyncio.create_task(
        decide(AuthenticatedTeam("ordinary", "Ordinary team", "key_two"), 1)
    )
    await asyncio.wait_for(asyncio.gather(*(item.wait() for item in ready)), 1)
    release.set()
    assert await allowed == ChaosDirective("gemini")
    assert await denied is None


def test_chaos_metadata_is_bounded_and_immutable():
    directive = ChaosDirective("gemini")
    evidence = ChaosEvidence("gemini")
    with pytest.raises(FrozenInstanceError):
        directive.provider = "groq"
    with pytest.raises(FrozenInstanceError):
        evidence.outcome = "success"
    for invalid in ("*", "Gemini", "g" * 65):
        with pytest.raises(ChaosDirectiveError):
            ChaosDirective(invalid)
        with pytest.raises(ChaosDirectiveError):
            ChaosEvidence(invalid)
    with pytest.raises(ChaosDirectiveError):
        ChaosEvidence("gemini", "provider_timeout")
    with pytest.raises(ValueError, match="synthetic failure evidence"):
        ExecutionUnavailableError([evidence])
    with pytest.raises(ValueError, match="execution result"):
        ExecutionResult(
            response("model-a"),
            (AttemptRecord("gemini", "model-a", 1, "success", False, False),),
            [evidence],
        )


def test_direct_stream_rejects_invalid_synthetic_evidence_from_factory():
    async def events():
        yield chunk("model-a")

    def bad_factory(_records, synthetic):
        synthetic.append("synthetic-sensitive-marker")
        return events()

    output = ExecutionStream(bad_factory, include_synthetic=True)
    with pytest.raises(ValueError, match="synthetic failure evidence") as error:
        _ = output.synthetic_failures
    assert "synthetic-sensitive-marker" not in str(error.value)


@pytest.mark.asyncio
async def test_chaos_primary_falls_back_without_actual_attempt_or_circuit_mutation():
    executor, breaker, _, waits, first, second, candidates = setup()
    before = await breaker.snapshot("gemini")
    second.actions = [response("model-b")]
    req = request()
    ranked = plan(candidates, "gemini", "groq")
    result = await executor.complete(
        req,
        ranked,
        authorize=allow,
        committed=uncommitted,
        replay_permitted=False,
        chaos=ChaosDirective("gemini"),
    )
    assert (first.calls, second.calls, waits) == (0, 1, [])
    assert result.response.model == "model-b"
    assert result.attempts == (AttemptRecord("groq", "model-b", 1, "success", False, False),)
    assert result.synthetic_failures == (ChaosEvidence("gemini"),)
    assert await breaker.snapshot("gemini") == before
    assert req.model == "auto" and ranked.candidates[0].target.provider == "gemini"
    assert "gemini" not in repr(result.synthetic_failures[0])


@pytest.mark.asyncio
async def test_chaos_explicit_target_has_no_substitution_or_actual_attempt():
    executor, breaker, _, _, first, second, candidates = setup()
    with pytest.raises(ExecutionUnavailableError) as error:
        await complete(
            executor,
            candidates,
            ordered=("gemini",),
            req=request(model="model-a"),
            chaos=ChaosDirective("gemini"),
        )
    assert error.value.synthetic_failures == (ChaosEvidence("gemini"),)
    assert (first.calls, second.calls) == (0, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0
    with pytest.raises(ValueError, match="explicit model"):
        await complete(
            executor,
            candidates,
            req=request(model="model-a"),
            chaos=ChaosDirective("gemini"),
        )


@pytest.mark.asyncio
async def test_chaos_absent_or_unvisited_provider_does_not_change_plan():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [response("model-a"), response("model-a")]
    without = await complete(executor, candidates)
    with_unvisited = await complete(executor, candidates, chaos=ChaosDirective("groq"))
    assert (first.calls, second.calls) == (2, 0)
    assert without.synthetic_failures == with_unvisited.synthetic_failures == ()
    assert without.attempts == with_unvisited.attempts
    second.actions = [response("model-b")]
    absent = await complete(executor, candidates, ordered=("groq",), chaos=ChaosDirective("gemini"))
    assert absent.synthetic_failures == () and absent.response.model == "model-b"


@pytest.mark.asyncio
async def test_chaos_injected_alternative_does_not_replay_real_failure():
    executor, breaker, _, waits, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]
    before = await breaker.snapshot("groq")
    observed = []
    with pytest.raises(ProviderTimeoutError):
        await complete(
            executor,
            candidates,
            chaos=ChaosDirective("groq"),
            on_synthetic=observed.append,
        )
    assert (first.calls, second.calls, waits) == (1, 0, [])
    assert await breaker.snapshot("groq") == before
    assert observed == [ChaosEvidence("groq")]


@pytest.mark.asyncio
async def test_attempt_observer_failure_preserves_provider_error_and_safe_diagnostic(caplog):
    executor, _breaker, _clock, _waits, first, second, candidates = setup()
    first.actions = [ProviderAuthenticationError("gemini")]
    observed = []

    def broken(item):
        observed.append(item)
        raise ValueError("synthetic-sensitive-marker")

    with pytest.raises(ProviderAuthenticationError):
        await complete(executor, candidates, on_attempt=broken)
    assert len(observed) == 1
    assert observed[0].outcome == "provider_authentication_error"
    assert first.calls == 1 and second.calls == 0
    assert "Attempt evidence observer failed; internal_error" in caplog.text
    assert "synthetic-sensitive-marker" not in caplog.text


async def test_attempt_observer_cancellation_propagates_after_provider_cleanup():
    executor, breaker, _clock, _waits, first, _second, candidates = setup()
    first.actions = [response("model-a")]
    observed = []

    def cancel(item):
        observed.append(item)
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await complete(executor, candidates, ordered=("gemini",), on_attempt=cancel)
    assert len(observed) == 1 and observed[0].outcome == "success"
    assert first.calls == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


class TrackingAccounting(Accounting):
    def __init__(self):
        super().__init__("AUTHORIZED")
        self.settled = []
        self.uncertain_reasons = []

    async def settle(self, authorization, usage):
        self.settled.append((authorization, usage))
        return await super().settle(authorization, usage)

    async def uncertain(self, authorization, reason):
        self.uncertain_reasons.append((authorization, reason))
        return await super().uncertain(authorization, reason)


def usage_chunk(model, prompt=2, completion=1):
    return ChatCompletionChunk.model_validate(
        {
            "id": "usage",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": model,
            "choices": [],
            "usage": {
                "prompt_tokens": prompt,
                "completion_tokens": completion,
                "total_tokens": prompt + completion,
            },
        }
    )


@pytest.mark.asyncio
async def test_accounting_stream_settles_terminal_usage_without_exposing_unrequested_usage():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    finished = chunk("model-a", finish="stop")
    final_usage = usage_chunk("model-a")
    first.stream_actions = [[finished, final_usage]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    original_request = request(stream=True)

    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=original_request,
        team=team,
        with_pricing=True,
    )
    received = [item async for item in output]

    assert received == [finished]
    assert first.stream_requests[0] is not original_request
    assert first.stream_requests[0].stream_options == StreamOptions(include_usage=True)
    assert original_request.stream_options is None
    assert accounting.settled[0][1] == final_usage.usage
    assert accounting.uncertain_reasons == []
    assert output.attempts[-1].outcome == "success"
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_preserves_explicit_usage_request_and_zero_usage():
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    finished = chunk("model-a", finish="stop")
    final_usage = usage_chunk("model-a", prompt=0, completion=0)
    first.stream_actions = [[finished, final_usage]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    requested = request(stream=True).model_copy(
        update={"stream_options": StreamOptions(include_usage=True)}
    )

    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=requested,
        team=team,
        with_pricing=True,
    )

    assert [item async for item in output] == [finished, final_usage]
    assert first.stream_requests[0].stream_options == StreamOptions(include_usage=True)
    assert accounting.settled[0][1] == final_usage.usage
    assert accounting.uncertain_reasons == []


@pytest.mark.asyncio
async def test_accounting_stream_missing_terminal_usage_retains_uncertain_liability():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [[chunk("model-a", finish="stop")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )
    received = [item async for item in output]

    assert len(received) == 1 and received[0].choices[0].finish_reason == "stop"
    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["missing_usage"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "chunks",
    [
        [
            chunk(
                "model-a",
                usage={"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
            ),
            chunk("model-a", finish="stop"),
        ],
        [chunk("model-a", finish="stop"), usage_chunk("model-a"), usage_chunk("model-a")],
    ],
)
async def test_accounting_stream_malformed_usage_retains_uncertain_liability(chunks):
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [chunks]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )
    [item async for item in output]

    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["malformed_usage"]


@pytest.mark.asyncio
async def test_accounting_stream_conflicting_duplicate_usage_retains_liability():
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [
        [
            chunk("model-a", finish="stop"),
            usage_chunk("model-a", prompt=2, completion=1),
            usage_chunk("model-a", prompt=3, completion=1),
        ]
    ]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    received = [item async for item in output]

    assert len(received) == 1 and received[0].choices[0].finish_reason == "stop"
    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["malformed_usage"]


@pytest.mark.asyncio
async def test_accounting_stream_partial_provider_usage_retains_liability():
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [[chunk("model-a", finish="stop"), ProviderProtocolError("gemini")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).choices[0].finish_reason == "stop"
    with pytest.raises(ProviderProtocolError):
        await anext(output)

    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_error"]


@pytest.mark.asyncio
async def test_accounting_stream_inconsistent_terminal_usage_fails_closed():
    class RejectingAccounting(TrackingAccounting):
        async def settle(self, authorization, usage):
            self.settled.append((authorization, usage))
            if usage.total_tokens != usage.prompt_tokens + usage.completion_tokens:
                return SettlementDecision("CORRUPTED")
            return await super().settle(authorization, usage)

    accounting = RejectingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    final_usage = usage_chunk("model-a").model_copy(
        update={
            "usage": TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=4),
        }
    )
    first.stream_actions = [[chunk("model-a", finish="stop"), final_usage]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).choices[0].finish_reason == "stop"
    with pytest.raises(ExecutionAccountingError):
        await anext(output)

    assert first.stream_calls == 1 and second.stream_calls == 0
    assert len(accounting.settled) == 1
    assert [reason for _, reason in accounting.uncertain_reasons] == ["accounting_failure"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_close_after_usage_retains_uncertain_liability():
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    finished = chunk("model-a", finish="stop")
    final_usage = usage_chunk("model-a")
    first.stream_actions = [[finished, final_usage]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    requested = request(stream=True).model_copy(
        update={"stream_options": StreamOptions(include_usage=True)}
    )
    output = stream(
        executor,
        candidates,
        req=requested,
        team=team,
        with_pricing=True,
    )

    assert await anext(output) == finished
    assert await anext(output) == final_usage
    await output.aclose()

    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["cancellation"]
    assert first.closes == 1


@pytest.mark.asyncio
async def test_accounting_stream_usage_before_provider_failure_retains_liability():
    accounting = TrackingAccounting()
    executor, _, _, _, first, second, candidates = setup(accounting=accounting)
    first.stream_actions = [
        [
            chunk("model-a", finish="stop"),
            usage_chunk("model-a"),
            ProviderTimeoutError("gemini"),
        ]
    ]
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).choices[0].finish_reason == "stop"
    with pytest.raises(ProviderTimeoutError):
        await anext(output)

    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
    assert first.stream_calls == 1 and second.stream_calls == 0


@pytest.mark.asyncio
async def test_accounting_stream_close_before_first_iteration_does_not_reserve_or_invoke():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    await output.aclose()

    assert accounting.calls == []
    assert (first.stream_calls, second.stream_calls) == (0, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_ambiguous_authorization_never_invokes_provider():
    class AmbiguousAccounting(TrackingAccounting):
        async def authorize(self, *args, **kwargs):
            self.calls.append((args, kwargs))
            return AttemptAccountingDecision("AMBIGUOUS")

    accounting = AmbiguousAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    with pytest.raises(ExecutionAccountingError):
        await anext(output)

    assert len(accounting.calls) == 1
    assert (first.stream_calls, second.stream_calls) == (0, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_fallback_gets_independent_authorization():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(
        accounting=accounting,
        policy=ExecutionPolicy(retry=RetryPolicy(max_attempts=1)),
    )
    first.stream_actions = [ProviderTimeoutError("gemini")]
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    received = [item async for item in output]

    assert len(accounting.calls) == 2
    assert first.stream_calls == 1 and second.stream_calls == 1
    assert len(accounting.uncertain_reasons) == 1
    assert len(accounting.settled) == 1
    assert accounting.uncertain_reasons[0][0] is not accounting.settled[0][0]
    assert [item.outcome for item in output.attempts] == ["provider_timeout", "success"]
    assert len(received) == 1 and received[0].model == "model-b"
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_cancellation_during_uncertain_persistence_joins_cleanup():
    uncertain_started = asyncio.Event()
    release_uncertain = asyncio.Event()

    class PausingUncertainAccounting(TrackingAccounting):
        async def uncertain(self, authorization, reason):
            uncertain_started.set()
            await release_uncertain.wait()
            return await super().uncertain(authorization, reason)

    accounting = PausingUncertainAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    first.stream_actions = [ProviderTimeoutError("gemini")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )
    consuming = asyncio.create_task(anext(output))
    await uncertain_started.wait()
    consuming.cancel()
    release_uncertain.set()
    with pytest.raises(asyncio.CancelledError):
        await consuming

    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
    assert first.stream_calls == 1 and second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_synthetic_chaos_does_not_authorize_skipped_provider():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        chaos=ChaosDirective("gemini"),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    received = [item async for item in output]

    assert first.stream_calls == 0 and second.stream_calls == 1
    assert len(accounting.calls) == 1 and accounting.calls[0][2].provider == "groq"
    assert len(accounting.settled) == 1
    assert len(received) == 1 and received[0].model == "model-b"
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_circuit_denial_does_not_authorize_skipped_provider():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(
        breaker_policy=CircuitBreakerPolicy(1, 5),
        accounting=accounting,
    )
    permit = (await breaker.acquire("gemini")).permit
    await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    received = [item async for item in output]

    assert first.stream_calls == 0 and second.stream_calls == 1
    assert len(accounting.calls) == 1 and accounting.calls[0][2].provider == "groq"
    assert len(accounting.settled) == 1
    assert len(received) == 1 and received[0].model == "model-b"
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_early_close_marks_attempt_uncertain():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [
        [chunk("model-a"), chunk("model-a", finish="stop"), usage_chunk("model-a")]
    ]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).model == "model-a"
    await output.aclose()

    assert accounting.settled == []
    assert [reason for _, reason in accounting.uncertain_reasons] == ["cancellation"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_retries_only_after_confirmed_uncertainty_with_new_attempt():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [
        ProviderTimeoutError("gemini"),
        [chunk("model-a", finish="stop"), usage_chunk("model-a")],
    ]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )
    received = [item async for item in output]

    assert len(accounting.calls) == 2
    assert len(accounting.uncertain_reasons) == 1
    assert len(accounting.settled) == 1
    assert first.stream_calls == 2
    assert [item.outcome for item in output.attempts] == ["provider_timeout", "success"]
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert len(received) == 1 and received[0].choices[0].finish_reason == "stop"


@pytest.mark.asyncio
async def test_accounting_stream_never_retries_after_yielding_provider_content():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    first.stream_actions = [[chunk("model-a"), ProviderTimeoutError("gemini")]]
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).model == "model-a"
    with pytest.raises(ProviderTimeoutError):
        await anext(output)

    assert first.stream_calls == 1 and second.stream_calls == 0
    assert len(accounting.calls) == 1
    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_blocks_fallback_when_uncertain_reply_is_ambiguous():
    class AmbiguousAccounting(TrackingAccounting):
        async def uncertain(self, authorization, reason):
            self.uncertain_reasons.append((authorization, reason))
            return UncertainDecision("AMBIGUOUS")

    accounting = AmbiguousAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    first.stream_actions = [ProviderTimeoutError("gemini")]
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    with pytest.raises(ExecutionAccountingError):
        await anext(output)

    assert first.stream_calls == 1 and second.stream_calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_zero_missing_and_malformed_usage_are_distinct():
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    for usage, expected in (
        (None, "missing_usage"),
        ("invalid", "malformed_usage"),
        (None, "zero"),
    ):
        accounting = TrackingAccounting()
        executor, breaker, _, _, adapter, _, candidates = setup(accounting=accounting)
        base = response("model-a")
        if expected == "zero":
            usage = base.usage.model_copy(
                update={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            )
        adapter.actions = [base.model_copy(update={"usage": usage})]
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
        assert adapter.calls == 1
        assert (await breaker.snapshot("gemini")).in_flight == 0
        if expected == "zero":
            assert len(accounting.settled) == 1
            assert accounting.uncertain_reasons == []
        else:
            assert accounting.settled == []
            assert [reason for _, reason in accounting.uncertain_reasons] == [expected]


@pytest.mark.asyncio
async def test_inconsistent_provider_usage_fails_closed_as_uncertain_accounting():
    class RejectingAccounting(TrackingAccounting):
        async def settle(self, authorization, usage):
            self.settled.append((authorization, usage))
            if usage.total_tokens != usage.prompt_tokens + usage.completion_tokens:
                return SettlementDecision("CORRUPTED")
            return await super().settle(authorization, usage)

    accounting = RejectingAccounting()
    executor, breaker, _, _, adapter, fallback, candidates = setup(accounting=accounting)
    valid = response("model-a")
    inconsistent = valid.usage.model_copy(update={"total_tokens": valid.usage.total_tokens + 1})
    adapter.actions = [valid.model_copy(update={"usage": inconsistent})]
    fallback.actions = [response("model-b")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )

    assert adapter.calls == 1 and fallback.calls == 0
    assert [reason for _, reason in accounting.uncertain_reasons] == ["accounting_failure"]
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_reconciliation_failure_fails_closed_and_cleans_permit(caplog):
    class FailingAccounting(TrackingAccounting):
        async def uncertain(self, authorization, reason):
            raise RuntimeError("synthetic-sensitive-marker")

    accounting = FailingAccounting()
    executor, breaker, _, _, adapter, _, candidates = setup(
        accounting=accounting,
        policy=ExecutionPolicy(retry=RetryPolicy(max_attempts=1)),
    )
    adapter.actions = [ProviderTimeoutError("gemini")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert adapter.calls == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert "synthetic-sensitive-marker" not in caplog.text


@pytest.mark.asyncio
async def test_ambiguous_accounting_reconciliation_blocks_retry_and_fallback():
    class AmbiguousAccounting(TrackingAccounting):
        async def uncertain(self, authorization, reason):
            self.uncertain_reasons.append((authorization, reason))
            return UncertainDecision("AMBIGUOUS")

    accounting = AmbiguousAccounting()
    executor, breaker, _, _, first, second, candidates = setup(
        accounting=accounting,
        policy=ExecutionPolicy(retry=RetryPolicy(max_attempts=1)),
    )
    first.actions = [ProviderTimeoutError("gemini")]
    second.actions = [response("model-b")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert first.calls == 1 and second.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_reconciles_after_provider_deadline_expires():
    accounting = TrackingAccounting()
    executor, breaker, clock, _, adapter, _, candidates = setup(
        accounting=accounting,
        policy=ExecutionPolicy(overall_timeout_seconds=1),
    )

    async def expire():
        clock.now = 2.0
        return response("model-a")

    adapter.actions = [expire]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionDeadlineError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert adapter.calls == 1
    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_during_provider_execution_marks_accounting_uncertain():
    accounting = TrackingAccounting()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    started = asyncio.Event()
    never_release = asyncio.Event()

    async def wait_for_cancel():
        started.set()
        await never_release.wait()

    first.actions = [wait_for_cancel]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    task = asyncio.create_task(
        executor.complete(
            request(),
            priced_plan(candidates, "gemini", "groq"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert first.calls == 1 and second.calls == 0
    assert [reason for _, reason in accounting.uncertain_reasons] == ["cancellation"]
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_cancellation_during_accounting_reconciliation_joins_cleanup():
    started = asyncio.Event()
    release = asyncio.Event()

    class PausingAccounting(TrackingAccounting):
        async def settle(self, authorization, usage):
            started.set()
            await release.wait()
            return await super().settle(authorization, usage)

    accounting = PausingAccounting()
    executor, breaker, _, _, adapter, _, candidates = setup(accounting=accounting)
    adapter.actions = [response("model-a")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    task = asyncio.create_task(
        executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    )
    await started.wait()
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(accounting.settled) == 1
    assert [reason for _, reason in accounting.uncertain_reasons] == ["cancellation"]
    assert adapter.calls == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_retry_and_fallback_get_independent_financial_reconciliation():
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    for fallback in (False, True):
        accounting = TrackingAccounting()
        policy = ExecutionPolicy(retry=RetryPolicy(max_attempts=1)) if fallback else None
        executor, breaker, _, _, first, second, candidates = setup(
            accounting=accounting, policy=policy
        )
        first.actions = [ProviderTimeoutError("gemini")]
        if fallback:
            second.actions = [response("model-b")]
            ordered = ("gemini", "groq")
        else:
            first.actions.append(response("model-a"))
            ordered = ("gemini",)
        result = await executor.complete(
            request(),
            priced_plan(candidates, *ordered),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
        assert len(result.attempts) == 2
        assert len(accounting.calls) == 2
        assert len(accounting.settled) == 1
        assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
        assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_reconstructed_authorization_cannot_repeat_provider_invocation():
    class ReconstructingAccounting(Accounting):
        def __init__(self):
            super().__init__("AUTHORIZED")
            self.saved = None

        async def authorize(self, team, chat_request, target, pricing):
            if self.saved is None:
                decision = await super().authorize(team, chat_request, target, pricing)
                self.saved = decision.authorization
                return decision
            return AttemptAccountingDecision("AUTHORIZED", replace(self.saved))

    accounting = ReconstructingAccounting()
    executor, _, _, _, adapter, _, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    priced = priced_plan(candidates, "gemini")
    adapter.actions = [response("model-a"), response("model-a")]
    await executor.complete(
        request(),
        priced,
        authorize=allow,
        committed=uncommitted,
        replay_permitted=True,
        team=team,
    )
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced,
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert adapter.calls == 1


@pytest.mark.asyncio
async def test_copied_and_direct_authorizations_are_not_issued():
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    req = request()
    target = ResolvedTarget("gemini", "model-a")
    pricing = PricingSnapshot(target, Decimal("1"), Decimal("1"), "synthetic-test")
    issued = (await Accounting().authorize(team, req, target, pricing)).authorization
    assert issued is not None

    class FixedAccounting:
        def __init__(self, receipt):
            self.receipt = receipt

        async def authorize(self, *_args):
            return AttemptAccountingDecision("AUTHORIZED", self.receipt)

    for receipt in (
        copy.copy(issued),
        replace(issued),
        AttemptAccountingAuthorization(issued.record, issued.transition_id),
    ):
        executor, _, _, _, adapter, _, candidates = setup(accounting=FixedAccounting(receipt))
        with pytest.raises(ExecutionAccountingError):
            await executor.complete(
                req,
                priced_plan(candidates, "gemini"),
                authorize=allow,
                committed=uncommitted,
                replay_permitted=True,
                team=team,
            )
        assert adapter.calls == 0


@pytest.mark.asyncio
async def test_concurrent_consumption_of_one_issued_authorization_invokes_once():
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    req = request()
    target = ResolvedTarget("gemini", "model-a")
    pricing = PricingSnapshot(target, Decimal("1"), Decimal("1"), "synthetic-test")
    issued = (await Accounting().authorize(team, req, target, pricing)).authorization
    assert issued is not None

    class FixedAccounting(Accounting):
        async def authorize(self, *_args):
            return AttemptAccountingDecision("AUTHORIZED", issued)

    accounting = FixedAccounting()
    executor_one, _, _, _, adapter_one, _, candidates_one = setup(accounting=accounting)
    executor_two, _, _, _, adapter_two, _, candidates_two = setup(accounting=accounting)
    adapter_one.actions = [response("model-a")]
    adapter_two.actions = [response("model-a")]
    results = await asyncio.gather(
        *(
            executor.complete(
                req,
                priced_plan(candidates, "gemini"),
                authorize=allow,
                committed=uncommitted,
                replay_permitted=True,
                team=team,
            )
            for executor, candidates in (
                (executor_one, candidates_one),
                (executor_two, candidates_two),
            )
        ),
        return_exceptions=True,
    )
    assert sum(isinstance(item, ExecutionResult) for item in results) == 1
    assert sum(isinstance(item, ExecutionAccountingError) for item in results) == 1
    assert adapter_one.calls + adapter_two.calls == 1


async def test_attempt_observer_work_cannot_finish_after_executor_deadline():
    executor, _breaker, clock, _waits, first, _second, candidates = setup(
        policy=ExecutionPolicy(overall_timeout_seconds=1)
    )
    first.actions = [response("model-a")]

    def expire(_item):
        clock.now = 2.0

    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates, ordered=("gemini",), on_attempt=expire)
    assert first.calls == 1


async def test_attempt_observer_deadline_does_not_replace_prior_nonretryable_provider_error():
    executor, _breaker, clock, _waits, first, _second, candidates = setup(
        policy=ExecutionPolicy(overall_timeout_seconds=1)
    )
    first.actions = [ProviderAuthenticationError("gemini")]

    def expire(_item):
        clock.now = 2.0

    with pytest.raises(ProviderAuthenticationError):
        await complete(executor, candidates, ordered=("gemini",), on_attempt=expire)
    assert first.calls == 1


async def test_chaos_observer_error_preserves_prior_provider_failure(caplog):
    executor, breaker, _, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 4, 30)
    )
    first.actions = [ProviderTimeoutError("gemini")]

    def broken(_event):
        raise RuntimeError("synthetic-sensitive-marker")

    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates, chaos=ChaosDirective("groq"), on_synthetic=broken)
    assert (first.calls, second.calls) == (1, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0
    assert "synthetic-sensitive-marker" not in caplog.text


@pytest.mark.asyncio
async def test_chaos_observer_deadline_expiry_precedes_no_candidate_error():
    executor, _, clock, _, first, _, candidates = setup(policy=ExecutionPolicy(RetryPolicy(), 4, 1))

    def expire(_event):
        clock.now = 1.0

    with pytest.raises(ExecutionDeadlineError):
        await complete(
            executor,
            candidates,
            ordered=("gemini",),
            chaos=ChaosDirective("gemini"),
            on_synthetic=expire,
        )
    assert first.calls == 0


@pytest.mark.asyncio
async def test_chaos_observer_cancellation_propagates_without_provider_or_permit():
    executor, breaker, _, _, first, second, candidates = setup()

    def cancel(_event):
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await complete(executor, candidates, chaos=ChaosDirective("gemini"), on_synthetic=cancel)
    assert (first.calls, second.calls) == (0, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_untrusted_or_unregistered_chaos_directive_fails_before_io():
    executor, _, _, _, first, second, candidates = setup()
    for invalid in ("gemini", ChaosDirective("unknown")):
        with pytest.raises(ValueError, match="chaos"):
            await complete(executor, candidates, chaos=invalid)
    assert (first.calls, second.calls) == (0, 0)


@pytest.mark.asyncio
async def test_chaos_observer_failure_is_logged_safely_and_fallback_continues(caplog):
    executor, breaker, _, _, first, second, candidates = setup()
    second.actions = [response("model-b")]

    def broken(_event):
        raise RuntimeError("synthetic-sensitive-marker")

    result = await complete(
        executor, candidates, chaos=ChaosDirective("gemini"), on_synthetic=broken
    )
    assert result.synthetic_failures == (ChaosEvidence("gemini"),)
    assert "Chaos evidence observer failed; internal_error" in caplog.text
    assert "synthetic-sensitive-marker" not in caplog.text
    assert (first.calls, second.calls) == (0, 1)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_chaos_skips_all_models_of_injected_provider_once():
    executor, _, _, _, first, second, candidates = setup()
    first.extra_models["model-c"] = CAPS
    candidates["gemini2"] = RoutingCandidate(
        ModelProfile(ResolvedTarget("gemini", "model-c")), CAPS
    )
    second.actions = [response("model-b")]
    observed = []
    result = await complete(
        executor,
        candidates,
        ordered=("gemini", "gemini2", "groq"),
        chaos=ChaosDirective("gemini"),
        on_synthetic=observed.append,
    )
    assert (first.calls, second.calls) == (0, 1)
    assert result.synthetic_failures == (ChaosEvidence("gemini"),)
    assert observed == [ChaosEvidence("gemini")]
    assert len(result.attempts) == 1 and result.attempts[0].sequence == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["closed", "open", "half_open"])
async def test_chaos_does_not_mutate_any_circuit_state(state):
    executor, breaker, clock, _, first, _, candidates = setup(
        breaker_policy=CircuitBreakerPolicy(1, 5)
    )
    recovery = None
    if state != "closed":
        permit = (await breaker.acquire("gemini")).permit
        await breaker.record_failure(permit, classify_failure(ProviderTimeoutError("gemini")))
        if state == "half_open":
            clock.now = 5.0
            recovery = (await breaker.acquire("gemini")).permit
    before = await breaker.snapshot("gemini")
    with pytest.raises(ExecutionUnavailableError):
        await complete(executor, candidates, ordered=("gemini",), chaos=ChaosDirective("gemini"))
    assert await breaker.snapshot("gemini") == before
    assert first.calls == 0
    if recovery is not None:
        assert await breaker.record_success(recovery)
        assert (await breaker.snapshot("gemini")).state is CircuitState.CLOSED


@pytest.mark.asyncio
async def test_real_failure_still_updates_circuit_after_chaos_request():
    executor, breaker, _, _, first, _, candidates = setup(breaker_policy=CircuitBreakerPolicy(1, 5))
    with pytest.raises(ExecutionUnavailableError):
        await complete(executor, candidates, ordered=("gemini",), chaos=ChaosDirective("gemini"))
    first.actions = [ProviderTimeoutError("gemini")]
    with pytest.raises(ProviderTimeoutError):
        await complete(executor, candidates, ordered=("gemini",))
    assert (await breaker.snapshot("gemini")).state is CircuitState.OPEN


@pytest.mark.asyncio
async def test_chaos_alternative_still_requires_authorization_and_deadline():
    executor, breaker, clock, _, first, second, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 1, 1)
    )

    async def deny(_target, _sequence):
        return False

    with pytest.raises(ExecutionAuthorizationError):
        await complete(executor, candidates, authorize=deny, chaos=ChaosDirective("gemini"))
    assert (first.calls, second.calls) == (0, 0)
    assert (await breaker.snapshot("groq")).in_flight == 0
    clock.now = 0.0

    async def expire(_target, _sequence):
        clock.now = 1.0
        return True

    with pytest.raises(ExecutionDeadlineError):
        await complete(executor, candidates, authorize=expire, chaos=ChaosDirective("gemini"))
    assert second.calls == 0


@pytest.mark.asyncio
async def test_chaos_stream_fallback_and_early_close_own_permit():
    executor, breaker, _, _, first, second, candidates = setup()
    second.stream_actions = [[chunk("model-b"), chunk("model-b", finish="stop")]]
    output = stream(executor, candidates, chaos=ChaosDirective("gemini"), replay_permitted=False)
    assert (await anext(output)).model == "model-b"
    assert output.synthetic_failures == (ChaosEvidence("gemini"),)
    assert output.attempts == ()
    await output.aclose()
    assert output.attempts[0].outcome == "abandoned"
    assert output.attempts[0].fallback is False
    assert (first.stream_calls, second.stream_calls) == (0, 1)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_chaos_stream_terminal_failure_retains_evidence_without_success():
    executor, breaker, _, _, first, second, candidates = setup()
    second.stream_actions = [[chunk("model-b")]]
    output = stream(executor, candidates, chaos=ChaosDirective("gemini"))
    assert (await anext(output)).model == "model-b"
    with pytest.raises(ProviderProtocolError):
        await anext(output)
    assert output.synthetic_failures == (ChaosEvidence("gemini"),)
    assert output.attempts[-1].outcome == "provider_protocol_error"
    assert (first.stream_calls, second.stream_calls) == (0, 1)
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.asyncio
async def test_chaos_stream_observer_cancellation_retains_evidence_without_permit():
    executor, breaker, _, _, first, second, candidates = setup()

    def cancel(_event):
        raise asyncio.CancelledError

    output = stream(executor, candidates, chaos=ChaosDirective("gemini"), on_synthetic=cancel)
    with pytest.raises(asyncio.CancelledError):
        await anext(output)
    assert output.synthetic_failures == (ChaosEvidence("gemini"),)
    assert output.attempts == ()
    assert (first.stream_calls, second.stream_calls) == (0, 0)
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_concurrent_chaos_and_normal_requests_are_isolated():
    executor, breaker, _, _, first, second, candidates = setup()
    entered = [asyncio.Event(), asyncio.Event()]
    release = asyncio.Event()

    async def gemini_action():
        entered[0].set()
        await release.wait()
        return response("model-a")

    async def groq_action():
        entered[1].set()
        await release.wait()
        return response("model-b")

    first.actions = [gemini_action]
    second.actions = [groq_action]
    chaos_task = asyncio.create_task(complete(executor, candidates, chaos=ChaosDirective("gemini")))
    normal_task = asyncio.create_task(complete(executor, candidates))
    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered)), 1)
    release.set()
    chaos_result, normal_result = await asyncio.gather(chaos_task, normal_task)
    assert chaos_result.response.model == "model-b"
    assert normal_result.response.model == "model-a"
    assert (first.calls, second.calls) == (1, 1)
    assert chaos_result.synthetic_failures == (ChaosEvidence("gemini"),)
    assert normal_result.synthetic_failures == ()
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_concurrent_different_chaos_targets_are_request_local():
    executor, _, _, _, first, second, candidates = setup()
    first.actions = [response("model-a")]
    second.actions = [response("model-b")]
    gemini, groq = await asyncio.gather(
        complete(executor, candidates, chaos=ChaosDirective("gemini")),
        complete(
            executor,
            candidates,
            ordered=("groq", "gemini"),
            chaos=ChaosDirective("groq"),
        ),
    )
    assert gemini.response.model == "model-b"
    assert groq.response.model == "model-a"
    assert gemini.synthetic_failures == (ChaosEvidence("gemini"),)
    assert groq.synthetic_failures == (ChaosEvidence("groq"),)
    assert (first.calls, second.calls) == (1, 1)


def priced_plan(candidates, *ordered):
    prepared = {}
    for name in ordered:
        old = candidates[name]
        target = old.target
        profile = ModelProfile(
            target,
            Decimal("1"),
            Decimal("1"),
            metadata_provenance="synthetic-test",
        )
        prepared[name] = RoutingCandidate(profile, CAPS)
    lexical = tuple(prepared[name] for name in sorted(ordered))
    discovery = RoutingPlan(RoutingPolicy("cheapest"), lexical)
    ranked = tuple(
        RankedCandidate(prepared[name], Decimal(index)) for index, name in enumerate(ordered)
    )
    return RankedPlan(discovery, TokenEstimate(1, 1), ranked)


@pytest.mark.asyncio
async def test_accounting_stream_settlement_failure_blocks_fallback_and_cleans_permit():
    class FailingSettlement(TrackingAccounting):
        async def settle(self, authorization, usage):
            self.settled.append((authorization, usage))
            raise RuntimeError("synthetic-sensitive-settlement-marker")

    accounting = FailingSettlement()
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    first.stream_actions = [[chunk("model-a", finish="stop"), usage_chunk("model-a")]]
    second.stream_actions = [[chunk("model-b", finish="stop"), usage_chunk("model-b")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    with pytest.raises(ExecutionAccountingError):
        [item async for item in output]

    assert first.stream_calls == 1 and second.stream_calls == 0
    assert [reason for _, reason in accounting.uncertain_reasons] == ["accounting_failure"]
    assert (await breaker.snapshot("gemini")).in_flight == 0
    assert (await breaker.snapshot("groq")).in_flight == 0


@pytest.mark.parametrize("changed", ["commitment", "replay"])
@pytest.mark.asyncio
async def test_accounting_stream_rechecks_commitment_and_replay_before_provider_io(changed):
    accounting = TrackingAccounting()
    state = {"committed": False, "replay": True}
    original_authorize = accounting.authorize

    async def changing_authorize(team, chat_request, target, pricing):
        result = await original_authorize(team, chat_request, target, pricing)
        state["committed"] = changed == "commitment"
        state["replay"] = changed != "replay"
        return result

    accounting.authorize = changing_authorize
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    first.stream_actions = [[chunk("model-a", finish="stop"), usage_chunk("model-a")]]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
        committed=lambda: state["committed"],
        replay_permitted=lambda: state["replay"],
    )

    with pytest.raises(ExecutionAccountingError):
        await anext(output)

    assert first.stream_calls == 0
    assert [reason for _, reason in accounting.uncertain_reasons] == ["accounting_failure"]
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_stream_requires_declared_streaming_usage_capability():
    accounting = TrackingAccounting()
    executor, _, _, _, first, _, candidates = setup(accounting=accounting)
    first.caps = replace(CAPS, streaming_usage_reporting=False)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    with pytest.raises(ValueError, match="incompatible model"):
        await anext(output)

    assert accounting.calls == []
    assert first.stream_calls == 0


@pytest.mark.asyncio
async def test_accounting_stream_deadline_marks_live_attempt_uncertain():
    accounting = TrackingAccounting()
    executor, breaker, clock, _, first, _, candidates = setup(
        accounting=accounting,
        policy=ExecutionPolicy(RetryPolicy(), 4, 1),
    )
    first.stream_actions = [
        [chunk("model-a"), chunk("model-a", finish="stop"), usage_chunk("model-a")]
    ]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    output = stream(
        executor,
        candidates,
        ordered=("gemini",),
        req=request(stream=True),
        team=team,
        with_pricing=True,
    )

    assert (await anext(output)).model == "model-a"
    clock.now = 1.0
    with pytest.raises(ExecutionDeadlineError):
        await anext(output)

    assert [reason for _, reason in accounting.uncertain_reasons] == ["provider_timeout"]
    assert first.closes == 1
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_configured_accounting_authorizes_each_real_attempt():
    accounting = Accounting("AUTHORIZED")
    executor, breaker, _, _, first, second, candidates = setup(accounting=accounting)
    first.actions = [ProviderTimeoutError("gemini"), response("model-a")]
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    result = await executor.complete(
        request(),
        priced_plan(candidates, "gemini"),
        authorize=allow,
        committed=uncommitted,
        replay_permitted=True,
        team=team,
    )
    assert result.response.model == "model-a"
    assert len(accounting.calls) == 2
    assert first.calls == 2
    assert all(item.actual_attempt.team_id == team.team_id for item in result.attempts)
    assert len({item.actual_attempt.attempt_id for item in result.attempts}) == 2
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_denial_ambiguous_and_missing_team_do_not_invoke_provider():
    denied = Accounting("DENIED")
    executor, breaker, _, _, first, _, candidates = setup(accounting=denied)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert len(denied.calls) == 1
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0

    ambiguous = Accounting("AMBIGUOUS")
    executor, breaker, _, _, first, _, candidates = setup(accounting=ambiguous)
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert len(ambiguous.calls) == 1
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0

    missing_team = Accounting("AUTHORIZED")
    executor, breaker, _, _, first, _, candidates = setup(accounting=missing_team)
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
        )
    assert missing_team.calls == []
    assert first.calls == 0


@pytest.mark.asyncio
async def test_missing_completion_pricing_fails_but_accounted_streaming_is_supported():
    accounting = Accounting("AUTHORIZED")
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert accounting.calls == []
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0

    first.stream_actions = [[chunk("model-a", finish="stop"), usage_chunk("model-a")]]
    output = executor.stream(
        request(stream=True),
        priced_plan(candidates, "gemini"),
        authorize=allow,
        committed=uncommitted,
        replay_permitted=True,
        team=team,
    )
    received = [item async for item in output]
    assert len(received) == 1 and received[0].choices[0].finish_reason == "stop"
    assert first.stream_calls == 1 and len(accounting.calls) == 1


@pytest.mark.asyncio
async def test_deadline_during_accounting_starts_no_provider_and_cleans_permit():
    accounting = Accounting("AUTHORIZED")

    async def delayed_authorize(team, chat_request, target, pricing):
        accounting.calls.append((team, chat_request, target, pricing))
        clock.now = 1.0
        return await Accounting.authorize(accounting, team, chat_request, target, pricing)

    accounting.authorize = delayed_authorize
    executor, breaker, clock, _, first, _, candidates = setup(
        policy=ExecutionPolicy(RetryPolicy(), 4, 1),
        accounting=accounting,
    )
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionDeadlineError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.parametrize("changed", ["commitment", "replay"])
@pytest.mark.asyncio
async def test_commitment_and_replay_changes_during_accounting_block_provider(changed):
    accounting = Accounting("AUTHORIZED")
    state = {"committed": False, "replay": True}

    async def changing_authorize(team, chat_request, target, pricing):
        accounting.calls.append((team, chat_request, target, pricing))
        state["committed"] = changed == "commitment"
        state["replay"] = changed != "replay"
        return await Accounting.authorize(accounting, team, chat_request, target, pricing)

    accounting.authorize = changing_authorize
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=lambda: state["committed"],
            replay_permitted=lambda: state["replay"],
            team=team,
        )
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_accounting_authorization_rejects_wrong_target_and_reuse():
    accounting = Accounting("AUTHORIZED")
    executor, breaker, _, _, first, _, candidates = setup(accounting=accounting)
    team = AuthenticatedTeam("team_a", "Team A", "key_a")

    wrong_target_accounting = Accounting("AUTHORIZED")

    async def wrong_authorize(team, chat_request, target, pricing):
        wrong_target_accounting.calls.append((team, chat_request, target, pricing))
        wrong_pricing = PricingSnapshot(
            ResolvedTarget("groq", "model-b"),
            Decimal("1"),
            Decimal("1"),
            "synthetic-test",
        )
        estimated = estimate_request_cost(chat_request, wrong_pricing)
        reservation = ReservationRequest(
            team.team_id,
            ReservationId.new(),
            ReservationId.new(),
            estimated.cost,
            wrong_pricing,
        )
        transition = ReservationId.new()
        record = ReservationRecord(
            reservation,
            "a" * 32,
            1,
            "IN_FLIGHT",
            transition,
        )
        authorization = AttemptAccountingAuthorization(record, transition)
        return AttemptAccountingDecision("AUTHORIZED", authorization)

    wrong_target_accounting.authorize = wrong_authorize
    executor, breaker, _, _, first, _, candidates = setup(accounting=wrong_target_accounting)
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            priced_plan(candidates, "gemini"),
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert first.calls == 0
    assert (await breaker.snapshot("gemini")).in_flight == 0

    class ReusingAccounting(Accounting):
        def __init__(self):
            super().__init__("AUTHORIZED")
            self.authorization = None

        async def authorize(self, team, chat_request, target, pricing):
            if self.authorization is None:
                result = await super().authorize(team, chat_request, target, pricing)
                self.authorization = result.authorization
                return result
            return AttemptAccountingDecision("AUTHORIZED", self.authorization)

    reusing = ReusingAccounting()
    executor, breaker, _, _, first, _, candidates = setup(accounting=reusing)
    plan = priced_plan(candidates, "gemini")
    first.actions = [response("model-a"), response("model-a")]
    await executor.complete(
        request(),
        plan,
        authorize=allow,
        committed=uncommitted,
        replay_permitted=True,
        team=team,
    )
    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            request(),
            plan,
            authorize=allow,
            committed=uncommitted,
            replay_permitted=True,
            team=team,
        )
    assert first.calls == 1
