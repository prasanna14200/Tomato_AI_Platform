"""Request-scoped control-plane gateway behavior."""

import asyncio
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.accounting.budget import (
    AttemptAccountingAuthorization,
    AttemptAccountingDecision,
    BudgetLedgerIdentity,
    ReservationId,
    ReservationRecord,
    ReservationRequest,
    SettlementDecision,
    TransitionDecision,
    UncertainDecision,
)
from services.gateway.accounting.pricing import estimate_request_cost
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.control_plane import (
    ControlPlaneRequestError,
    GatewayControlPlane,
)
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.backoff import RetryPolicy
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.estimator import TokenEstimate, estimate_tokens
from services.gateway.routing.executor import (
    ExecutionAccountingError,
    ExecutionPolicy,
    ResilienceExecutor,
)
from services.gateway.routing.models import (
    ModelProfile,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
)
from services.gateway.routing.policies import RankedCandidate, RankedPlan

TEAM = AuthenticatedTeam("team_a", "Team A", "key_a")
TARGET = ResolvedTarget("gemini", "gemini-model")
CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=True,
    streamed_tool_calls=True,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)


class ProbeAdapter(ProviderAdapter):
    @property
    def name(self):
        return TARGET.provider

    @property
    def model_capabilities(self):
        return {TARGET.model: CAPABILITIES}

    async def complete(self, request, *, model):
        raise AssertionError("planning must not invoke a provider")

    async def stream(self, request, *, model):
        if False:
            yield None


class AccountingAdapter(ProbeAdapter):
    def __init__(
        self,
        provider: str = "gemini",
        model: str = "gemini-model",
        *,
        fail_completions=0,
        fail_streams=0,
    ):
        self._provider = provider
        self._model = model
        self.fail_completions = fail_completions
        self.fail_streams = fail_streams
        self.complete_requests = []
        self.stream_requests = []

    @property
    def name(self):
        return self._provider

    @property
    def model_capabilities(self):
        return {self._model: CAPABILITIES}

    async def complete(self, request, *, model):
        self.complete_requests.append(request)
        if self.fail_completions:
            self.fail_completions -= 1
            raise ProviderTimeoutError(self.name)
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-accounting-response",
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
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }
        )

    async def stream(self, request, *, model):
        self.stream_requests.append(request)
        if self.fail_streams:
            self.fail_streams -= 1
            raise ProviderTimeoutError(self.name)
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-accounting-chunk",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": "ok"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-accounting-usage",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }
        )


class IdentityRecordingAccounting:
    def __init__(self):
        self.identities = []

    async def authorize(
        self,
        team,
        request,
        target,
        pricing,
        *,
        expected_limit_units,
        expected_generation,
    ):
        self.identities.append((expected_limit_units, expected_generation))
        amount = estimate_request_cost(request, pricing).cost
        reservation = ReservationRequest(
            team.team_id,
            ReservationId.new(),
            ReservationId.new(),
            amount,
            pricing,
        )
        transition_id = ReservationId.new()
        record = ReservationRecord(
            reservation,
            expected_generation,
            len(self.identities),
            "IN_FLIGHT",
            transition_id,
        )
        authorization = AttemptAccountingAuthorization._issue_from_new_transition(
            TransitionDecision("NEW", record=record),
            transition_id,
        )
        return AttemptAccountingDecision("AUTHORIZED", authorization)

    async def settle(self, authorization, usage):
        settled = ReservationRecord(
            authorization.record.request,
            authorization.record.generation,
            authorization.record.state_version,
            "SETTLED",
            authorization.record.transition_id,
            evidence_id=ReservationId.new(),
            actual_cost_units=0,
            usage=usage,
            reconciliation_provenance="synthetic-test",
        )
        return SettlementDecision("SETTLED", record=settled)

    async def uncertain(self, authorization, reason):
        uncertain = ReservationRecord(
            authorization.record.request,
            authorization.record.generation,
            authorization.record.state_version,
            "UNCERTAIN",
            authorization.record.transition_id,
            evidence_id=ReservationId.new(),
            reason=reason,
            reconciliation_provenance="synthetic-test",
        )
        return UncertainDecision("UNCERTAIN", record=uncertain)


def _team(binding: PromptBinding | None = None) -> TeamConfigRecord:
    return TeamConfigRecord(
        team_id=TEAM.team_id,
        name=TEAM.team_name,
        active=True,
        version="team-v1",
        default_target=TARGET,
        routing_policy=RoutingPolicy("fastest"),
        prompt_binding=binding,
    )


def _snapshot(binding: PromptBinding | None = None) -> ControlPlaneSnapshot:
    profile = ModelProfile(
        TARGET,
        latency_estimate_ms=Decimal(10),
        metadata_provenance="synthetic-test",
    )
    provider = ProviderModelRecord(
        target=TARGET,
        capabilities=CAPABILITIES,
        profile=profile,
    )
    return ControlPlaneSnapshot.from_records(
        version="snapshot-v1",
        teams=[_team(binding)],
        providers=[provider],
    )


def _gateway(
    binding: PromptBinding | None = None,
    definitions: tuple[PromptDefinition, ...] = (),
) -> GatewayControlPlane:
    registry = PromptRegistry()
    for definition in definitions:
        registry.register(definition)
    return GatewayControlPlane(ControlPlaneRepository(_snapshot(binding)), registry)


@pytest.mark.asyncio
async def test_concurrent_team_resolutions_keep_prompt_context_request_scoped() -> None:
    prompt_a = _definition("team-a-v1", "Team A private prompt.")
    prompt_b = _definition("team-b-v1", "Team B private prompt.")
    team_b_id = "team_b"
    team_b = TeamConfigRecord(
        team_id=team_b_id,
        name="Team B",
        active=True,
        version="team-v1",
        default_target=TARGET,
        routing_policy=RoutingPolicy("fastest"),
        prompt_binding=PromptBinding(prompt_b.identity),
    )
    provider = ProviderModelRecord(
        target=TARGET,
        capabilities=CAPABILITIES,
        profile=ModelProfile(
            TARGET,
            latency_estimate_ms=Decimal(10),
            metadata_provenance="synthetic-test",
        ),
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="snapshot-v1",
        teams=[_team(PromptBinding(prompt_a.identity)), team_b],
        providers=[provider],
    )
    prompts = PromptRegistry()
    prompts.register(prompt_a)
    prompts.register(prompt_b)
    gateway = GatewayControlPlane(ControlPlaneRepository(snapshot), prompts)

    (effective_a, context_a), (effective_b, context_b) = await asyncio.gather(
        gateway.resolve_request(TEAM, _request(), budget_service=None),
        gateway.resolve_request(
            AuthenticatedTeam(team_b_id, "Team B", "key_b"),
            _request(),
            budget_service=None,
        ),
    )

    assert context_a is not context_b
    assert context_a.resolved_team.team_id == TEAM.team_id
    assert context_b.resolved_team.team_id == team_b_id
    assert effective_a.messages[0].content == prompt_a.content
    assert effective_b.messages[0].content == prompt_b.content


@pytest.mark.asyncio
async def test_gateway_plan_intersects_snapshot_capabilities_with_registered_adapter() -> None:
    class TextOnlyAdapter(ProbeAdapter):
        @property
        def model_capabilities(self):
            return {
                TARGET.model: ModelCapabilities(
                    text_chat=True,
                    streaming=False,
                    function_tools=False,
                    streamed_tool_calls=False,
                    json_object_output=False,
                    json_schema_output=False,
                    token_usage_reporting=True,
                    streaming_usage_reporting=False,
                )
            }

    definition = _definition()
    gateway = _gateway(PromptBinding(definition.identity), (definition,))
    team = TEAM
    request = _request().model_copy(update={"stream": True})
    _, context = await gateway.resolve_request(team, _request(), budget_service=None)
    registry = ProviderRegistry()
    registry.register(TextOnlyAdapter())
    _, plan = gateway.plan(
        request,
        context,
        registry,
        accounting_required=False,
    )

    assert plan.candidates == ()


@pytest.mark.parametrize(
    ("missing_capabilities", "request_options"),
    [
        ({"streaming": False}, {"stream": True}),
        (
            {"function_tools": False},
            {
                "tools": [
                    {
                        "type": "function",
                        "function": {"name": "lookup", "parameters": {"type": "object"}},
                    }
                ]
            },
        ),
        (
            {"streamed_tool_calls": False},
            {
                "stream": True,
                "tools": [
                    {
                        "type": "function",
                        "function": {"name": "lookup", "parameters": {"type": "object"}},
                    }
                ],
            },
        ),
        ({"json_object_output": False}, {"response_format": {"type": "json_object"}}),
        (
            {"json_schema_output": False},
            {
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {"name": "answer", "schema": {"type": "object"}},
                }
            },
        ),
        (
            {"token_usage_reporting": False},
            {"stream": True, "stream_options": {"include_usage": True}},
        ),
        (
            {"streaming_usage_reporting": False},
            {"stream": True, "stream_options": {"include_usage": True}},
        ),
        (
            {"streaming": False, "function_tools": False, "json_schema_output": False},
            {
                "stream": True,
                "tools": [
                    {
                        "type": "function",
                        "function": {"name": "lookup", "parameters": {"type": "object"}},
                    }
                ],
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {"name": "answer", "schema": {"type": "object"}},
                },
            },
        ),
    ],
)
async def test_gateway_plan_excludes_adapter_missing_each_requested_capability(
    missing_capabilities,
    request_options,
) -> None:
    class LimitedAdapter(ProbeAdapter):
        @property
        def model_capabilities(self):
            return {TARGET.model: replace(CAPABILITIES, **missing_capabilities)}

    gateway = _gateway()
    _, context = await gateway.resolve_request(TEAM, _request(), budget_service=None)
    payload = {
        "model": "auto",
        "messages": [{"role": "user", "content": "hello"}],
        **request_options,
    }
    request = ChatCompletionRequest.model_validate(payload)
    registry = ProviderRegistry()
    registry.register(LimitedAdapter())

    _, plan = gateway.plan(request, context, registry, accounting_required=False)

    assert plan.candidates == ()


def _definition(version: str = "v1", content: str = "Registry instructions.") -> PromptDefinition:
    return PromptDefinition(PromptIdentity("assistant", version), content)


def _request(messages: list[dict[str, str]] | None = None) -> ChatCompletionRequest:
    return ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": messages or [{"role": "user", "content": "Hello"}],
        }
    )


@pytest.mark.asyncio
async def test_bound_prompt_is_prepended_and_original_request_is_unchanged() -> None:
    definition = _definition(content="Exact\n registry prompt ")
    gateway = _gateway(PromptBinding(definition.identity), (definition,))
    request = _request(
        [
            {"role": "user", "content": "First"},
            {"role": "assistant", "content": "Second"},
            {"role": "user", "content": "Third"},
        ]
    )
    before = request.model_dump(mode="python")

    effective, context = await gateway.resolve_request(TEAM, request, budget_service=None)

    assert effective.messages[0].role == "system"
    assert effective.messages[0].content == definition.content
    assert effective.messages[1:] == request.messages
    assert effective.model_dump(mode="python") == {
        **before,
        "messages": [
            {
                "role": "system",
                "content": definition.content,
                "tool_calls": None,
                "tool_call_id": None,
            },
            *before["messages"],
        ],
    }
    assert request.model_dump(mode="python") == before
    assert context.prompt_identity == definition.identity


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "messages",
    [
        [{"role": "system", "content": "client instruction"}, {"role": "user", "content": "Hi"}],
        [
            {"role": "system", "content": "first"},
            {"role": "user", "content": "Hi"},
            {"role": "system", "content": "second"},
        ],
    ],
)
async def test_bound_prompt_rejects_one_or_multiple_client_system_messages(messages) -> None:
    definition = _definition()
    gateway = _gateway(PromptBinding(definition.identity), (definition,))

    with pytest.raises(ControlPlaneRequestError) as error:
        await gateway.resolve_request(TEAM, _request(messages), budget_service=None)

    assert error.value.reason == "bound_prompt_system_message"
    assert definition.content not in str(error.value)


@pytest.mark.asyncio
async def test_unbound_team_preserves_client_system_messages_and_request_identity() -> None:
    request = _request(
        [
            {"role": "system", "content": "client system one"},
            {"role": "user", "content": "Hello"},
            {"role": "system", "content": "client system two"},
        ]
    )

    effective, context = await _gateway().resolve_request(
        TEAM,
        request,
        budget_service=None,
    )

    assert effective is request
    assert [message.content for message in effective.messages] == [
        "client system one",
        "Hello",
        "client system two",
    ]
    assert context.prompt_identity is None


@pytest.mark.asyncio
async def test_prompt_insertion_enforces_effective_text_and_message_bounds() -> None:
    oversized = _definition(content="x" * 65_536)
    gateway = _gateway(PromptBinding(oversized.identity), (oversized,))
    with pytest.raises(ControlPlaneRequestError) as size_error:
        await gateway.resolve_request(TEAM, _request(), budget_service=None)
    assert size_error.value.reason == "effective_request_invalid"

    definition = _definition()
    gateway = _gateway(PromptBinding(definition.identity), (definition,))
    too_many = _request([{"role": "user", "content": "x"}] * 256)
    with pytest.raises(ControlPlaneRequestError):
        await gateway.resolve_request(TEAM, too_many, budget_service=None)


@pytest.mark.asyncio
async def test_control_plane_plan_estimates_the_effective_request_without_provider_io() -> None:
    definition = _definition(content="A long registry prompt " * 30)
    gateway = _gateway(PromptBinding(definition.identity), (definition,))
    original = _request()
    effective, context = await gateway.resolve_request(TEAM, original, budget_service=None)
    providers = ProviderRegistry()
    providers.register(ProbeAdapter())

    planned_request, plan = gateway.plan(
        effective,
        context,
        providers,
        accounting_required=False,
    )

    assert planned_request is effective
    assert plan.token_estimate.input_tokens > estimate_tokens(original).input_tokens
    assert plan.candidates[0].target == TARGET


@pytest.mark.asyncio
async def test_pinned_prompt_identity_overrides_legacy_cache_identity_resolver() -> None:
    first = _definition("v1")
    gateway = _gateway(PromptBinding(first.identity), (first,))
    _, first_context = await gateway.resolve_request(TEAM, _request(), budget_service=None)
    second = _definition("v2")
    second_gateway = _gateway(PromptBinding(second.identity), (second,))
    _, second_context = await second_gateway.resolve_request(TEAM, _request(), budget_service=None)

    class Resolver:
        def __init__(self):
            self.calls = 0

        async def resolve(self, team_id, request):
            self.calls += 1
            return PromptIdentity("legacy", "v1")

    prompt_resolver = Resolver()
    integration = SimpleNamespace(
        cache_enabled=True,
        cache_reuse_resolver=SimpleNamespace(resolve=lambda team_id, request: _reuse()),
        prompt_identity_resolver=prompt_resolver,
    )
    service = ChatService(ProviderRegistry(), SimpleNamespace())
    service._guardrail_integration = integration

    _, first_identity = await service._cache_context(_request(), TEAM, first_context)
    _, second_identity = await service._cache_context(_request(), TEAM, second_context)

    assert first_identity == first.identity
    assert second_identity == second.identity
    assert first_identity != second_identity
    assert prompt_resolver.calls == 0


async def _reuse():
    return object()


async def _allow(_target, _sequence):
    return True


async def _no_wait(_delay):
    return None


def _accounting_execution(
    targets: tuple[tuple[str, str, int, int], ...],
    *,
    max_attempts: int,
):
    registry = ProviderRegistry()
    adapters = {}
    candidates = {}
    for provider, model, fail_completions, fail_streams in targets:
        adapter = AccountingAdapter(
            provider,
            model,
            fail_completions=fail_completions,
            fail_streams=fail_streams,
        )
        registry.register(adapter)
        adapters[provider] = adapter
        target = ResolvedTarget(provider, model)
        profile = ModelProfile(
            target,
            input_inr_per_million_tokens=Decimal("1"),
            output_inr_per_million_tokens=Decimal("1"),
            metadata_provenance="synthetic-accounting-test",
        )
        candidates[provider] = RoutingCandidate(profile, CAPABILITIES)

    ranked_candidates = tuple(
        RankedCandidate(candidates[provider], Decimal(index))
        for index, (provider, _, _, _) in enumerate(targets)
    )
    discovery = RoutingPlan(
        RoutingPolicy("cheapest"),
        tuple(
            sorted(
                candidates.values(),
                key=lambda item: (item.target.provider, item.target.model),
            )
        ),
    )
    plan = RankedPlan(discovery, TokenEstimate(1, 1), ranked_candidates)
    accounting = IdentityRecordingAccounting()
    execution_policy = ExecutionPolicy(
        retry=RetryPolicy(
            max_attempts=max_attempts,
            base_delay_seconds=0.01,
            max_backoff_seconds=0.01,
        ),
        max_total_attempts=4,
    )
    executor = ResilienceExecutor(
        registry,
        InMemoryCircuitBreaker(registry),
        execution_policy,
        sleeper=_no_wait,
        jitter=lambda: 1.0,
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=lambda _target: True,
    )
    return executor, accounting, adapters, plan


def _assert_captured_identity(accounting, count):
    assert accounting.identities == [(10**30 + 7, "a" * 32)] * count


@pytest.mark.asyncio
async def test_expected_budget_identity_reaches_retries_and_fallback_attempts():
    identity = BudgetLedgerIdentity("team_a", 10**30 + 7, "a" * 32)
    request = _request()

    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 1, 0),),
        max_attempts=2,
    )
    completed = await executor.complete(
        request,
        plan,
        authorize=_allow,
        committed=lambda: False,
        replay_permitted=True,
        team=TEAM,
        budget_identity=identity,
        budget_required=True,
    )
    assert [item.outcome for item in completed.attempts] == ["provider_timeout", "success"]
    assert len(adapters["gemini"].complete_requests) == 2
    _assert_captured_identity(accounting, 2)

    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 1, 0), ("groq", "model-b", 0, 0)),
        max_attempts=1,
    )
    completed = await executor.complete(
        request,
        plan,
        authorize=_allow,
        committed=lambda: False,
        replay_permitted=True,
        team=TEAM,
        budget_identity=identity,
        budget_required=True,
    )
    assert [item.provider for item in completed.attempts] == ["gemini", "groq"]
    assert len(adapters["gemini"].complete_requests) == len(adapters["groq"].complete_requests) == 1
    _assert_captured_identity(accounting, 2)


@pytest.mark.asyncio
async def test_expected_budget_identity_reaches_streaming_retry_and_fallback_attempts():
    identity = BudgetLedgerIdentity("team_a", 10**30 + 7, "a" * 32)
    request = _request()
    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 0, 1),),
        max_attempts=2,
    )
    stream = executor.stream(
        request.model_copy(update={"stream": True}),
        plan,
        authorize=_allow,
        committed=lambda: False,
        replay_permitted=True,
        team=TEAM,
        budget_identity=identity,
        budget_required=True,
    )
    chunks = [item async for item in stream]
    assert chunks
    assert len(adapters["gemini"].stream_requests) == 2
    _assert_captured_identity(accounting, 2)

    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 0, 1), ("groq", "model-b", 0, 0)),
        max_attempts=1,
    )
    stream = executor.stream(
        request.model_copy(update={"stream": True}),
        plan,
        authorize=_allow,
        committed=lambda: False,
        replay_permitted=True,
        team=TEAM,
        budget_identity=identity,
        budget_required=True,
    )
    chunks = [item async for item in stream]
    assert chunks
    assert len(adapters["gemini"].stream_requests) == len(adapters["groq"].stream_requests) == 1
    _assert_captured_identity(accounting, 2)


@pytest.mark.asyncio
async def test_required_budget_context_missing_fails_before_provider_invocation():
    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 0, 0),),
        max_attempts=1,
    )

    with pytest.raises(ExecutionAccountingError):
        await executor.complete(
            _request(),
            plan,
            authorize=_allow,
            committed=lambda: False,
            replay_permitted=True,
            team=TEAM,
            budget_required=True,
        )

    assert adapters["gemini"].complete_requests == []
    assert accounting.identities == []


@pytest.mark.asyncio
async def test_budget_identity_rejects_duck_typed_and_cross_team_values_before_provider():
    executor, accounting, adapters, plan = _accounting_execution(
        (("gemini", "model-a", 0, 0),),
        max_attempts=1,
    )
    identities = (
        SimpleNamespace(team_id="team_a", limit_units=10**30 + 7, generation="a" * 32),
        BudgetLedgerIdentity("team_b", 10**30 + 7, "a" * 32),
    )

    for identity in identities:
        with pytest.raises(ExecutionAccountingError):
            await executor.complete(
                _request(),
                plan,
                authorize=_allow,
                committed=lambda: False,
                replay_permitted=True,
                team=TEAM,
                budget_identity=identity,
                budget_required=True,
            )

    assert adapters["gemini"].complete_requests == []
    assert accounting.identities == []
