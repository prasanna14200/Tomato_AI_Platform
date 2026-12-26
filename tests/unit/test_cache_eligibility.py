import asyncio
import json
from decimal import Decimal

import pytest

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import (
    CacheEligibilityError,
    CachePermissionPolicy,
    CacheRequestEligibility,
    CacheReuseAssessment,
    StaticCachePermissionResolver,
    evaluate_cache_request,
    evaluate_cache_response,
    reprotect_cache_candidate,
    store_cache_population,
)
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.cache_storage import (
    CacheEntry,
    CacheWriteOutcome,
    RedisCompletionCache,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.guardrails.pii import (
    PIIProtectionMode,
    PIIProtectionPolicy,
    PIIProtectionResult,
)
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing import (
    ModelProfile,
    RankedCandidate,
    RankedPlan,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
    TokenEstimate,
)
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.executor import (
    AttemptRecord,
    ExecutionPolicy,
    ExecutionResult,
    ResilienceExecutor,
)

TEAM = AuthenticatedTeam("team_a", "Synthetic team", "key_a")
TARGET = ResolvedTarget("gemini", "gemini-2.0-flash")
REQUEST = ChatCompletionRequest.model_validate(
    {"model": "auto", "messages": [{"role": "user", "content": "synthetic input"}]}
)
GUARDRAIL = GuardrailPolicySnapshot.create(
    team_id=TEAM.team_id,
    source_version=1,
    blocked_topics=("blocked synthetic phrase",),
)
PII_POLICY = PIIProtectionPolicy.create(
    team_id=TEAM.team_id,
    mode=PIIProtectionMode.MASK,
)
PII_RESULT = PIIProtectionResult("clean", "clean", (), REQUEST, PII_POLICY)
DECISION = GuardrailInputDecision(True, "allowed", GUARDRAIL.policy_version.value)
ROUTING_POLICY = RoutingPolicy("cheapest", frozenset({"gemini"}))
PROMPT = PromptIdentity("synthetic-prompt", "v1")
REUSE = CacheReuseAssessment(TEAM.team_id, "reusable", "server-context", "v1")


def permission_resolver(policy=None):
    if policy is None:
        policy = CachePermissionPolicy(TEAM.team_id, True, "v1")
    return StaticCachePermissionResolver({TEAM.team_id: policy})


def response(text="synthetic completion"):
    return ChatCompletionResponse.model_validate(
        {
            "id": "synthetic-response",
            "object": "chat.completion",
            "created": 1,
            "model": TARGET.model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": text},
                    "finish_reason": "stop",
                }
            ],
        }
    )


class SyntheticAdapter(ProviderAdapter):
    def __init__(self, answer):
        self.answer = answer

    @property
    def name(self):
        return "gemini"

    @property
    def model_capabilities(self):
        return {TARGET.model: ModelCapabilities(*(True for _ in range(8)))}

    async def complete(self, request, *, model):
        return self.answer

    async def stream(self, request, *, model):
        raise AssertionError("streaming is not used")


async def executed_result(request_value=REQUEST, answer_text="synthetic completion"):
    adapter = SyntheticAdapter(response(answer_text))
    registry = ProviderRegistry()
    registry.register(adapter)
    candidate = RoutingCandidate(ModelProfile(TARGET), ModelCapabilities(*(True for _ in range(8))))
    routing_plan = RoutingPlan(RoutingPolicy("cheapest"), (candidate,))
    ranked = RankedPlan(
        routing_plan,
        TokenEstimate(1, 1),
        (RankedCandidate(candidate, Decimal(0)),),
    )
    executor = ResilienceExecutor(
        registry,
        InMemoryCircuitBreaker(registry),
        ExecutionPolicy(),
    )

    async def authorize(target, sequence):
        return target == TARGET and sequence == 1

    return await executor.complete(
        request_value,
        ranked,
        authorize=authorize,
        committed=lambda: False,
        replay_permitted=True,
        team=TEAM,
    )


async def request_eligibility(
    *,
    policy=PII_POLICY,
    permission=None,
    reuse=REUSE,
    input_result=None,
):
    selected_input = input_result or PIIProtectionResult("clean", "clean", (), REQUEST, policy)
    return await evaluate_cache_request(
        team=TEAM,
        target=TARGET,
        routing_policy=ROUTING_POLICY,
        prompt_identity=PROMPT,
        input_guardrail_policy=GUARDRAIL,
        input_guardrail_decision=DECISION,
        input_pii_result=selected_input,
        output_pii_policy=policy,
        reuse=reuse,
        resolver=permission or permission_resolver(),
    )


@pytest.mark.asyncio
async def test_cache_request_requires_explicit_same_team_permission_and_reusable_scope():
    original = REQUEST.model_dump(mode="json", by_alias=True)
    eligible = await request_eligibility(input_result=PII_RESULT)
    assert eligible.identity.team_id == TEAM.team_id
    assert eligible.request == REQUEST
    assert "synthetic input" not in repr(eligible)
    assert REQUEST.model_dump(mode="json", by_alias=True) == original


@pytest.mark.asyncio
async def test_cache_request_fails_closed_for_missing_or_disabled_permission():
    missing = StaticCachePermissionResolver({})
    with pytest.raises(CacheEligibilityError) as error:
        await request_eligibility(permission=missing, input_result=PII_RESULT)
    assert error.value.reason == "missing_permission"

    with pytest.raises(CacheEligibilityError) as disabled:
        await request_eligibility(
            permission=permission_resolver(CachePermissionPolicy(TEAM.team_id, False, "v1")),
            input_result=PII_RESULT,
        )
    assert disabled.value.reason == "permission_disabled"


@pytest.mark.asyncio
async def test_unavailable_and_cross_team_permissions_fail_closed():
    class Unavailable:
        async def resolve(self, team_id):
            raise RuntimeError("sensitive resolver detail")

    with pytest.raises(CacheEligibilityError) as unavailable:
        await request_eligibility(permission=Unavailable(), input_result=PII_RESULT)
    assert unavailable.value.reason == "permission_unavailable"
    assert "sensitive resolver detail" not in str(unavailable.value)

    with pytest.raises(CacheEligibilityError) as cross_team:
        await request_eligibility(
            permission=StaticCachePermissionResolver(
                {
                    TEAM.team_id: CachePermissionPolicy(
                        "team_b",
                        True,
                        "v1",
                    )
                }
            ),
            input_result=PII_RESULT,
        )
    assert cross_team.value.reason == "cross_team_context"


@pytest.mark.asyncio
async def test_cache_request_rejects_streaming_before_permission_resolution():
    class ResolverMustNotRun:
        called = False

        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            self.called = True
            raise AssertionError("streaming must bypass cache eligibility first")

    streamed_request = ChatCompletionRequest.model_validate(
        {
            "model": REQUEST.model,
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )
    resolver = ResolverMustNotRun()
    with pytest.raises(CacheEligibilityError) as error:
        await request_eligibility(
            permission=resolver,
            input_result=PIIProtectionResult(
                "clean",
                "clean",
                (),
                streamed_request,
                PII_POLICY,
            ),
        )

    assert error.value.reason == "streaming_bypass"
    assert not resolver.called


@pytest.mark.asyncio
async def test_cache_request_rejects_personalized_or_evaluation_context():
    for classification in ("personalized", "evaluation"):
        with pytest.raises(CacheEligibilityError) as error:
            await request_eligibility(
                reuse=CacheReuseAssessment(TEAM.team_id, classification, "server-context", "v1"),
                input_result=PII_RESULT,
            )
        assert error.value.reason == "not_reusable"


def test_permission_policy_rejects_non_boolean_enabled_value():
    with pytest.raises(CacheEligibilityError):
        CachePermissionPolicy(TEAM.team_id, 1, "v1")


def test_request_eligibility_cannot_be_directly_constructed():
    with pytest.raises(CacheEligibilityError):
        CacheRequestEligibility()


def test_execution_result_structure_alone_is_not_success_provenance():
    result = ExecutionResult(
        response(),
        (AttemptRecord("gemini", TARGET.model, 1, "success", False, False),),
    )
    assert not result._is_bound_success_for(TEAM, REQUEST, TARGET)


@pytest.mark.asyncio
async def test_population_requires_executor_issued_success_bound_to_request_and_target():
    eligibility = await request_eligibility()
    executed = await executed_result()
    population = await evaluate_cache_response(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        execution=executed,
        resolver=permission_resolver(),
    )
    assert population.entry.identity == eligibility.identity

    fabricated = ExecutionResult(
        executed.response,
        (AttemptRecord("gemini", TARGET.model, 1, "success", False, False),),
    )
    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            execution=fabricated,
            resolver=permission_resolver(),
        )
    assert error.value.reason == "execution_unverified"


@pytest.mark.asyncio
async def test_successful_execution_cannot_be_rebound_to_another_team():
    other_team = AuthenticatedTeam("team_b", "Other synthetic team", "key_b")
    other_policy = PIIProtectionPolicy.create(
        team_id=other_team.team_id,
        mode=PIIProtectionMode.MASK,
    )
    other_guardrail = GuardrailPolicySnapshot.create(
        team_id=other_team.team_id,
        source_version=1,
        blocked_topics=("blocked synthetic phrase",),
    )
    other_reuse = CacheReuseAssessment(
        other_team.team_id,
        "reusable",
        "server-context",
        "v1",
    )
    other_permission = StaticCachePermissionResolver(
        {other_team.team_id: CachePermissionPolicy(other_team.team_id, True, "v1")}
    )
    other_eligibility = await evaluate_cache_request(
        team=other_team,
        target=TARGET,
        routing_policy=ROUTING_POLICY,
        prompt_identity=PROMPT,
        input_guardrail_policy=other_guardrail,
        input_guardrail_decision=GuardrailInputDecision(
            True,
            "allowed",
            other_guardrail.policy_version.value,
        ),
        input_pii_result=PIIProtectionResult("clean", "clean", (), REQUEST, other_policy),
        output_pii_policy=other_policy,
        reuse=other_reuse,
        resolver=other_permission,
    )
    execution_from_team_a = await executed_result()

    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=other_team,
            eligibility=other_eligibility,
            reuse=other_reuse,
            execution=execution_from_team_a,
            resolver=other_permission,
        )

    assert error.value.reason == "execution_unverified"


@pytest.mark.asyncio
async def test_execution_binding_rejects_changed_request_response_and_target():
    executed = await executed_result()
    changed_request = REQUEST.model_copy(deep=True)
    changed_request.messages[0].content = "different synthetic input"
    assert not executed._is_bound_success_for(TEAM, changed_request, TARGET)
    assert not executed._is_bound_success_for(
        TEAM,
        REQUEST,
        ResolvedTarget("groq", "other-model"),
    )

    response_snapshot = executed._bound_response_snapshot_for(TEAM, REQUEST, TARGET)
    assert response_snapshot is not None
    response_snapshot.choices[0].message.content = "mutated detached snapshot"
    assert executed.response.choices[0].message.content == "synthetic completion"

    executed.response.choices[0].message.content = "mutated response"
    assert not executed._is_bound_success_for(TEAM, REQUEST, TARGET)


@pytest.mark.asyncio
async def test_population_revalidates_current_permission_version():
    eligibility = await request_eligibility()
    executed = await executed_result()
    changed = permission_resolver(CachePermissionPolicy(TEAM.team_id, True, "v2"))
    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            execution=executed,
            resolver=changed,
        )
    assert error.value.reason == "permission_changed"


@pytest.mark.asyncio
async def test_population_rejects_permission_revoked_during_output_protection(monkeypatch):
    from services.gateway.guardrails.output import protect_response as original_protect_response

    eligibility = await request_eligibility()
    executed = await executed_result()

    class RevokingResolver:
        def __init__(self):
            self.calls = 0

        async def resolve(self, team_id):
            assert team_id == TEAM.team_id
            self.calls += 1
            enabled = self.calls == 1
            return CachePermissionPolicy(team_id, enabled, "v1")

    async def yield_then_protect(**kwargs):
        await asyncio.sleep(0)
        return await original_protect_response(**kwargs)

    monkeypatch.setattr(
        "services.gateway.guardrails.cache_eligibility.protect_response",
        yield_then_protect,
    )
    resolver = RevokingResolver()
    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            execution=executed,
            resolver=resolver,
        )

    assert error.value.reason == "permission_disabled"
    assert resolver.calls == 2


@pytest.mark.asyncio
async def test_evaluation_reclassification_blocks_population_storage_and_candidate_use(monkeypatch):
    eligibility = await request_eligibility()
    execution = await executed_result()
    population = await evaluate_cache_response(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        execution=execution,
        resolver=permission_resolver(),
    )
    evaluation = CacheReuseAssessment(
        TEAM.team_id,
        "evaluation",
        "server-context",
        "v1",
    )

    with pytest.raises(CacheEligibilityError) as population_error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=evaluation,
            execution=execution,
            resolver=permission_resolver(),
        )
    assert population_error.value.reason == "not_reusable"

    write_calls = []

    async def forbidden_put(self, **kwargs):
        assert type(self) is RedisCompletionCache
        write_calls.append(kwargs)
        raise AssertionError("evaluation workload must bypass population")

    monkeypatch.setattr(RedisCompletionCache, "put", forbidden_put)
    cache = object.__new__(RedisCompletionCache)
    with pytest.raises(CacheEligibilityError) as storage_error:
        await store_cache_population(
            cache=cache,
            team=TEAM,
            population=population,
            reuse=evaluation,
            resolver=permission_resolver(),
        )
    assert storage_error.value.reason == "not_reusable"
    assert write_calls == []

    with pytest.raises(CacheEligibilityError) as candidate_error:
        await reprotect_cache_candidate(
            team=TEAM,
            eligibility=eligibility,
            reuse=evaluation,
            candidate=population.entry,
            resolver=permission_resolver(),
        )
    assert candidate_error.value.reason == "not_reusable"


@pytest.mark.asyncio
async def test_population_rejects_response_mutated_during_output_protection(monkeypatch):
    from services.gateway.guardrails.output import protect_response as original_protect_response

    eligibility = await request_eligibility()
    executed = await executed_result()

    async def mutate_then_protect(**kwargs):
        executed.response.choices[0].message.content = "changed during protection"
        return await original_protect_response(**kwargs)

    monkeypatch.setattr(
        "services.gateway.guardrails.cache_eligibility.protect_response",
        mutate_then_protect,
    )
    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            execution=executed,
            resolver=permission_resolver(),
        )

    assert error.value.reason == "execution_unverified"


@pytest.mark.asyncio
async def test_population_rejects_output_with_pii_and_store_helper_validates_inputs():
    eligibility = await request_eligibility()
    pii_execution = await executed_result(answer_text="contact synthetic@example.test")
    with pytest.raises(CacheEligibilityError) as error:
        await evaluate_cache_response(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            execution=pii_execution,
            resolver=permission_resolver(),
        )
    assert error.value.reason == "response_not_cacheable"
    assert "synthetic@example.test" not in str(error.value)

    with pytest.raises(CacheEligibilityError) as invalid_storage:
        await store_cache_population(
            cache=object(),
            team=TEAM,
            population=object(),
            reuse=REUSE,
            resolver=permission_resolver(),
        )
    assert invalid_storage.value.reason == "invalid_context"


@pytest.mark.asyncio
async def test_storage_helper_rechecks_permission_before_write(monkeypatch):
    eligibility = await request_eligibility()
    executed = await executed_result()
    population = await evaluate_cache_response(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        execution=executed,
        resolver=permission_resolver(),
    )
    captured = []

    async def put(self, *, team, identity, target, entry):
        captured.append((team, identity, target, entry))
        return CacheWriteOutcome("stored", "stored")

    monkeypatch.setattr(RedisCompletionCache, "put", put)
    cache = object.__new__(RedisCompletionCache)
    result = await store_cache_population(
        cache=cache,
        team=TEAM,
        population=population,
        reuse=REUSE,
        resolver=permission_resolver(),
    )
    assert result == CacheWriteOutcome("stored", "stored")
    assert len(captured) == 1
    assert captured[0][1] == eligibility.identity

    with pytest.raises(CacheEligibilityError) as error:
        await store_cache_population(
            cache=cache,
            team=TEAM,
            population=population,
            reuse=REUSE,
            resolver=permission_resolver(CachePermissionPolicy(TEAM.team_id, True, "v2")),
        )
    assert error.value.reason == "permission_changed"
    assert len(captured) == 1


@pytest.mark.asyncio
async def test_cached_candidate_is_reprotected_before_delivery():
    eligibility = await request_eligibility()
    executed = await executed_result()
    population = await evaluate_cache_response(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        execution=executed,
        resolver=permission_resolver(),
    )
    payload = json.loads(population.entry.to_bytes())
    payload["response"]["choices"][0]["message"]["content"] = "contact synthetic@example.test"
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    candidate = CacheEntry.from_bytes(encoded)

    protected = await reprotect_cache_candidate(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        candidate=candidate,
        resolver=permission_resolver(),
    )
    assert protected.status == "masked"
    assert protected.protected_response.choices[0].message.content == ("contact [EMAIL_REDACTED]")


@pytest.mark.asyncio
async def test_candidate_cannot_be_delivered_after_permission_revocation():
    eligibility = await request_eligibility()
    executed = await executed_result()
    population = await evaluate_cache_response(
        team=TEAM,
        eligibility=eligibility,
        reuse=REUSE,
        execution=executed,
        resolver=permission_resolver(),
    )
    with pytest.raises(CacheEligibilityError) as error:
        await reprotect_cache_candidate(
            team=TEAM,
            eligibility=eligibility,
            reuse=REUSE,
            candidate=population.entry,
            resolver=permission_resolver(CachePermissionPolicy(TEAM.team_id, False, "v2")),
        )
    assert error.value.reason == "permission_disabled"
