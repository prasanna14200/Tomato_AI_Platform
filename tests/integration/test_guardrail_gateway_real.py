import json
import os
import uuid
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import BudgetAttemptAccounting, BudgetReservationService
from services.gateway.accounting.rate_limit import RateLimitService, RatePolicy
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.guardrails.cache_eligibility import (
    CachePermissionPolicy,
    CacheReuseAssessment,
    StaticCachePermissionResolver,
)
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.cache_storage import CacheReadOutcome, RedisCompletionCache
from services.gateway.guardrails.integration import (
    GuardrailGatewayIntegration,
    StaticCacheReuseResolver,
    StaticPromptIdentityResolver,
)
from services.gateway.guardrails.pii import (
    PIIProtectionMode,
    PIIProtectionPolicy,
    StaticPIIProtectionPolicyResolver,
)
from services.gateway.guardrails.policy import (
    GuardrailPolicySnapshot,
    StaticGuardrailPolicyResolver,
)
from services.gateway.guardrails.streaming_compatibility import (
    StaticStreamingProtectionRequirementResolver,
    StreamingProtectionRequirement,
)
from services.gateway.main import create_app
from services.gateway.observability.correlation import current_correlation
from services.gateway.observability.decision_metrics import DecisionMetrics
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderServerError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.backoff import RetryPolicy
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.executor import ExecutionPolicy, ResilienceExecutor
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from services.gateway.routing.repository import InMemoryRoutingPolicyRepository
from services.gateway.routing.router import CandidateDiscovery
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys

TEAM = AuthenticatedTeam("team_a", "Synthetic team", "key_a")
TARGET = ResolvedTarget("gemini", "gemini-model")


class SyntheticAdapter(ProviderAdapter):
    def __init__(
        self,
        *,
        name="gemini",
        model="gemini-model",
        response_text="synthetic result",
        failure=None,
        streaming=False,
    ):
        self.calls = 0
        self._name = name
        self._model = model
        self.response_text = response_text
        self.failure = failure
        self.streaming = streaming

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {
            self._model: ModelCapabilities(
                text_chat=True,
                streaming=self.streaming,
                function_tools=False,
                streamed_tool_calls=False,
                json_object_output=True,
                json_schema_output=True,
                token_usage_reporting=True,
                streaming_usage_reporting=self.streaming,
            )
        }

    async def complete(self, request, *, model):
        self.calls += 1
        if self.failure is not None:
            raise self.failure
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": self.response_text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )

    async def stream(self, request, *, model):
        self.calls += 1
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic",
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
                "usage": None,
            }
        )
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )


def _real_integration(
    foundation,
    *,
    team_id=TEAM.team_id,
    pii_mode=PIIProtectionMode.MASK,
    reuse="reusable",
    streaming_output="not_required",
):
    guardrail = GuardrailPolicySnapshot.create(
        team_id=team_id,
        source_version=1,
        blocked_topics=(),
    )
    pii = PIIProtectionPolicy.create(
        team_id=team_id,
        mode=pii_mode,
    )
    cache = RedisCompletionCache(foundation)
    return GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver({team_id: guardrail}),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                team_id: StreamingProtectionRequirement(
                    team_id=team_id,
                    output_protection=streaming_output,
                    authority="synthetic-test",
                    version=1,
                    pii_policy=None,
                )
            }
        ),
        cache_permission_resolver=StaticCachePermissionResolver(
            {
                team_id: CachePermissionPolicy(
                    team_id,
                    True,
                    "v1",
                )
            }
        ),
        cache_reuse_resolver=StaticCacheReuseResolver(
            {
                team_id: CacheReuseAssessment(
                    team_id,
                    reuse,
                    "synthetic-test",
                    "v1",
                )
            }
        ),
        prompt_identity_resolver=StaticPromptIdentityResolver(
            {
                team_id: PromptIdentity(
                    "synthetic-prompt",
                    "v1",
                )
            }
        ),
        cache=cache,
        cache_enabled=True,
    )


@pytest.mark.asyncio
async def test_actual_redis_guardrail_cache_miss_then_hit():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis guardrail integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis guardrail integration")

    namespace = f"tomato:test:v1:guardrail_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    await foundation.check_connectivity()

    adapter = SyntheticAdapter()
    registry = ProviderRegistry()
    registry.register(adapter)
    policies = InMemoryRoutingPolicyRepository()
    policy = RoutingPolicy("cheapest", frozenset({"gemini"}))
    await policies.set(TEAM.team_id, policy)
    profiles = {
        TARGET: ModelProfile(
            TARGET,
            input_inr_per_million_tokens=None,
            output_inr_per_million_tokens=None,
            latency_estimate_ms=None,
            quality_score=None,
            metadata_provenance=None,
        )
    }
    discovery = CandidateDiscovery(registry, policies, profiles)
    breaker = InMemoryCircuitBreaker(registry)
    executor = ResilienceExecutor(registry, breaker, ExecutionPolicy())
    repository = InMemoryAuthRepository()
    await repository.create_team(Team(TEAM.team_id, "Synthetic team"))
    resolver = ModelResolver(registry, {TEAM.team_id: TARGET})
    integration = _real_integration(foundation)
    decision_metrics = DecisionMetrics()
    service = ChatService(
        registry,
        resolver,
        policies=policies,
        discovery=discovery,
        executor=executor,
        auth_repository=repository,
        strict_routing=True,
        guardrail_integration=integration,
        decision_metrics=decision_metrics,
    )
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "synthetic clean request"}],
        }
    )

    try:
        first = await service.complete(request, team=TEAM)
        assert first.choices[0].message.content == "synthetic result"
        assert adapter.calls == 1

        second = await service.complete(request, team=TEAM)
        assert second.choices[0].message.content == "synthetic result"
        assert adapter.calls == 1
        snapshot = decision_metrics.snapshot()
        cache = {(kind, outcome): count for kind, outcome, count in snapshot.cache_outcomes}
        assert (cache[("lookup", "miss")], cache[("lookup", "hit")]) == (1, 1)
        assert cache[("write", "stored")] == 1
        assert snapshot.cache_lookup_hit_rate == 0.5
        guardrail = {(kind, outcome): count for kind, outcome, count in snapshot.guardrail_outcomes}
        assert guardrail[("input_topic", "allowed")] == 2
        assert guardrail[("input_pii", "allowed")] == 2
        assert guardrail[("output_pii", "allowed")] == 2
    finally:
        await foundation.aclose()


def _test_foundation(namespace):
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis integration")
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    return RedisFoundation.create(options)


async def _test_service(
    foundation,
    *,
    adapters,
    team=TEAM,
    integration=None,
    execution_policy=None,
    decision_metrics=None,
):
    registry = ProviderRegistry()
    for adapter in adapters:
        registry.register(adapter)

    policies = InMemoryRoutingPolicyRepository()
    routing = RoutingPolicy("cheapest", frozenset(adapter.name for adapter in adapters))
    await policies.set(team.team_id, routing)

    profiles = {}
    for adapter in adapters:
        for model in adapter.supported_models:
            target = ResolvedTarget(adapter.name, model)
            profiles[target] = ModelProfile(
                target,
                Decimal("1"),
                Decimal("1"),
                Decimal("10"),
                Decimal("80"),
                "synthetic-test",
            )

    discovery = CandidateDiscovery(registry, policies, profiles)
    breaker = InMemoryCircuitBreaker(registry)
    budget = BudgetReservationService(foundation)
    await budget.initialize_new(team.team_id, 10**30, provisioning_authorized=True)
    accounting = BudgetAttemptAccounting(budget)

    def eligibility(target):
        return True

    executor = ResilienceExecutor(
        registry,
        breaker,
        execution_policy or ExecutionPolicy(),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=eligibility,
    )
    repository = InMemoryAuthRepository()
    await repository.create_team(Team(team.team_id, team.team_name))
    resolver = ModelResolver(
        registry,
        {team.team_id: ResolvedTarget(adapters[0].name, next(iter(adapters[0].supported_models)))},
    )
    service = ChatService(
        registry,
        resolver,
        policies=policies,
        discovery=discovery,
        executor=executor,
        auth_repository=repository,
        strict_routing=True,
        guardrail_integration=integration,
        decision_metrics=decision_metrics,
    )
    return service, repository, budget, accounting, registry, policies, profiles, eligibility


@pytest.mark.asyncio
async def test_actual_redis_miss_hit_rpm_and_settlement():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_a_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()

    adapter = SyntheticAdapter()
    integration = _real_integration(foundation)
    (
        service,
        repository,
        budget,
        accounting,
        registry,
        policies,
        profiles,
        eligibility,
    ) = await _test_service(
        foundation,
        adapters=[adapter],
        integration=integration,
    )
    rpm = RateLimitService(foundation)

    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-test-pepper-32-bytes-long"),
        enable_redis_foundation=True,
        redis_url=SecretStr(os.getenv("REDIS_TEST_URL")),
        redis_accounting_namespace=namespace,
    )
    app = create_app(
        settings=settings,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: httpx.Response(500))
        ),
        redis_client=foundation._client,
        auth_repository=repository,
        provider_registry=registry,
        chat_service=service,
        guardrail_integration=integration,
        routing_policies={TEAM.team_id: RoutingPolicy("cheapest", frozenset({"gemini"}))},
        model_profiles=profiles,
        rate_limit_service=rpm,
        rpm_policy_resolver=lambda team: RatePolicy(2),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=eligibility,
    )

    response_contexts = []

    async def observed_app(scope, receive, send):
        async def observed_send(message):
            if message["type"] == "http.response.start":
                response_contexts.append(current_correlation())
            await send(message)

        await app(scope, receive, observed_send)

    try:
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(TEAM.team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=observed_app),
                base_url="http://test",
            ) as client:
                payload = {
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "synthetic clean request"}],
                }
                first = await client.post(
                    "/v1/chat/completions",
                    json=payload,
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
                first_state, first_records = await budget._read(TEAM.team_id)
                assert first.status_code == 200
                assert adapter.calls == 1
                assert first_state.held_units == 0
                assert first_state.settled_units > 0
                assert (
                    sum(
                        1
                        for name in first_records
                        if name.startswith("a:") and '"status":"SETTLED"' in first_records[name]
                    )
                    == 1
                )

                second = await client.post(
                    "/v1/chat/completions",
                    json=payload,
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
                second_state, second_records = await budget._read(TEAM.team_id)
                assert second.status_code == 200
                assert adapter.calls == 1
                assert second_state.settled_units == first_state.settled_units
                assert len([name for name in second_records if name.startswith("a:")]) == 1

            assert len(response_contexts) == 2
            assert all(context.team_id == TEAM.team_id for context in response_contexts)
            assert response_contexts[0] is not response_contexts[1]
            assert current_correlation() is None

            rpm_key = RedisKeys(namespace).rate_history(key_id)
            assert await foundation._client.zcard(rpm_key.value) == 2
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_output_rejection_retains_settlement():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_b_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()
    adapter = SyntheticAdapter(response_text="synthetic@example.test")
    integration = _real_integration(foundation, pii_mode=PIIProtectionMode.REJECT)
    (
        service,
        repository,
        budget,
        accounting,
        registry,
        policies,
        profiles,
        eligibility,
    ) = await _test_service(
        foundation,
        adapters=[adapter],
        integration=integration,
    )
    rpm = RateLimitService(foundation)
    settings = Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-test-pepper-32-bytes-long"),
        enable_redis_foundation=True,
        redis_url=SecretStr(os.getenv("REDIS_TEST_URL")),
        redis_accounting_namespace=namespace,
    )
    app = create_app(
        settings=settings,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: httpx.Response(500))
        ),
        redis_client=foundation._client,
        auth_repository=repository,
        provider_registry=registry,
        chat_service=service,
        guardrail_integration=integration,
        routing_policies={TEAM.team_id: RoutingPolicy("cheapest", frozenset({"gemini"}))},
        model_profiles=profiles,
        rate_limit_service=rpm,
        rpm_policy_resolver=lambda team: RatePolicy(2),
        accounting=accounting,
        accounting_enforcement_active=True,
        accounting_eligibility=eligibility,
    )
    try:
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(TEAM.team_id)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                result = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemini-model",
                        "messages": [{"role": "user", "content": "hello"}],
                    },
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
                assert result.status_code == 502
                assert result.json()["error"]["code"] == "output_rejected"
                assert "synthetic@example.test" not in result.text
                assert adapter.calls == 1
                state, records = await budget._read(TEAM.team_id)
                assert state.held_units == 0
                assert state.settled_units > 0
                assert len([name for name in records if name.startswith("a:")]) == 1
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_fallback_populates_groq_identity_only():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_c_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()

    gemini = SyntheticAdapter(
        name="gemini",
        model="gemini-model",
        failure=ProviderServerError("gemini"),
    )
    groq = SyntheticAdapter(name="groq", model="groq-model")
    team = AuthenticatedTeam("team_fallback", "Fallback team", "key_fallback")
    integration = _real_integration(foundation, team_id=team.team_id)
    service, _, budget, _, _, _, _, _ = await _test_service(
        foundation,
        adapters=[gemini, groq],
        team=team,
        integration=integration,
        execution_policy=ExecutionPolicy(
            retry=RetryPolicy(max_attempts=1, base_delay_seconds=0.001, max_backoff_seconds=0.001)
        ),
    )
    request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic fallback request"}],
        }
    )
    try:
        result = await service.complete(request, team=team)
        assert result.choices[0].message.content == "synthetic result"
        assert gemini.calls == 1
        assert groq.calls == 1
        state, records = await budget._read(team.team_id)
        assert state.held_units > 0
        assert state.settled_units > 0
        stored = [value for name, value in records.items() if name.startswith("a:")]
        assert len(stored) == 2
        statuses = sorted(json.loads(value)["status"] for value in stored)
        assert statuses == ["SETTLED", "UNCERTAIN"]

        groq_identity = await _cache_identity_for(
            foundation,
            team,
            ResolvedTarget("groq", "groq-model"),
            request,
            integration,
        )
        gemini_identity = await _cache_identity_for(
            foundation,
            team,
            ResolvedTarget("gemini", "gemini-model"),
            request,
            integration,
        )
        groq_read = await integration.cache.get(
            team=team,
            identity=groq_identity,
            target=ResolvedTarget("groq", "groq-model"),
            output_policy=integration.output_pii_resolver._policies["team_fallback"],
        )
        gemini_read = await integration.cache.get(
            team=team,
            identity=gemini_identity,
            target=ResolvedTarget("gemini", "gemini-model"),
            output_policy=integration.output_pii_resolver._policies["team_fallback"],
        )
        assert groq_read.status == "hit"
        assert gemini_read.status == "miss"
    finally:
        await foundation.aclose()


async def _cache_identity_for(foundation, team, target, request, integration):
    guardrail = await integration.guardrail_resolver.resolve(team.team_id)
    pii_result = await integration.input_pii_resolver.resolve(team.team_id)
    pii_result = await __import__(
        "services.gateway.guardrails.pii",
        fromlist=["protect_request"],
    ).protect_request(
        team=team,
        request=request,
        resolver=integration.input_pii_resolver,
    )
    output_policy = await integration.output_pii_resolver.resolve(team.team_id)
    prompt = await integration.prompt_identity_resolver.resolve(team.team_id, request)
    return __import__(
        "services.gateway.guardrails.cache_identity",
        fromlist=["CacheIdentity"],
    ).CacheIdentity.derive(
        team=team,
        target=target,
        routing_policy=RoutingPolicy("cheapest", frozenset({"gemini", "groq"})),
        prompt_identity=prompt,
        input_guardrail_policy=guardrail,
        input_guardrail_decision=__import__(
            "services.gateway.guardrails.input",
            fromlist=["GuardrailInputDecision"],
        ).GuardrailInputDecision(True, "allowed", guardrail.policy_version.value),
        input_pii_result=pii_result,
        output_pii_policy=output_policy,
    )


@pytest.mark.asyncio
async def test_actual_redis_evaluation_bypass_keeps_accounting():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_d_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()
    team = AuthenticatedTeam("team_eval", "Evaluation team", "key_eval")
    adapter = SyntheticAdapter()
    integration = _real_integration(foundation, team_id=team.team_id, reuse="evaluation")
    decision_metrics = DecisionMetrics()
    service, _, budget, _, _, _, _, _ = await _test_service(
        foundation,
        adapters=[adapter],
        team=team,
        integration=integration,
        decision_metrics=decision_metrics,
    )
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "synthetic evaluation request"}],
        }
    )
    try:
        result = await service.complete(request, team=team)
        assert result.choices[0].message.content == "synthetic result"
        assert adapter.calls == 1
        state, records = await budget._read(team.team_id)
        assert state.held_units == 0
        assert state.settled_units > 0
        assert len([name for name in records if name.startswith("a:")]) == 1
        cache_outcomes = {
            (kind, outcome): count
            for kind, outcome, count in decision_metrics.snapshot().cache_outcomes
        }
        assert cache_outcomes[("decision", "bypass")] == 1
        assert cache_outcomes[("lookup", "miss")] == 0
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_compatible_streaming_keeps_accounting_and_bypasses_cache():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_e_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()
    team = AuthenticatedTeam("team_stream", "Streaming team", "key_stream")
    adapter = SyntheticAdapter(streaming=True)
    integration = _real_integration(
        foundation,
        team_id=team.team_id,
        streaming_output="not_required",
    )
    decision_metrics = DecisionMetrics()
    service, _, budget, _, _, _, _, _ = await _test_service(
        foundation,
        adapters=[adapter],
        team=team,
        integration=integration,
        decision_metrics=decision_metrics,
    )
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "synthetic stream request"}],
            "stream": True,
        }
    )
    try:
        chunks = [chunk async for chunk in service.stream(request, team=team)]
        assert chunks
        assert chunks[-1].choices[0].finish_reason == "stop"
        assert adapter.calls == 1
        state, records = await budget._read(team.team_id)
        assert state.held_units == 0
        assert state.settled_units > 0
        assert len([name for name in records if name.startswith("a:")]) == 1
        cache_outcomes = {
            (kind, outcome): count
            for kind, outcome, count in decision_metrics.snapshot().cache_outcomes
        }
        assert cache_outcomes[("decision", "bypass")] == 1
        assert cache_outcomes[("lookup", "miss")] == 0
        guardrail_outcomes = {
            (kind, outcome): count
            for kind, outcome, count in decision_metrics.snapshot().guardrail_outcomes
        }
        assert guardrail_outcomes[("streaming", "allowed")] == 1
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_cache_storage_failure_keeps_settlement(monkeypatch):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_f_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()
    team = AuthenticatedTeam("team_cache_failure", "Cache failure team", "key_cache_failure")
    adapter = SyntheticAdapter()
    decision_metrics = DecisionMetrics()
    integration = _real_integration(foundation, team_id=team.team_id)

    async def uncertain_put(**_kwargs):
        from services.gateway.guardrails.cache_storage import CacheWriteOutcome

        return CacheWriteOutcome("uncertain", "redis_timeout")

    monkeypatch.setattr(RedisCompletionCache, "put", uncertain_put)
    service, _, budget, _, _, _, _, _ = await _test_service(
        foundation,
        adapters=[adapter],
        team=team,
        integration=integration,
        decision_metrics=decision_metrics,
    )
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "cache failure request"}],
        }
    )
    try:
        result = await service.complete(request, team=team)
        assert result.choices[0].message.content == "synthetic result"
        assert adapter.calls == 1
        state, records = await budget._read(team.team_id)
        assert state.held_units == 0
        assert state.settled_units > 0
        assert len([name for name in records if name.startswith("a:")]) == 1
        outcomes = {
            (kind, outcome): count
            for kind, outcome, count in decision_metrics.snapshot().cache_outcomes
        }
        assert outcomes[("write", "error")] == 1
        assert outcomes[("write", "stored")] == 0
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "reason", "metric_outcome"),
    [
        ("unavailable", "redis_timeout", "error"),
        ("unsafe", "invalid_entry", "unsafe"),
    ],
)
async def test_cache_lookup_nonhits_keep_distinct_metrics_and_accounting(
    monkeypatch, status, reason, metric_outcome
):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    foundation = _test_foundation(f"tomato:test:v1:guardrail_nonhit_{uuid.uuid4().hex}")
    await foundation.check_connectivity()
    adapter = SyntheticAdapter()
    decision_metrics = DecisionMetrics()
    integration = _real_integration(foundation)

    async def nonhit_get(_self, **_kwargs):
        return CacheReadOutcome(status, reason, None)

    monkeypatch.setattr(RedisCompletionCache, "get", nonhit_get)
    service, _, budget, _, _, _, _, _ = await _test_service(
        foundation,
        adapters=[adapter],
        integration=integration,
        decision_metrics=decision_metrics,
    )
    request = ChatCompletionRequest.model_validate(
        {"model": "gemini-model", "messages": [{"role": "user", "content": "synthetic request"}]}
    )
    try:
        result = await service.complete(request, team=TEAM)
        assert result.choices[0].message.content == "synthetic result"
        assert adapter.calls == 1
        outcomes = {
            (kind, outcome): count
            for kind, outcome, count in decision_metrics.snapshot().cache_outcomes
        }
        assert outcomes[("lookup", metric_outcome)] == 1
        assert outcomes[("lookup", "miss")] == 0
        assert decision_metrics.snapshot().cache_lookup_hit_rate is None
        state, _ = await budget._read(TEAM.team_id)
        assert state.settled_units > 0
    finally:
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_cross_team_cache_isolation():
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    namespace = f"tomato:test:v1:guardrail_f_{uuid.uuid4().hex}"
    foundation = _test_foundation(namespace)
    await foundation.check_connectivity()
    team_a = AuthenticatedTeam("team_a_isolated", "Team A", "key_a_isolated")
    team_b = AuthenticatedTeam("team_b_isolated", "Team B", "key_b_isolated")
    integration_a = _real_integration(foundation, team_id=team_a.team_id)
    integration_b = _real_integration(foundation, team_id=team_b.team_id)
    request = ChatCompletionRequest.model_validate(
        {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "tenant isolated request"}],
        }
    )
    try:
        identity_a = await _cache_identity_for(
            foundation,
            team_a,
            ResolvedTarget("gemini", "gemini-model"),
            request,
            integration_a,
        )
        identity_b = await _cache_identity_for(
            foundation,
            team_b,
            ResolvedTarget("gemini", "gemini-model"),
            request,
            integration_b,
        )
        assert identity_a.team_id == team_a.team_id
        assert identity_b.team_id == team_b.team_id
        assert identity_a != identity_b
        assert identity_a.key_for_namespace(namespace) != identity_b.key_for_namespace(namespace)
    finally:
        await foundation.aclose()
