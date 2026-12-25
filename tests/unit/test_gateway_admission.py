"""Source-level gateway RPM admission and disabled-enforcement contracts."""

from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import AttemptAccountingDecision
from services.gateway.accounting.rate_limit import (
    RateLimitService,
    RatePolicy,
)
from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.executor import ResilienceExecutor
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from services.gateway.routing.repository import InMemoryRoutingPolicyRepository
from services.gateway.routing.router import CandidateDiscovery
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions


class AdmissionRedis:
    def __init__(self, reply):
        self.reply = reply
        self.calls = 0

    async def ping(self):
        return True

    async def evalsha(self, sha, numkeys, *values):
        self.calls += 1
        if isinstance(self.reply, BaseException):
            raise self.reply
        return list(self.reply)

    async def script_load(self, source):
        raise AssertionError("script loading is not needed for this fake reply")

    async def aclose(self):
        return None


class FakeAdapter(ProviderAdapter):
    def __init__(self):
        self.calls = []

    @property
    def name(self):
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            "gemini-model": ModelCapabilities(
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

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        return ChatCompletionResponse.model_validate(
            {
                "id": "completion",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    async def stream(self, request, *, model):
        if False:
            yield None


class FakeAccounting:
    async def authorize(self, team, request, target, pricing):
        raise AssertionError("RPM-denied tests must not reach accounting")

    async def settle(self, authorization, usage):
        raise AssertionError("not used")

    async def uncertain(self, authorization, reason):
        raise AssertionError("not used")


class StatusAccounting:
    def __init__(self, status):
        self.status = status
        self.calls = 0

    async def authorize(self, team, request, target, pricing):
        self.calls += 1
        return AttemptAccountingDecision(self.status)

    async def settle(self, authorization, usage):
        raise AssertionError("not used")

    async def uncertain(self, authorization, reason):
        raise AssertionError("not used")


def foundation(reply):
    fake = AdmissionRedis(reply)
    options = RedisOptions(
        SecretStr("redis://127.0.0.1:6379/0"),
        0.05,
        0.05,
        16,
        "tomato:test:v1",
    )
    return RedisFoundation(options, fake, owns_client=False), fake


async def setup_app(
    reply,
    *,
    accounting_enforcement_active=False,
    rpm_policy_resolver=None,
    accounting=None,
    eligibility=None,
    model_profiles=None,
):
    redis_foundation, fake = foundation(reply)
    rate_service = RateLimitService(redis_foundation)
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = FakeAdapter()
    registry.register(adapter)
    target = ResolvedTarget("gemini", "gemini-model")
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        routing_policies={"team_a": RoutingPolicy("cheapest")},
        model_profiles=(
            model_profiles
            if model_profiles is not None
            else {
                target: ModelProfile(
                    target,
                    Decimal("1"),
                    Decimal("1"),
                    metadata_provenance="synthetic-admission-test",
                )
            }
        ),
        rate_limit_service=rate_service,
        rpm_policy_resolver=(
            rpm_policy_resolver if rpm_policy_resolver is not None else lambda team: RatePolicy(1)
        ),
        accounting_enforcement_active=accounting_enforcement_active,
        accounting=(
            accounting
            if accounting is not None
            else FakeAccounting()
            if accounting_enforcement_active
            else None
        ),
        accounting_eligibility=(
            eligibility
            if eligibility is not None
            else (lambda target: True)
            if accounting_enforcement_active
            else None
        ),
    )
    return app, repository, adapter, fake


@pytest.mark.asyncio
async def test_disabled_accounting_bootstrap_preserves_normal_chat():
    app, repository, adapter, fake = await setup_app((1, 0, 1, 0, 0))
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
        assert response.status_code == 200
        assert len(adapter.calls) == 1
        assert fake.calls == 0
        assert app.state.accounting_enforcement_active is False


@pytest.mark.asyncio
async def test_rpm_denial_occurs_before_provider_invocation():
    app, repository, adapter, fake = await setup_app(
        (0, 0, 3, 0, 60000),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
        assert response.status_code == 429
        assert response.json()["error"]["code"] == "rpm_exceeded"
        assert response.headers["retry-after"] == "60"
        assert adapter.calls == []
        assert fake.calls == 1


@pytest.mark.asyncio
async def test_missing_rpm_policy_fails_closed_before_provider_invocation():
    app, repository, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: None,
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "accounting_unavailable"
        assert adapter.calls == []
        assert fake.calls == 0


@pytest.mark.asyncio
async def test_redis_admission_failure_prevents_provider_invocation():
    app, _, adapter, fake = await setup_app(
        ConnectionError("synthetic-redis-failure"),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=StatusAccounting("INSUFFICIENT"),
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "accounting_unavailable"
    assert fake.calls == 1
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_active_accounting_never_falls_back_to_static_unaccounted_chat():
    app, repository, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "accounting_unavailable"
        assert adapter.calls == []


@pytest.mark.asyncio
async def test_inconsistent_injected_accounting_service_fails_at_composition():
    redis_foundation, _ = foundation((1, 0, 1, 0, 0))
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    registry = ProviderRegistry()
    adapter = FakeAdapter()
    registry.register(adapter)
    resolver = ModelResolver(registry, {})
    breaker = InMemoryCircuitBreaker(registry)
    policies = InMemoryRoutingPolicyRepository()
    discovery = CandidateDiscovery(registry, policies, {})
    accounting_free_executor = ResilienceExecutor(
        registry,
        breaker,
        accounting=None,
        accounting_enforcement_active=False,
        accounting_eligibility=None,
    )
    service = ChatService(
        registry,
        resolver,
        policies=policies,
        discovery=discovery,
        executor=accounting_free_executor,
        auth_repository=repository,
        strict_routing=True,
    )
    with pytest.raises(ValueError, match="^active accounting requires"):
        create_app(
            settings=Settings(
                _env_file=None,
                api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
            ),
            auth_repository=repository,
            provider_registry=registry,
            chat_service=service,
            accounting=FakeAccounting(),
            accounting_enforcement_active=True,
            accounting_eligibility=lambda target: True,
            rpm_policy_resolver=lambda team: RatePolicy(1),
        )


def test_disabled_composition_rejects_accounting_dependencies():
    with pytest.raises(ValueError, match="disabled accounting cannot configure"):
        create_app(
            settings=Settings(_env_file=None),
            accounting=FakeAccounting(),
            accounting_enforcement_active=False,
            accounting_eligibility=lambda target: True,
        )


@pytest.mark.asyncio
async def test_evaluation_and_normal_team_policy_sources_are_team_scoped():
    app, repository, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: (
            RatePolicy(7) if team.team_id.startswith("eval_") else RatePolicy(3)
        ),
        accounting=StatusAccounting("INSUFFICIENT"),
    )
    await repository.create_team(Team("eval_a", "Evaluation A"))
    async with app.router.lifespan_context(app):
        normal = await app.state.auth_service.issue_key("team_a")
        evaluation = await app.state.auth_service.issue_key("eval_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            normal_response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {normal.reveal_for_delivery()}"},
            )
            evaluation_response = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "Hi"}],
                    "rpm": 99,
                },
                headers={"Authorization": f"Bearer {evaluation.reveal_for_delivery()}"},
            )
    assert normal_response.status_code == 503
    assert evaluation_response.status_code == 400
    assert fake.calls == 1


@pytest.mark.asyncio
async def test_authentication_rejection_precedes_rpm_admission():
    app, _, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=StatusAccounting("INSUFFICIENT"),
    )
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": "Bearer tomato_invalid"},
            )
    assert response.status_code == 401
    assert fake.calls == 0
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_insufficient_budget_fails_closed_through_http_mapping():
    accounting = StatusAccounting("INSUFFICIENT")
    app, _, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=accounting,
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "accounting_unavailable"
    assert accounting.calls == 1
    assert fake.calls == 1
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_missing_budget_state_or_ambiguous_authorization_prevents_provider():
    for status in ("UNAVAILABLE", "AMBIGUOUS"):
        accounting = StatusAccounting(status)
        app, _, adapter, fake = await setup_app(
            (1, 0, 1, 0, 0),
            accounting_enforcement_active=True,
            rpm_policy_resolver=lambda team: RatePolicy(1),
            accounting=accounting,
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key("team_a")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
        assert response.status_code == 503
        assert accounting.calls == 1
        assert fake.calls == 1
        assert adapter.calls == []


@pytest.mark.asyncio
async def test_missing_pricing_and_denied_eligibility_fail_before_provider():
    accounting = StatusAccounting("AUTHORIZED")
    app, _, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=accounting,
        model_profiles={},
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            missing_pricing = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
    assert missing_pricing.status_code == 503
    assert accounting.calls == 0
    assert adapter.calls == []

    accounting = StatusAccounting("AUTHORIZED")
    app, _, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=accounting,
        eligibility=lambda target: False,
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            denied = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
    assert denied.status_code == 503
    assert accounting.calls == 0
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_invalid_trusted_pricing_fails_before_provider():
    accounting = StatusAccounting("AUTHORIZED")
    app, _, adapter, fake = await setup_app(
        (1, 0, 1, 0, 0),
        accounting_enforcement_active=True,
        rpm_policy_resolver=lambda team: RatePolicy(1),
        accounting=accounting,
    )
    async with app.router.lifespan_context(app):
        target = ResolvedTarget("gemini", "gemini-model")
        profile = app.state.candidate_discovery._profiles[target]
        object.__setattr__(profile, "input_inr_per_million_tokens", Decimal("-1"))
        issued = await app.state.auth_service.issue_key("team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "gemini-model", "messages": [{"role": "user", "content": "Hi"}]},
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
            )
    assert response.status_code == 503
    assert accounting.calls == 0
    assert adapter.calls == []
