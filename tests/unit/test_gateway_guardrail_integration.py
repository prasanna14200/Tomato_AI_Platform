import asyncio
from types import SimpleNamespace

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionResponse
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.errors import GuardrailPolicyFailureError
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.guardrails.cache_eligibility import CacheEligibilityError
from services.gateway.guardrails.cache_storage import (
    CacheEntry,
    CacheReadOutcome,
    RedisCompletionCache,
)
from services.gateway.guardrails.integration import GuardrailGatewayIntegration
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
from services.gateway.observability.decision_metrics import DecisionMetrics
from services.gateway.observability.events import parse_event
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import RoutingPolicy
from shared.config import Settings

TEAM = Team("team_a", "Synthetic team")
TARGET = ResolvedTarget("gemini", "gemini-model")


class SyntheticAdapter(ProviderAdapter):
    def __init__(self, response_text="ok"):
        self.calls = []
        self.response_text = response_text

    @property
    def name(self):
        return "gemini"

    @property
    def model_capabilities(self):
        return {
            "gemini-model": ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=True,
                streamed_tool_calls=True,
                json_object_output=True,
                json_schema_output=True,
                token_usage_reporting=True,
                streaming_usage_reporting=True,
            )
        }

    async def complete(self, request, *, model):
        self.calls.append((request, model))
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
            }
        )

    async def stream(self, request, *, model):
        self.calls.append((request, model))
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
            }
        )


def guardrail(blocked_topics=()):
    return GuardrailPolicySnapshot.create(
        team_id=TEAM.team_id,
        source_version=1,
        blocked_topics=tuple(blocked_topics),
    )


def pii(mode=PIIProtectionMode.MASK):
    return PIIProtectionPolicy.create(team_id=TEAM.team_id, mode=mode)


def streaming(output_protection="not_required", policy=None):
    policy = policy or pii()
    return StreamingProtectionRequirement(
        team_id=TEAM.team_id,
        output_protection=output_protection,
        authority="synthetic-test",
        version=1,
        pii_policy=policy if output_protection == "mandatory" else None,
    )


def integration(
    *, blocked_topics=(), pii_mode=PIIProtectionMode.MASK, streaming_output="not_required"
):
    guardrail_policy = guardrail(blocked_topics)
    pii_policy = pii(pii_mode)
    return GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver({TEAM.team_id: guardrail_policy}),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii_policy}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii_policy}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                TEAM.team_id: streaming(
                    streaming_output,
                    policy=pii_policy,
                )
            }
        ),
        cache_enabled=False,
    )


async def app_and_key(
    integration_value, *, response_text="ok", decision_metrics=None, trace_queue=None
):
    repository = InMemoryAuthRepository()
    await repository.create_team(TEAM)
    adapter = SyntheticAdapter(response_text=response_text)
    registry = ProviderRegistry()
    registry.register(adapter)
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        team_defaults={TEAM.team_id: TARGET},
        guardrail_integration=integration_value,
        decision_metrics=decision_metrics,
        trace_queue=trace_queue,
    )
    return app, adapter, repository


@pytest.mark.asyncio
async def test_blocked_input_prevents_provider_and_is_sanitized():
    app, adapter, repository = await app_and_key(
        integration(blocked_topics=("blocked synthetic phrase",))
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "blocked synthetic phrase"}],
                },
            )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "blocked_topic"
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_blocked_input_telemetry_precedes_cache_and_provider():
    queue = BoundedTraceQueue()
    metrics = DecisionMetrics(trace_queue=queue)
    app, adapter, _ = await app_and_key(
        integration(blocked_topics=("blocked synthetic phrase",)),
        decision_metrics=metrics,
        trace_queue=queue,
    )
    async with app.router.lifespan_context(app):
        assert app.state.decision_metrics is metrics
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "blocked synthetic phrase"}],
                },
            )
        lease = await asyncio.wait_for(queue.acquire(), timeout=1)
        assert lease is not None
        event = parse_event(lease.payload)
        assert (event.event_type, event.phase, event.outcome) == (
            "guardrail_decision",
            "input",
            "blocked_topic",
        )
        assert event.team_id == TEAM.team_id
        assert event.request_id and event.trace_id
        assert b"blocked synthetic phrase" not in lease.payload
        assert queue.complete(lease)
    assert response.status_code == 400
    assert adapter.calls == []
    snapshot = metrics.snapshot()
    guardrail = {(kind, outcome): count for kind, outcome, count in snapshot.guardrail_outcomes}
    assert guardrail[("input_topic", "blocked")] == 1
    assert guardrail[("input_pii", "allowed")] == 0
    assert all(count == 0 for _, _, count in snapshot.cache_outcomes)
    assert app.state.decision_metrics is None


@pytest.mark.asyncio
async def test_input_and_output_redaction_telemetry_excludes_pii_values():
    metrics = DecisionMetrics()
    app, adapter, _ = await app_and_key(
        integration(),
        response_text="synthetic-output@example.test",
        decision_metrics=metrics,
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "synthetic-input@example.test"}],
                },
            )
    assert response.status_code == 200
    assert len(adapter.calls) == 1
    snapshot = metrics.snapshot()
    guardrail = {(kind, outcome): count for kind, outcome, count in snapshot.guardrail_outcomes}
    assert guardrail[("input_pii", "redacted")] == 1
    assert guardrail[("output_pii", "redacted")] == 1
    assert dict(snapshot.redaction_findings)["input_pii"] >= 1
    assert dict(snapshot.redaction_findings)["output_pii"] >= 1
    assert "synthetic-input@example.test" not in repr(snapshot)
    assert "synthetic-output@example.test" not in repr(snapshot)


@pytest.mark.asyncio
async def test_output_rejection_telemetry_preserves_provider_expenditure_boundary():
    metrics = DecisionMetrics()
    app, adapter, _ = await app_and_key(
        integration(pii_mode=PIIProtectionMode.REJECT),
        response_text="synthetic-output@example.test",
        decision_metrics=metrics,
    )
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "hello"}],
                },
            )
    assert response.status_code == 502
    assert len(adapter.calls) == 1
    guardrail = {
        (kind, outcome): count for kind, outcome, count in metrics.snapshot().guardrail_outcomes
    }
    assert guardrail[("output_pii", "blocked")] == 1


@pytest.mark.asyncio
async def test_missing_guardrail_policy_is_sanitized():
    policyless = GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver({}),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii()}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii()}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {TEAM.team_id: streaming()}
        ),
        cache_enabled=False,
    )
    app, adapter, _ = await app_and_key(policyless)
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "hello"}],
                },
            )
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "guardrail_unavailable"
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_input_pii_masks_before_provider_and_preserves_request():
    app, adapter, repository = await app_and_key(integration())
    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(TEAM.team_id)
        original = {
            "model": "gemini-model",
            "messages": [{"role": "user", "content": "contact synthetic@example.test"}],
        }
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json=original,
            )
    assert response.status_code == 200
    assert len(adapter.calls) == 1
    effective = adapter.calls[0][0]
    assert effective.messages[0].content == "contact [EMAIL_REDACTED]"
    assert original["messages"][0]["content"] == "contact synthetic@example.test"


@pytest.mark.asyncio
async def test_input_pii_reject_and_mandatory_streaming_are_sanitized():
    reject_app, reject_adapter, reject_repository = await app_and_key(
        integration(pii_mode=PIIProtectionMode.REJECT)
    )
    async with reject_app.router.lifespan_context(reject_app):
        issued = await reject_app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=reject_app),
            base_url="http://test",
        ) as client:
            rejected = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "synthetic@example.test"}],
                },
            )
    assert rejected.status_code == 400
    assert rejected.json()["error"]["code"] == "pii_rejected"
    assert reject_adapter.calls == []

    stream_app, stream_adapter, stream_repository = await app_and_key(
        integration(streaming_output="mandatory")
    )
    async with stream_app.router.lifespan_context(stream_app):
        issued = await stream_app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=stream_app),
            base_url="http://test",
        ) as client:
            streamed = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "hello"}],
                    "stream": True,
                },
            )
    assert streamed.status_code == 400
    assert streamed.json()["error"]["code"] == "streaming_protection_unsupported"
    assert stream_adapter.calls == []


def test_custom_chat_service_and_contradictory_cache_config_are_rejected():
    with pytest.raises(ValueError):
        GuardrailGatewayIntegration(
            guardrail_resolver=StaticGuardrailPolicyResolver({TEAM.team_id: guardrail()}),
            input_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii()}),
            output_pii_resolver=StaticPIIProtectionPolicyResolver({TEAM.team_id: pii()}),
            streaming_resolver=StaticStreamingProtectionRequirementResolver(
                {TEAM.team_id: streaming()}
            ),
            cache_enabled=True,
        )


@pytest.mark.asyncio
async def test_cached_output_policy_failure_is_not_downgraded_to_cache_miss(monkeypatch):
    cache = object.__new__(RedisCompletionCache)
    entry = object.__new__(CacheEntry)
    read = CacheReadOutcome("hit", "hit", entry)
    calls = []

    async def fake_get(_self, **_kwargs):
        calls.append("get")
        return read

    monkeypatch.setattr(RedisCompletionCache, "get", fake_get)

    async def reject_candidate(**_kwargs):
        calls.append("reprotect")
        raise CacheEligibilityError("candidate_protection_failed")

    monkeypatch.setattr(
        "services.gateway.chat.service.reprotect_cache_candidate",
        reject_candidate,
    )

    composition = integration()
    object.__setattr__(composition, "cache_enabled", True)
    object.__setattr__(composition, "cache", cache)
    service = object.__new__(ChatService)
    object.__setattr__(service, "_guardrail_integration", composition)
    assert composition.cache_enabled
    assert service._guardrail_integration is composition

    try:
        await service._try_cache_hit(
            team=None,
            eligibility=SimpleNamespace(identity=None, target=None, output_policy=None),
            reuse=object(),
        )
    except BaseException as exc:
        assert calls == ["get", "reprotect"]
        assert isinstance(exc, GuardrailPolicyFailureError)
    else:
        pytest.fail(f"cache candidate failure was downgraded; calls={calls}")


@pytest.mark.asyncio
async def test_custom_chat_service_cannot_bypass_enabled_integration():
    repository = InMemoryAuthRepository()
    await repository.create_team(TEAM)
    adapter = SyntheticAdapter()
    registry = ProviderRegistry()
    registry.register(adapter)
    resolver = ModelResolver(registry, {TEAM.team_id: TARGET})
    custom = ChatService(registry, resolver)

    with pytest.raises(ValueError, match="bypasses guardrail integration"):
        create_app(
            settings=Settings(
                _env_file=None,
                api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
            ),
            auth_repository=repository,
            provider_registry=registry,
            chat_service=custom,
            guardrail_integration=integration(),
        )


def test_custom_chat_service_cannot_activate_unclaimed_decision_metrics():
    registry = ProviderRegistry()
    registry.register(SyntheticAdapter())
    resolver = ModelResolver(registry, {TEAM.team_id: TARGET})
    custom = ChatService(registry, resolver, decision_metrics=DecisionMetrics())
    with pytest.raises(ValueError, match="application decision metrics"):
        create_app(
            settings=Settings(
                _env_file=None,
                api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
            ),
            provider_registry=registry,
            chat_service=custom,
        )


@pytest.mark.asyncio
async def test_cache_enabled_without_routed_chat_is_rejected():
    repository = InMemoryAuthRepository()
    await repository.create_team(TEAM)
    adapter = SyntheticAdapter()
    registry = ProviderRegistry()
    registry.register(adapter)
    composition = integration()
    object.__setattr__(composition, "cache_enabled", True)
    object.__setattr__(composition, "cache", object.__new__(RedisCompletionCache))

    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        team_defaults={TEAM.team_id: TARGET},
        guardrail_integration=composition,
    )
    with pytest.raises(ValueError, match="cache integration requires strict routing"):
        async with app.router.lifespan_context(app):
            pass


@pytest.mark.asyncio
async def test_cache_enabled_with_accounting_disabled_is_rejected():
    repository = InMemoryAuthRepository()
    await repository.create_team(TEAM)
    adapter = SyntheticAdapter()
    registry = ProviderRegistry()
    registry.register(adapter)
    composition = integration()
    object.__setattr__(composition, "cache_enabled", True)
    object.__setattr__(composition, "cache", object.__new__(RedisCompletionCache))

    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
        ),
        auth_repository=repository,
        provider_registry=registry,
        routing_policies={TEAM.team_id: RoutingPolicy("cheapest", frozenset({"gemini"}))},
        guardrail_integration=composition,
        accounting_enforcement_active=False,
    )
    with pytest.raises(ValueError, match="cache integration requires active accounting"):
        async with app.router.lifespan_context(app):
            pass


@pytest.mark.asyncio
async def test_output_pii_reject_and_mask_contracts():
    reject_app, reject_adapter, _ = await app_and_key(
        integration(pii_mode=PIIProtectionMode.REJECT),
        response_text="synthetic@example.test",
    )
    async with reject_app.router.lifespan_context(reject_app):
        issued = await reject_app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=reject_app),
            base_url="http://test",
        ) as client:
            rejected = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "hello"}],
                },
            )
    assert rejected.status_code == 502
    assert rejected.json()["error"]["code"] == "output_rejected"
    assert "synthetic@example.test" not in rejected.text
    assert reject_adapter.calls

    mask_app, _, _ = await app_and_key(
        integration(),
        response_text="synthetic@example.test",
    )
    async with mask_app.router.lifespan_context(mask_app):
        issued = await mask_app.state.auth_service.issue_key(TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mask_app),
            base_url="http://test",
        ) as client:
            masked = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "gemini-model",
                    "messages": [{"role": "user", "content": "hello"}],
                },
            )
    assert masked.status_code == 200, masked.text
    assert masked.json()["choices"][0]["message"]["content"] == "[EMAIL_REDACTED]"
