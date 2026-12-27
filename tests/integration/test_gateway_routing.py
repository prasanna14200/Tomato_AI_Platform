"""Authenticated gateway routing over mock upstream HTTP transports."""

import asyncio
import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.auth.errors import AuthenticationUnavailableError
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app as _create_app
from services.gateway.observability.correlation import current_correlation
from services.gateway.routing import (
    CircuitState,
    ExecutionPolicy,
    ModelProfile,
    ResilienceExecutor,
    RetryPolicy,
    RoutingPolicy,
)
from services.gateway.routing.configuration import RoutingConfigurationError
from shared.config import Settings
from tests.support_redis import ProvisioningRedis

_CAPS = json.dumps(
    {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": True,
        "json_schema_output": True,
        "token_usage_reporting": True,
        "streaming_usage_reporting": True,
    }
)
_ADMIN_HEADERS = {"Authorization": "Bearer synthetic-admin-provisioning-key"}


def settings(*, evaluation: bool = False) -> Settings:
    return Settings(
        _env_file=None,
        api_key_pepper=SecretStr("synthetic-test-pepper-32-bytes-long"),
        admin_api_key=SecretStr("synthetic-admin-provisioning-key"),
        gemini_api_key=SecretStr("synthetic-gemini-key"),
        gemini_model="gemini-model",
        gemini_model_capabilities_json=_CAPS,
        groq_api_key=SecretStr("synthetic-groq-key"),
        groq_model="groq-model",
        groq_model_capabilities_json=_CAPS,
        enable_eval_hooks=evaluation,
        eval_default_provider="gemini" if evaluation else None,
        eval_default_model="gemini-model" if evaluation else None,
    )


def create_app(*, settings: Settings | None = None, redis_client=None, **kwargs):
    configuration = settings or Settings(_env_file=None)
    if configuration.enable_eval_hooks and not configuration.enable_redis_foundation:
        configuration = configuration.model_copy(
            update={
                "enable_redis_foundation": True,
                "redis_url": SecretStr("redis://127.0.0.1:6379/0"),
            }
        )
        if redis_client is None:
            redis_client = ProvisioningRedis()
    return _create_app(settings=configuration, redis_client=redis_client, **kwargs)


def profiles():
    return {
        ResolvedTarget("gemini", "gemini-model"): ModelProfile(
            ResolvedTarget("gemini", "gemini-model"),
            Decimal("1"),
            Decimal("1"),
            Decimal("20"),
            Decimal("80"),
            "synthetic-test",
        ),
        ResolvedTarget("groq", "groq-model"): ModelProfile(
            ResolvedTarget("groq", "groq-model"),
            Decimal("2"),
            Decimal("2"),
            Decimal("10"),
            Decimal("90"),
            "synthetic-test",
        ),
    }


def payload(model="auto", *, stream=False):
    return {"model": model, "messages": [{"role": "user", "content": "Hi"}], "stream": stream}


def completion(model):
    return {
        "id": "mock_1",
        "object": "chat.completion",
        "created": 1,
        "model": model,
        "choices": [
            {"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
        ],
        "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
    }


def stream_body(model):
    event = {
        "id": "mock_1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}],
    }
    return f"data: {json.dumps(event)}\n\ndata: [DONE]\n\n"


def upstream(requests, *, fail=None):
    def handle(request):
        body = json.loads(request.content)
        model = body["model"]
        requests.append(model)
        if fail is not None:
            response = fail(model, len(requests))
            if response is not None:
                return response
        if body.get("stream"):
            return httpx.Response(
                200, text=stream_body(model), headers={"content-type": "text/event-stream"}
            )
        return httpx.Response(200, json=completion(model))

    return httpx.MockTransport(handle)


async def client_for(
    *,
    strategy="cheapest",
    allowed=None,
    evaluation=False,
    fail=None,
    execution_policy=None,
    executor_factory=None,
    model_profiles=None,
    configured_settings=None,
):
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    requests = []
    provider_client = httpx.AsyncClient(transport=upstream(requests, fail=fail))
    policy = RoutingPolicy(strategy, allowed)
    app = create_app(
        settings=configured_settings or settings(evaluation=evaluation),
        http_client=provider_client,
        auth_repository=repository,
        routing_policies={"team_a": policy},
        model_profiles=profiles() if model_profiles is None else model_profiles,
        evaluation_routing_policy=policy if evaluation else None,
        execution_policy=execution_policy,
        executor_factory=executor_factory,
    )
    return app, provider_client, requests


async def bearer(app):
    issued = await app.state.auth_service.issue_key("team_a")
    return {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "strategy, expected",
    [("cheapest", "gemini-model"), ("fastest", "groq-model"), ("quality", "groq-model")],
)
async def test_documented_environment_activation_routes_evaluation_team(
    tmp_path, monkeypatch, strategy, expected
):
    config = {
        "evaluation_policy": {
            "strategy": strategy,
            "allowed_providers": ["gemini", "groq"],
        },
        "team_policies": {},
        "profiles": [
            {
                "provider": target.provider,
                "model": target.model,
                "input_inr_per_million_tokens": str(profile.input_inr_per_million_tokens),
                "output_inr_per_million_tokens": str(profile.output_inr_per_million_tokens),
                "latency_estimate_ms": str(profile.latency_estimate_ms),
                "quality_score": str(profile.quality_score),
                "metadata_provenance": "synthetic-test",
            }
            for target, profile in profiles().items()
        ],
    }
    path = tmp_path / "routing.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    values = {
        "API_KEY_PEPPER": "synthetic-test-pepper-32-bytes-long",
        "ADMIN_API_KEY": "synthetic-admin-provisioning-key",
        "GEMINI_API_KEY": "synthetic-gemini-key",
        "GEMINI_MODEL": "gemini-model",
        "GEMINI_MODEL_CAPABILITIES_JSON": _CAPS,
        "GROQ_API_KEY": "synthetic-groq-key",
        "GROQ_MODEL": "groq-model",
        "GROQ_MODEL_CAPABILITIES_JSON": _CAPS,
        "ENABLE_EVAL_HOOKS": "true",
        "EVAL_DEFAULT_PROVIDER": "gemini",
        "EVAL_DEFAULT_MODEL": "gemini-model",
        "ROUTING_CONFIG_FILE": str(path),
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    requests = []
    provider_client = httpx.AsyncClient(transport=upstream(requests))
    app = create_app(http_client=provider_client)
    assert requests == []
    async with provider_client:
        async with app.router.lifespan_context(app):
            assert app.state.chat_service._strict_routing
            assert requests == []
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                issued = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                assert issued.status_code == 200
                headers = {"Authorization": f"Bearer {issued.json()['api_key']}"}
                result = await client.post("/v1/chat/completions", headers=headers, json=payload())
                assert result.status_code == 200
                assert result.json()["model"] == expected
                chaos = await client.post(
                    "/v1/chat/completions",
                    headers={
                        **headers,
                        "X-Tomato-Chaos": f"fail-provider={expected.removesuffix('-model')}",
                    },
                    json=payload(),
                )
                assert chaos.status_code == 200
                assert chaos.json()["model"] != expected
    assert requests == [expected, "groq-model" if expected == "gemini-model" else "gemini-model"]


def test_module_level_app_activates_routing_from_operator_environment():
    root = Path(__file__).resolve().parents[2]
    environment = os.environ.copy()
    environment.update(
        {
            "API_KEY_PEPPER": "synthetic-test-pepper-32-bytes-long",
            "ADMIN_API_KEY": "synthetic-admin-provisioning-key",
            "GEMINI_API_KEY": "synthetic-gemini-key",
            "GEMINI_MODEL": "gemini-3.5-flash-lite",
            "GEMINI_MODEL_CAPABILITIES_JSON": _CAPS,
            "GROQ_API_KEY": "synthetic-groq-key",
            "GROQ_MODEL": "openai/gpt-oss-20b",
            "GROQ_MODEL_CAPABILITIES_JSON": _CAPS,
            "ENABLE_EVAL_HOOKS": "true",
            "EVAL_DEFAULT_PROVIDER": "gemini",
            "EVAL_DEFAULT_MODEL": "gemini-3.5-flash-lite",
            "ROUTING_CONFIG_FILE": str(root / "docs" / "routing-config.example.json"),
        }
    )
    program = """import asyncio
from services.gateway.main import app

async def check():
    async with app.router.lifespan_context(app):
        assert app.state.chat_service._strict_routing
        assert app.state.provider_registry.names() == ('gemini', 'groq')
        allowed = app.state.evaluation_routing_policy.allowed_providers
        assert allowed == frozenset({'gemini', 'groq'})
        assert not app.state.http_client.is_closed
    assert app.state.http_client.is_closed

asyncio.run(check())
"""
    result = subprocess.run(
        [sys.executable, "-c", program],
        cwd=root,
        env=environment,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0


@pytest.mark.asyncio
async def test_eval_hooks_without_routing_file_remain_legacy_and_chaos_fails_closed():
    requests = []
    provider_client = httpx.AsyncClient(transport=upstream(requests))
    app = create_app(
        settings=settings(evaluation=True), http_client=provider_client, legacy_eval_compat=True
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            assert not app.state.chat_service._strict_routing
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                issued = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                headers = {"Authorization": f"Bearer {issued.json()['api_key']}"}
                normal = await client.post("/v1/chat/completions", headers=headers, json=payload())
                chaos = await client.post(
                    "/v1/chat/completions",
                    headers={**headers, "X-Tomato-Chaos": "fail-provider=gemini"},
                    json=payload(),
                )
    assert normal.status_code == 200 and normal.json()["model"] == "gemini-model"
    assert chaos.status_code == 503 and chaos.json()["error"]["code"] == "chat_unavailable"
    assert requests == ["gemini-model"]


@pytest.mark.asyncio
async def test_default_evaluation_provisioning_requires_trusted_routing_configuration():
    requests = []
    provider_client = httpx.AsyncClient(transport=upstream(requests))
    app = create_app(settings=settings(evaluation=True), http_client=provider_client)
    async with provider_client:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
    assert result.status_code == 503
    assert result.json()["error"]["code"] == "chat_unavailable"
    assert requests == []


@pytest.mark.asyncio
async def test_unregistered_operator_allowlist_preserves_external_client(
    tmp_path,
):
    path = tmp_path / "routing.json"
    path.write_text(
        json.dumps(
            {
                "evaluation_policy": {
                    "strategy": "cheapest",
                    "allowed_providers": ["unregistered"],
                },
                "team_policies": {},
                "profiles": [],
            }
        ),
        encoding="utf-8",
    )
    requests = []
    provider_client = httpx.AsyncClient(transport=upstream(requests))
    configured = settings(evaluation=True).model_copy(update={"routing_config_file": str(path)})
    app = create_app(settings=configured, http_client=provider_client)
    with pytest.raises(
        RoutingConfigurationError, match="^Invalid trusted routing configuration\\.$"
    ):
        async with app.router.lifespan_context(app):
            pass
    assert not provider_client.is_closed
    assert requests == []
    await provider_client.aclose()


@pytest.mark.asyncio
async def test_policy_change_during_discovery_fails_safely(monkeypatch):
    app, provider_client, requests = await client_for()
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            discovery = app.state.candidate_discovery
            original = discovery.plan_for

            async def changed_policy(request, *, team):
                await app.state.routing_repository.set(team.team_id, RoutingPolicy("quality"))
                return await original(request, team=team)

            monkeypatch.setattr(discovery, "plan_for", changed_policy)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions", headers=headers, json=payload()
                )
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "chat_unavailable"
            assert requests == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "strategy, expected",
    [
        ("cheapest", "gemini-model"),
        ("fastest", "groq-model"),
        ("quality", "groq-model"),
    ],
)
async def test_public_route_uses_configured_strategy_and_unknown_model(strategy, expected):
    app, provider_client, requests = await client_for(strategy=strategy)
    async with provider_client:
        async with app.router.lifespan_context(app):
            assert requests == []
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                for model in ("auto", "unregistered-alias"):
                    result = await client.post(
                        "/v1/chat/completions", json=payload(model), headers=headers
                    )
                    assert result.status_code == 200
                    assert result.json()["model"] == expected
                    assert result.json()["usage"]["total_tokens"] == 3
                    assert "synthetic_failures" not in result.text
            assert requests == [expected, expected]


@pytest.mark.asyncio
async def test_provider_allowlist_and_explicit_registered_model_are_enforced():
    app, provider_client, requests = await client_for(
        strategy="fastest", allowed=frozenset({"gemini"})
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                auto = await client.post("/v1/chat/completions", json=payload(), headers=headers)
                forbidden = await client.post(
                    "/v1/chat/completions", json=payload("groq-model"), headers=headers
                )
                pinned = await client.post(
                    "/v1/chat/completions", json=payload("gemini-model"), headers=headers
                )
            assert auto.json()["model"] == pinned.json()["model"] == "gemini-model"
            assert forbidden.status_code == 503
            assert requests == ["gemini-model", "gemini-model"]


@pytest.mark.asyncio
async def test_missing_trusted_team_policy_fails_closed_in_routed_mode():
    app, provider_client, requests = await client_for()
    async with provider_client:
        async with app.router.lifespan_context(app):
            await app.state.auth_repository.create_team(Team("team_b", "Team B"))
            issued = await app.state.auth_service.issue_key("team_b")
            headers = {"Authorization": f"Bearer {issued.reveal_for_delivery()}"}
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                auto = await client.post("/v1/chat/completions", json=payload(), headers=headers)
                explicit = await client.post(
                    "/v1/chat/completions", json=payload("gemini-model"), headers=headers
                )
            assert auto.status_code == explicit.status_code == 503
            assert auto.json()["error"]["code"] == "chat_unavailable"
            assert requests == []


@pytest.mark.asyncio
async def test_missing_prices_fail_safely_but_explicit_target_remains_pinned():
    incomplete = {target: ModelProfile(target) for target in profiles()}
    app, provider_client, requests = await client_for(model_profiles=incomplete)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                auto = await client.post("/v1/chat/completions", json=payload(), headers=headers)
                explicit = await client.post(
                    "/v1/chat/completions", json=payload("groq-model"), headers=headers
                )
            assert auto.status_code == 503
            assert auto.json()["error"]["code"] == "no_eligible_provider"
            assert explicit.status_code == 200 and explicit.json()["model"] == "groq-model"
            assert requests == ["groq-model"]


@pytest.mark.asyncio
async def test_public_routing_filters_tools_and_structured_output_capabilities():
    limited = json.loads(_CAPS)
    limited["function_tools"] = False
    limited["json_schema_output"] = False
    configured = settings().model_copy(
        update={"gemini_model_capabilities_json": json.dumps(limited)}
    )
    app, provider_client, requests = await client_for(configured_settings=configured)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                tool = await client.post(
                    "/v1/chat/completions",
                    json={
                        **payload(),
                        "tools": [
                            {
                                "type": "function",
                                "function": {"name": "lookup", "parameters": {"type": "object"}},
                            }
                        ],
                    },
                    headers=headers,
                )
                schema = await client.post(
                    "/v1/chat/completions",
                    json={
                        **payload(),
                        "response_format": {
                            "type": "json_schema",
                            "json_schema": {"name": "answer", "schema": {"type": "object"}},
                        },
                    },
                    headers=headers,
                )
            assert tool.status_code == schema.status_code == 200
            assert tool.json()["model"] == schema.json()["model"] == "groq-model"
            assert requests == ["groq-model", "groq-model"]


@pytest.mark.asyncio
async def test_public_route_retries_rate_limit_with_injected_wait_and_actual_attempts():
    waits = []

    async def sleeper(delay):
        waits.append(delay)

    def factory(registry, breaker):
        return ResilienceExecutor(
            registry,
            breaker,
            ExecutionPolicy(
                RetryPolicy(max_attempts=2, base_delay_seconds=0.001, max_backoff_seconds=0.001)
            ),
            sleeper=sleeper,
            jitter=lambda: 1.0,
        )

    def fail(model, number):
        if model == "gemini-model" and number == 1:
            return httpx.Response(429, headers={"Retry-After": "2"})
        return None

    app, provider_client, requests = await client_for(fail=fail, executor_factory=factory)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == 200
            assert result.json()["model"] == "gemini-model"
            assert requests == ["gemini-model", "gemini-model"]
            assert waits == [2.0]
            assert len(app.state.circuit_breaker._records["gemini"].permits) == 0


@pytest.mark.asyncio
async def test_team_disablement_during_retry_wait_blocks_next_invocation():
    app_holder = {}

    async def sleeper(_delay):
        await app_holder["app"].state.auth_repository.disable_team("team_a")

    def factory(registry, breaker):
        return ResilienceExecutor(
            registry,
            breaker,
            ExecutionPolicy(
                RetryPolicy(max_attempts=2, base_delay_seconds=0.001, max_backoff_seconds=0.001)
            ),
            sleeper=sleeper,
            jitter=lambda: 1.0,
        )

    def fail(model, _number):
        if model == "gemini-model":
            return httpx.Response(503)
        return None

    app, provider_client, requests = await client_for(fail=fail, executor_factory=factory)
    app_holder["app"] = app
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == 403
            assert result.json()["error"]["code"] == "execution_forbidden"
            assert requests == ["gemini-model"]


@pytest.mark.asyncio
async def test_public_server_retries_use_bounded_exponential_wait_without_real_sleep():
    waits = []

    async def sleeper(delay):
        waits.append(delay)

    def factory(registry, breaker):
        return ResilienceExecutor(
            registry,
            breaker,
            ExecutionPolicy(
                RetryPolicy(max_attempts=3, base_delay_seconds=0.001, max_backoff_seconds=0.004)
            ),
            sleeper=sleeper,
            jitter=lambda: 1.0,
        )

    def fail(model, number):
        if model == "gemini-model" and number <= 2:
            return httpx.Response(503)
        return None

    app, provider_client, requests = await client_for(fail=fail, executor_factory=factory)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == 200
            assert requests == ["gemini-model"] * 3
            assert waits == [0.001, 0.002]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [httpx.ReadTimeout, httpx.ConnectError])
async def test_public_timeout_and_connection_failures_fall_back(failure):
    def fail(model, _number):
        if model == "gemini-model":
            raise failure("synthetic-sensitive-marker")
        return None

    app, provider_client, requests = await client_for(
        fail=fail, execution_policy=ExecutionPolicy(RetryPolicy(max_attempts=1))
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == 200
            assert result.json()["model"] == "groq-model"
            assert "synthetic-sensitive-marker" not in result.text
            assert requests == ["gemini-model", "groq-model"]


@pytest.mark.asyncio
async def test_fallback_provider_calls_share_request_correlation_without_rebinding():
    observed = []

    def fail(model, _number):
        observed.append((model, current_correlation()))
        if model == "gemini-model":
            return httpx.Response(503, text="synthetic-sensitive-provider-body")
        return None

    app, provider_client, requests = await client_for(
        fail=fail, execution_policy=ExecutionPolicy(RetryPolicy(max_attempts=1))
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
    assert result.status_code == 200
    assert requests == ["gemini-model", "groq-model"]
    assert [model for model, _ in observed] == requests
    assert observed[0][1] is observed[1][1]
    assert observed[0][1].team_id == "team_a"
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_public_chaos_fallback_and_streaming_use_trusted_evaluation_identity():
    app, provider_client, requests = await client_for(evaluation=True)
    async with provider_client:
        async with app.router.lifespan_context(app):
            ordinary = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                issued = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                assert issued.status_code == 200
                headers = {
                    "Authorization": f"Bearer {issued.json()['api_key']}",
                    "X-Tomato-Chaos": "fail-provider=gemini",
                }
                before = await app.state.circuit_breaker.snapshot("gemini")
                json_result = await client.post(
                    "/v1/chat/completions", json=payload(), headers=headers
                )
                streamed = await client.post(
                    "/v1/chat/completions", json=payload(stream=True), headers=headers
                )
                denied = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={**ordinary, "X-Tomato-Chaos": "fail-provider=gemini"},
                )
                malformed = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={**headers, "X-Tomato-Chaos": "fail-provider=*"},
                )
            assert json_result.status_code == streamed.status_code == 200
            assert json_result.json()["model"] == "groq-model"
            assert "data: [DONE]" in streamed.text and '"model":"groq-model"' in streamed.text
            assert denied.status_code == 403 and denied.json()["error"]["code"] == "chaos_forbidden"
            assert (
                malformed.status_code == 400
                and malformed.json()["error"]["code"] == "invalid_chaos"
            )
            assert requests == ["groq-model", "groq-model"]
            assert await app.state.circuit_breaker.snapshot("gemini") == before


@pytest.mark.asyncio
async def test_concurrent_public_chaos_does_not_affect_ordinary_request_or_forward_header():
    entered = asyncio.Event()
    release = asyncio.Event()
    seen = []

    async def handle(request):
        body = json.loads(request.content)
        seen.append((body["model"], "x-tomato-chaos" in request.headers))
        if body["model"] == "gemini-model":
            entered.set()
            await release.wait()
        return httpx.Response(200, json=completion(body["model"]))

    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    provider_client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    policy = RoutingPolicy("cheapest", frozenset({"gemini", "groq"}))
    app = create_app(
        settings=settings(evaluation=True),
        http_client=provider_client,
        auth_repository=repository,
        routing_policies={"team_a": policy},
        model_profiles=profiles(),
        evaluation_routing_policy=policy,
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            ordinary_headers = await bearer(app)
            before = await app.state.circuit_breaker.snapshot("gemini")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                issued = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                eval_headers = {
                    "Authorization": f"Bearer {issued.json()['api_key']}",
                    "X-Tomato-Chaos": "fail-provider=gemini",
                }
                ordinary = asyncio.create_task(
                    client.post("/v1/chat/completions", json=payload(), headers=ordinary_headers)
                )
                await asyncio.wait_for(entered.wait(), 2)
                chaos = await asyncio.wait_for(
                    client.post("/v1/chat/completions", json=payload(), headers=eval_headers), 2
                )
                release.set()
                normal = await asyncio.wait_for(ordinary, 2)
            after = await app.state.circuit_breaker.snapshot("gemini")
    assert normal.status_code == chaos.status_code == 200
    assert normal.json()["model"] == "gemini-model"
    assert chaos.json()["model"] == "groq-model"
    assert seen == [("gemini-model", False), ("groq-model", False)]
    assert before.state == after.state == CircuitState.CLOSED
    assert before.consecutive_failures == after.consecutive_failures == 0
    assert before.in_flight == after.in_flight == 0


@pytest.mark.asyncio
async def test_public_fallback_circuit_open_and_half_open_recovery():
    gemini_calls = 0

    def fail(model, _number):
        nonlocal gemini_calls
        if model == "gemini-model":
            gemini_calls += 1
            if gemini_calls <= 5:
                return httpx.Response(503, json={"error": "synthetic-sensitive-marker"})
        return None

    app, provider_client, requests = await client_for(
        fail=fail, execution_policy=ExecutionPolicy(RetryPolicy(max_attempts=1))
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                for _ in range(6):
                    result = await client.post(
                        "/v1/chat/completions", json=payload(), headers=headers
                    )
                    assert result.status_code == 200
                    assert result.json()["model"] == "groq-model"
                snapshot = await app.state.circuit_breaker.snapshot("gemini")
                assert snapshot.state is CircuitState.OPEN
                assert gemini_calls == 5
                assert requests.count("groq-model") == 6
                app.state.circuit_breaker._clock = lambda: snapshot.cooldown_until
                recovered = await client.post(
                    "/v1/chat/completions", json=payload(), headers=headers
                )
                assert recovered.status_code == 200
                assert recovered.json()["model"] == "gemini-model"
                assert (
                    await app.state.circuit_breaker.snapshot("gemini")
                ).state is CircuitState.CLOSED


@pytest.mark.asyncio
@pytest.mark.parametrize("status, expected", [(401, 502), (429, 429)])
async def test_public_nonretryable_and_exhausted_errors_do_not_substitute(status, expected):
    def fail(model, _number):
        if model == "gemini-model":
            return httpx.Response(status, json={"error": "synthetic-sensitive-marker"})
        return None

    app, provider_client, requests = await client_for(
        fail=fail, execution_policy=ExecutionPolicy(RetryPolicy(max_attempts=1), 1)
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == expected
            assert "synthetic-sensitive-marker" not in result.text
            assert requests == ["gemini-model"]


@pytest.mark.asyncio
async def test_failed_json_request_retains_safe_request_local_attempt_evidence():
    def fail(_model, _number):
        return httpx.Response(401, json={"error": "synthetic-sensitive-marker"})

    app, provider_client, requests = await client_for(fail=fail)
    captured = []

    async def capture(scope, receive, send):
        await app(scope, receive, send)
        captured.append(scope["state"]["_tomato_execution_evidence"])

    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=capture), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
    assert result.status_code == 502
    assert requests == ["gemini-model"]
    attempts = captured[0]["attempts"]
    assert len(attempts) == 1
    assert attempts[0].outcome == "provider_authentication_error"
    assert "synthetic-sensitive-marker" not in repr(captured[0])
    assert "synthetic-sensitive-marker" not in result.text


@pytest.mark.asyncio
async def test_public_overall_deadline_maps_to_safe_504():
    class Clock:
        now = 0.0

        def __call__(self):
            return self.now

    clock = Clock()

    def fail(_model, _number):
        clock.now = 1.0
        return None

    def factory(registry, breaker):
        return ResilienceExecutor(
            registry,
            breaker,
            ExecutionPolicy(RetryPolicy(max_attempts=1), 2, 1),
            clock=clock,
        )

    app, provider_client, requests = await client_for(fail=fail, executor_factory=factory)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
            assert result.status_code == 504
            assert result.json()["error"]["code"] == "execution_deadline"
            assert requests == ["gemini-model"]
            assert (await app.state.circuit_breaker.snapshot("gemini")).in_flight == 0


@pytest.mark.asyncio
async def test_public_chaos_rejects_duplicate_disabled_and_uncredentialed_requests():
    app, provider_client, requests = await client_for(evaluation=False)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                disabled = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={**headers, "X-Tomato-Chaos": "fail-provider=gemini"},
                )
                missing = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={"X-Tomato-Chaos": "fail-provider=gemini"},
                )
                duplicate = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers=[
                        ("Authorization", headers["Authorization"]),
                        ("X-Tomato-Chaos", "fail-provider=gemini"),
                        ("x-tomato-chaos", "fail-provider=gemini"),
                    ],
                )
            assert disabled.status_code == 403
            assert disabled.json()["error"]["code"] == "chaos_forbidden"
            assert missing.status_code == 401
            assert duplicate.status_code == 400
            assert duplicate.json()["error"]["code"] == "invalid_chaos"
            assert requests == []


@pytest.mark.asyncio
async def test_public_stream_post_yield_failure_has_no_done_or_fallback():
    def fail(model, _number):
        if model == "gemini-model":
            first = {
                "id": "mock_1",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [{"index": 0, "delta": {"content": "partial"}, "finish_reason": None}],
            }
            return httpx.Response(
                200,
                text=f"data: {json.dumps(first)}\n\ndata: {{invalid-json\n\n",
                headers={"content-type": "text/event-stream"},
            )
        return None

    app, provider_client, requests = await client_for(fail=fail)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post(
                    "/v1/chat/completions", json=payload(stream=True), headers=headers
                )
            assert result.status_code == 200
            assert "partial" in result.text
            assert "event: error" in result.text
            assert "data: [DONE]" not in result.text
            assert requests == ["gemini-model"]


@pytest.mark.asyncio
async def test_public_stream_prefetch_failure_uses_authorized_alternative():
    def fail(model, _number):
        if model == "gemini-model":
            return httpx.Response(503)
        return None

    app, provider_client, requests = await client_for(
        fail=fail, execution_policy=ExecutionPolicy(RetryPolicy(max_attempts=1))
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post(
                    "/v1/chat/completions", json=payload(stream=True), headers=headers
                )
            assert result.status_code == 200
            assert '"model":"groq-model"' in result.text
            assert "data: [DONE]" in result.text
            assert requests == ["gemini-model", "groq-model"]


@pytest.mark.asyncio
async def test_public_routed_stream_preserves_tool_fragments_and_usage_only_chunk():
    def fail(model, _number):
        if model != "groq-model":
            return None
        common = {"id": "mock_1", "object": "chat.completion.chunk", "created": 1, "model": model}
        parts = [
            {
                **common,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_0",
                                    "type": "function",
                                    "function": {"name": "lookup", "arguments": '{"id":'},
                                }
                            ]
                        },
                        "finish_reason": None,
                    }
                ],
            },
            {
                **common,
                "choices": [
                    {
                        "index": 0,
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "function": {"arguments": '"1"}'},
                                }
                            ]
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
            },
            {
                **common,
                "choices": [],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 3,
                    "total_tokens": 5,
                },
            },
        ]
        text = "".join(f"data: {json.dumps(part)}\n\n" for part in parts) + "data: [DONE]\n\n"
        return httpx.Response(200, text=text, headers={"content-type": "text/event-stream"})

    app, provider_client, requests = await client_for(strategy="fastest", fail=fail)
    async with provider_client:
        async with app.router.lifespan_context(app):
            headers = await bearer(app)
            body = {
                **payload(stream=True),
                "stream_options": {"include_usage": True},
                "tools": [
                    {
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "parameters": {"type": "object"},
                        },
                    }
                ],
            }
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/v1/chat/completions", json=body, headers=headers)
            assert result.status_code == 200
            frames = [part for part in result.text.split("\n\n") if part]
            assert frames[-1] == "data: [DONE]"
            chunks = [json.loads(part[6:]) for part in frames[:-1]]
            assert (
                chunks[0]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
                == '{"id":'
            )
            assert (
                chunks[1]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"] == '"1"}'
            )
            assert chunks[2]["choices"] == []
            assert chunks[2]["usage"]["total_tokens"] == 5
            assert requests == ["groq-model"]


@pytest.mark.asyncio
async def test_public_chaos_reverse_absent_and_explicit_model_semantics():
    app, provider_client, requests = await client_for(evaluation=True)
    async with provider_client:
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                issued = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                key = issued.json()["api_key"]
                auth = {"Authorization": f"Bearer {key}"}
                reverse = await client.post(
                    "/v1/chat/completions",
                    json=payload("groq-model"),
                    headers={**auth, "X-Tomato-Chaos": "fail-provider=groq"},
                )
                absent = await client.post(
                    "/v1/chat/completions",
                    json=payload("gemini-model"),
                    headers={**auth, "X-Tomato-Chaos": "fail-provider=groq"},
                )
                pinned = await client.post(
                    "/v1/chat/completions",
                    json=payload("gemini-model"),
                    headers={**auth, "X-Tomato-Chaos": "fail-provider=gemini"},
                )
                unknown = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={**auth, "X-Tomato-Chaos": "fail-provider=unknown"},
                )
                identity = await app.state.auth_service.authenticate(key)
                await app.state.routing_repository.set(identity.team_id, RoutingPolicy("fastest"))
                reverse_auto = await client.post(
                    "/v1/chat/completions",
                    json=payload(),
                    headers={**auth, "X-Tomato-Chaos": "fail-provider=groq"},
                )
            assert reverse.status_code == 503
            assert absent.status_code == 200 and absent.json()["model"] == "gemini-model"
            assert pinned.status_code == 503
            assert unknown.status_code == 400
            assert reverse_auto.status_code == 200
            assert reverse_auto.json()["model"] == "gemini-model"
            assert requests == ["gemini-model", "gemini-model"]


@pytest.mark.asyncio
async def test_eval_routing_policy_is_removed_on_credential_issue_failure(monkeypatch):
    app, provider_client, requests = await client_for(evaluation=True)
    async with provider_client:
        async with app.router.lifespan_context(app):

            async def fail_issue(_team_id):
                raise AuthenticationUnavailableError

            monkeypatch.setattr(app.state.auth_service, "issue_key", fail_issue)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
            assert result.status_code == 503
            assert requests == []
            for team_id, team in app.state.auth_repository._teams.items():
                if team_id.startswith("eval_"):
                    assert not team.active
                    assert await app.state.routing_repository.get(team_id) is None
                    assert app.state.eval_policy_store.get(team_id) is None


@pytest.mark.asyncio
async def test_eval_provisioning_preserves_unrelated_existing_routing_policy(monkeypatch):
    app, provider_client, requests = await client_for(evaluation=True)
    team_id = "eval_" + "a" * 32
    monkeypatch.setattr(
        "services.gateway.api.eval_hooks.uuid4", lambda: SimpleNamespace(hex="a" * 32)
    )
    async with provider_client:
        async with app.router.lifespan_context(app):
            await app.state.routing_repository.set(team_id, RoutingPolicy("quality"))
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
            assert result.status_code == 503
            assert await app.state.routing_repository.get(team_id) == RoutingPolicy("quality")
            assert not (await app.state.auth_repository.get_team(team_id)).active
            assert requests == []


@pytest.mark.asyncio
async def test_partial_routing_store_failure_compensates_without_exposing_error(
    monkeypatch, caplog
):
    app, provider_client, requests = await client_for(evaluation=True)
    async with provider_client:
        async with app.router.lifespan_context(app):
            routing = app.state.routing_repository
            original = routing.set

            async def persist_then_fail(team_id, policy):
                await original(team_id, policy)
                raise RuntimeError("synthetic-sensitive-marker")

            monkeypatch.setattr(routing, "set", persist_then_fail)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
            assert result.status_code == 500
            assert "synthetic-sensitive-marker" not in result.text
            assert "synthetic-sensitive-marker" not in caplog.text
            for team_id, team in app.state.auth_repository._teams.items():
                if team_id.startswith("eval_"):
                    assert not team.active
                    assert await routing.get(team_id) is None
                    assert app.state.eval_policy_store.get(team_id) is None
            assert await routing.get("team_a") == RoutingPolicy("cheapest")
            assert requests == []


@pytest.mark.asyncio
async def test_cancellation_during_routing_installation_compensates_in_same_task(monkeypatch):
    app, provider_client, requests = await client_for(evaluation=True)
    entered = asyncio.Event()
    release = asyncio.Event()
    async with provider_client:
        async with app.router.lifespan_context(app):
            routing = app.state.routing_repository
            original = routing.set

            async def persist_then_wait(team_id, policy):
                await original(team_id, policy)
                entered.set()
                await release.wait()

            monkeypatch.setattr(routing, "set", persist_then_wait)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                task = asyncio.create_task(
                    client.post("/api/eval/team", json={}, headers=_ADMIN_HEADERS)
                )
                await asyncio.wait_for(entered.wait(), 2)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2)
            for team_id, team in app.state.auth_repository._teams.items():
                if team_id.startswith("eval_"):
                    assert not team.active
                    assert await routing.get(team_id) is None
                    assert app.state.eval_policy_store.get(team_id) is None
            assert requests == []
