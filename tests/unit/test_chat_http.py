"""Authenticated HTTP contract with isolated fake providers and no network."""

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import (
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry
from shared.config import Settings

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
SENSITIVE = "synthetic-secret-request-content"


class FakeAdapter(ProviderAdapter):
    def __init__(self, name, model, *, tools=True, json_schema=False, usage=True):
        self._name = name
        self._model = model
        self.calls = []
        self.failure = None
        self.tools = tools
        self.json_schema = json_schema
        self.usage = usage

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {
            self._model: ModelCapabilities(
                text_chat=True,
                streaming=False,
                function_tools=self.tools,
                streamed_tool_calls=False,
                json_object_output=True,
                json_schema_output=self.json_schema,
                token_usage_reporting=True,
                streaming_usage_reporting=False,
            )
        }

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        if self.failure is not None:
            raise self.failure
        from services.gateway.api.schemas import ChatCompletionResponse

        data = {
            "id": "completion_1",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": '{"id":"1"}'},
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
        }
        if self.usage:
            data["usage"] = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5}
        return ChatCompletionResponse.model_validate(data)

    async def stream(self, request, *, model):
        if False:
            yield None


def payload(model="auto", **changes):
    value = {"model": model, "messages": [{"role": "user", "content": "Hello"}]}
    value.update(changes)
    return value


async def setup_app(*, pepper=PEPPER, defaults=True):
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    await repository.create_team(Team("team_b", "Team B"))
    gemini = FakeAdapter("gemini", "gemini-model")
    groq = FakeAdapter("groq", "groq-model")
    registry = ProviderRegistry()
    registry.register(gemini)
    registry.register(groq)
    targets = (
        {
            "team_a": ResolvedTarget("gemini", "gemini-model"),
            "team_b": ResolvedTarget("groq", "groq-model"),
        }
        if defaults
        else {}
    )
    app = create_app(
        settings=Settings(_env_file=None, api_key_pepper=pepper),
        auth_repository=repository,
        provider_registry=registry,
        team_defaults=targets,
    )
    return app, gemini, groq


async def key_for(app, team_id):
    issued = await app.state.auth_service.issue_key(team_id)
    return issued.record.key_id, issued.reveal_for_delivery()


def bearer(key):
    return {"Authorization": f"Bearer {key}"}


def assert_error(response, status, code):
    assert response.status_code == status
    body = response.json()
    assert set(body) == {"error"}
    assert {"message", "type", "code"} <= set(body["error"]) <= {"message", "type", "param", "code"}
    assert body["error"]["code"] == code
    assert body["error"].get("param") is None
    assert SENSITIVE not in response.text
    assert PEPPER.get_secret_value() not in response.text


@pytest.mark.asyncio
async def test_authenticated_explicit_auto_unknown_and_team_defaults():
    app, gemini, groq = await setup_app()
    async with app.router.lifespan_context(app):
        _, a_key = await key_for(app, "team_a")
        _, b_key = await key_for(app, "team_b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            cases = [
                ("gemini-model", a_key, "gemini-model"),
                ("groq-model", a_key, "groq-model"),
                ("auto", a_key, "gemini-model"),
                ("unknown", a_key, "gemini-model"),
                ("auto", b_key, "groq-model"),
                ("unknown", b_key, "groq-model"),
            ]
            for requested, key, expected in cases:
                result = await client.post(
                    "/v1/chat/completions", json=payload(requested), headers=bearer(key)
                )
                assert result.status_code == 200
                body = result.json()
                assert body["model"] == expected
                assert body["choices"][0]["message"]["content"] is None
                assert (
                    body["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
                    == '{"id":"1"}'
                )
                assert body["choices"][0]["finish_reason"] == "tool_calls"
                assert body["usage"] == {
                    "prompt_tokens": 2,
                    "completion_tokens": 3,
                    "total_tokens": 5,
                }
                assert "schema_" not in result.text
            assert len(gemini.calls) == 3 and len(groq.calls) == 3
            assert all(
                call[1] in ("gemini-model", "groq-model") for call in gemini.calls + groq.calls
            )


@pytest.mark.asyncio
async def test_bad_keys_and_invalid_requests_never_call_provider():
    app, gemini, groq = await setup_app()
    async with app.router.lifespan_context(app):
        key_id, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for headers in ({}, bearer("tomato_" + "A" * 43)):
                result = await client.post("/v1/chat/completions", json=payload(), headers=headers)
                assert_error(result, 401, "invalid_api_key")
                assert result.headers["www-authenticate"] == "Bearer"
            malformed = await client.post(
                "/v1/chat/completions",
                json=payload(
                    messages=[{"role": "user", "content": SENSITIVE, "unexpected": SENSITIVE}]
                ),
                headers=bearer(key),
            )
            assert_error(malformed, 400, "invalid_request")
            stream = await client.post(
                "/v1/chat/completions", json=payload(stream=True), headers=bearer(key)
            )
            assert_error(stream, 400, "streaming_not_implemented")
            unsupported = await client.post(
                "/v1/chat/completions",
                json=payload(
                    response_format={
                        "type": "json_schema",
                        "json_schema": {"name": "x", "schema": {"type": "object"}},
                    }
                ),
                headers=bearer(key),
            )
            assert_error(unsupported, 400, "provider_capability_unsupported")
            await app.state.auth_service.revoke_key(key_id)
            revoked = await client.post("/v1/chat/completions", json=payload(), headers=bearer(key))
            assert_error(revoked, 401, "invalid_api_key")
            _, new_key = await key_for(app, "team_a")
            await app.state.auth_service.disable_team("team_a")
            disabled = await client.post(
                "/v1/chat/completions", json=payload(), headers=bearer(new_key)
            )
            assert_error(disabled, 401, "invalid_api_key")
        assert gemini.calls == groq.calls == []


@pytest.mark.asyncio
async def test_missing_auth_chat_and_default_fail_closed_and_health_remains_live():
    app, gemini, _ = await setup_app(defaults=False)
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            missing_default = await client.post(
                "/v1/chat/completions", json=payload(), headers=bearer(key)
            )
            assert_error(missing_default, 503, "chat_unavailable")
            app.state.chat_service = None
            missing_chat = await client.post(
                "/v1/chat/completions", json=payload("gemini-model"), headers=bearer(key)
            )
            assert_error(missing_chat, 503, "chat_unavailable")
            app.state.auth_service = None
            missing_auth = await client.post(
                "/v1/chat/completions", json=payload("gemini-model"), headers=bearer(key)
            )
            assert_error(missing_auth, 503, "authentication_unavailable")
            assert (await client.get("/health/live")).json() == {"status": "live"}
            assert (await client.get("/health/ready")).json() == {
                "status": "ready",
                "scope": "bootstrap",
            }
        assert gemini.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "status", "code"),
    [
        (ProviderRateLimitError("gemini", retry_after_seconds=1.2), 429, "provider_rate_limited"),
        (ProviderRateLimitError("gemini", retry_after_seconds=3601), 429, "provider_rate_limited"),
        (ProviderTimeoutError("gemini"), 504, "provider_timeout"),
        (ProviderServerError("gemini"), 502, "provider_server_error"),
        (ProviderConnectionError("gemini"), 502, "provider_connection_error"),
        (ProviderProtocolError("gemini"), 502, "provider_protocol_error"),
        (ProviderAuthenticationError("gemini"), 502, "provider_authentication_error"),
        (ProviderInvalidRequestError("gemini"), 502, "provider_invalid_request"),
        (RuntimeError(SENSITIVE), 500, "internal_error"),
    ],
)
async def test_provider_and_internal_errors_have_safe_envelopes(failure, status, code):
    app, gemini, _ = await setup_app()
    gemini.failure = failure
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            result = await client.post(
                "/v1/chat/completions", json=payload(SENSITIVE), headers=bearer(key)
            )
        assert_error(result, status, code)
        assert key not in result.text
        assert len(gemini.calls) == 1
        if status == 429 and failure.retry_after_seconds <= 3600:
            assert result.headers["retry-after"] == "2"
        elif status == 429:
            assert "retry-after" not in result.headers


@pytest.mark.asyncio
async def test_missing_pepper_fails_closed():
    app, gemini, _ = await setup_app(pepper=None)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post("/v1/chat/completions", json=payload("gemini-model"))
        assert_error(result, 503, "authentication_unavailable")
        assert gemini.calls == []


@pytest.mark.asyncio
async def test_json_schema_alias_and_missing_usage_are_preserved():
    app, gemini, _ = await setup_app()
    gemini.json_schema = True
    gemini.usage = False
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                json=payload(
                    "gemini-model",
                    response_format={
                        "type": "json_schema",
                        "json_schema": {"name": "answer", "schema": {"type": "object"}},
                    },
                ),
                headers=bearer(key),
            )
    assert result.status_code == 200
    assert "usage" not in result.json()
    assert gemini.calls[0][0].response_format.json_schema.schema_ == {"type": "object"}
    forwarded = gemini.calls[0][0].model_dump(mode="json", by_alias=True)
    assert forwarded["response_format"]["json_schema"]["schema"] == {"type": "object"}
    assert "schema_" not in str(forwarded)
    assert key not in str(forwarded)


@pytest.mark.asyncio
async def test_unrelated_route_retains_fastapi_validation_behavior():
    app, _, _ = await setup_app()

    @app.get("/unrelated/{number}")
    async def unrelated(number: int):
        return {"number": number}

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.get("/unrelated/not-an-int")
    assert result.status_code == 422
    assert "detail" in result.json()
