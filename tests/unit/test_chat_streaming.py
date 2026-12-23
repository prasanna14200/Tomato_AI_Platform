"""Authenticated SSE contract with deterministic fake provider streams."""

import json

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from services.gateway.api.schemas import ChatCompletionChunk
from services.gateway.api.streaming import _frame
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import (
    ProviderConnectionError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderTimeoutError,
)
from services.gateway.providers.registry import ProviderRegistry
from shared.config import Settings

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
MARKER = "synthetic-sensitive-stream-marker"


def chunk(model, *, delta=None, finish=None, usage=None):
    data = {
        "id": "chunk_1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [] if delta is None else [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    if usage is not None:
        data["usage"] = usage
    return ChatCompletionChunk.model_validate(data)


class StreamAdapter(ProviderAdapter):
    def __init__(self, name, model):
        self._name = name
        self._model = model
        self.chunks = [chunk(model, delta={"role": "assistant", "content": "Hello"}, finish="stop")]
        self.failure = None
        self.fail_after = None
        self.calls = []
        self.closed = 0
        self.streaming = True

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return {
            self._model: ModelCapabilities(
                text_chat=True,
                streaming=self.streaming,
                function_tools=True,
                streamed_tool_calls=True,
                json_object_output=True,
                json_schema_output=True,
                token_usage_reporting=True,
                streaming_usage_reporting=True,
            )
        }

    async def complete(self, request, *, model):
        raise AssertionError("non-streaming provider operation was called")

    async def stream(self, request, *, model):
        self.calls.append((request, model))
        try:
            if self.failure is not None and self.fail_after is None:
                raise self.failure
            for index, item in enumerate(self.chunks):
                if self.failure is not None and index == self.fail_after:
                    raise self.failure
                yield item
            if self.failure is not None and self.fail_after == len(self.chunks):
                raise self.failure
        finally:
            self.closed += 1


async def setup_app(*, defaults=True, pepper=PEPPER):
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    await repository.create_team(Team("team_b", "Team B"))
    gemini = StreamAdapter("gemini", "gemini-model")
    groq = StreamAdapter("groq", "groq-model")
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


async def key_for(app, team):
    issued = await app.state.auth_service.issue_key(team)
    return issued.record.key_id, issued.reveal_for_delivery()


def body(model="auto", **changes):
    result = {"model": model, "messages": [{"role": "user", "content": "Hi"}], "stream": True}
    result.update(changes)
    return result


def events(response):
    return [event for event in response.content.decode("utf-8").split("\n\n") if event]


@pytest.mark.asyncio
async def test_sse_serialization_prefetch_model_resolution_and_done_once():
    app, gemini, groq = await setup_app()
    gemini.chunks = [
        chunk("gemini-model", delta={"role": "assistant", "content": "हैलो 🌱"}),
        chunk(
            "gemini-model",
            delta={
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": '{"id":'},
                    }
                ]
            },
        ),
        chunk(
            "gemini-model",
            delta={"tool_calls": [{"index": 0, "function": {"arguments": '"1"}'}}]},
            finish="tool_calls",
        ),
        chunk(
            "gemini-model",
            usage={"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
        ),
    ]
    async with app.router.lifespan_context(app):
        _, key_a = await key_for(app, "team_a")
        _, key_b = await key_for(app, "team_b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for model in ("gemini-model", "auto", "unknown"):
                result = await client.post(
                    "/v1/chat/completions",
                    json=body(model, stream_options={"include_usage": True}),
                    headers={"Authorization": f"Bearer {key_a}"},
                )
                assert result.status_code == 200
                assert result.headers["content-type"].startswith("text/event-stream")
                assert result.headers["cache-control"] == "no-cache"
                assert result.headers["x-accel-buffering"] == "no"
                frames = events(result)
                assert len(frames) == 5 and frames[-1] == "data: [DONE]"
                assert all(frame.startswith("data: ") for frame in frames)
                data = [json.loads(frame[6:]) for frame in frames[:-1]]
                assert data[0]["choices"][0]["delta"]["content"] == "हैलो 🌱"
                assert (
                    data[1]["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"]
                    == '{"id":'
                )
                assert data[2]["choices"][0]["finish_reason"] == "tool_calls"
                assert data[3]["choices"] == [] and data[3]["usage"]["total_tokens"] == 5
                assert "usage" not in data[0]
                assert result.content.count(b"data: [DONE]") == 1
            groq_result = await client.post(
                "/v1/chat/completions",
                json=body("auto"),
                headers={"Authorization": f"Bearer {key_b}"},
            )
    assert groq_result.status_code == 200
    assert len(gemini.calls) == 3 and len(groq.calls) == 1
    assert all(model == "gemini-model" for _, model in gemini.calls)
    assert gemini.closed == 3 and groq.closed == 1
    assert all(call[0].model in ("gemini-model", "auto", "unknown") for call in gemini.calls)
    assert key_a not in str(gemini.calls)


def test_empty_choices_require_usage_at_schema_boundary():
    with pytest.raises(ValidationError):
        chunk("gemini-model")
    assert (
        chunk(
            "gemini-model", usage={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        ).choices
        == []
    )


def test_explicit_null_delta_content_survives_sse_serialization():
    event = _frame(
        chunk("gemini-model", delta={"role": "assistant", "content": None}, finish="stop")
    )
    assert json.loads(event.decode("utf-8")[6:-2])["choices"][0]["delta"]["content"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "status"),
    [
        (ProviderRateLimitError("gemini"), 429),
        (ProviderTimeoutError("gemini"), 504),
        (ProviderConnectionError("gemini"), 502),
        (ProviderProtocolError("gemini"), 502),
    ],
)
async def test_initial_provider_failures_keep_http_status(failure, status):
    app, gemini, _ = await setup_app()
    gemini.failure = failure
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
    assert result.status_code == status
    assert set(result.json()) == {"error"}
    assert gemini.closed == 1 and len(gemini.calls) == 1


@pytest.mark.asyncio
async def test_empty_or_invalid_first_chunk_is_precommit_protocol_failure():
    app, gemini, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for chunks in ([], [object()]):
                gemini.chunks = chunks
                result = await client.post(
                    "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
                )
                assert result.status_code == 502
                assert result.json()["error"]["code"] == "provider_protocol_error"
    assert gemini.closed == 2


@pytest.mark.asyncio
async def test_midstream_failure_emits_safe_error_without_done(caplog):
    app, gemini, _ = await setup_app()
    gemini.chunks = [chunk("gemini-model", delta={"content": "First"})]
    gemini.failure = RuntimeError(MARKER)
    gemini.fail_after = 1
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
    assert result.status_code == 200
    frames = events(result)
    assert len(frames) == 2
    assert frames[0].startswith("data: ")
    assert frames[1].startswith("event: error\ndata: ")
    assert json.loads(frames[1].split("\ndata: ", 1)[1])["error"]["code"] == "internal_error"
    assert MARKER not in result.text and MARKER not in caplog.text
    assert "[DONE]" not in result.text
    assert gemini.closed == 1


@pytest.mark.asyncio
async def test_truncated_stream_without_finish_reason_never_sends_done():
    app, gemini, _ = await setup_app()
    gemini.chunks = [chunk("gemini-model", delta={"content": "partial"})]
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
    assert result.status_code == 200
    assert len(events(result)) == 2
    assert events(result)[1].startswith("event: error\ndata: ")
    assert "[DONE]" not in result.text
    assert gemini.closed == 1


@pytest.mark.asyncio
async def test_choice_after_finish_reason_is_safe_stream_error():
    app, gemini, _ = await setup_app()
    gemini.chunks = [
        chunk("gemini-model", delta={"content": "done"}, finish="stop"),
        chunk("gemini-model", delta={"content": "unexpected"}),
    ]
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
    assert result.status_code == 200
    assert len(events(result)) == 2
    assert events(result)[1].startswith("event: error\ndata: ")
    assert "unexpected" not in result.text and "[DONE]" not in result.text
    assert gemini.closed == 1


@pytest.mark.asyncio
async def test_rejected_streams_never_invoke_provider():
    app, gemini, groq = await setup_app()
    async with app.router.lifespan_context(app):
        key_id, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            for headers in ({}, {"Authorization": "Bearer tomato_" + "A" * 43}):
                result = await client.post("/v1/chat/completions", json=body(), headers=headers)
                assert result.status_code == 401
                assert result.headers["www-authenticate"] == "Bearer"
            invalid = await client.post(
                "/v1/chat/completions",
                json=body(messages=[{"role": "user", "content": MARKER, "extra": MARKER}]),
                headers={"Authorization": f"Bearer {key}"},
            )
            assert invalid.status_code == 400 and MARKER not in invalid.text
            gemini.streaming = False
            unsupported = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
            assert unsupported.status_code == 400
            gemini.streaming = True
            await app.state.auth_service.revoke_key(key_id)
            revoked = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {key}"}
            )
            assert revoked.status_code == 401
            _, new_key = await key_for(app, "team_a")
            await app.state.auth_service.disable_team("team_a")
            disabled = await client.post(
                "/v1/chat/completions", json=body(), headers={"Authorization": f"Bearer {new_key}"}
            )
            assert disabled.status_code == 401
    assert gemini.calls == groq.calls == []


@pytest.mark.asyncio
async def test_missing_default_and_gateway_services_fail_closed():
    app, gemini, _ = await setup_app(defaults=False)
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        headers = {"Authorization": f"Bearer {key}"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            no_default = await client.post("/v1/chat/completions", json=body(), headers=headers)
            assert no_default.status_code == 503
            app.state.chat_service = None
            no_chat = await client.post(
                "/v1/chat/completions", json=body("gemini-model"), headers=headers
            )
            assert no_chat.status_code == 503
            app.state.auth_service = None
            no_auth = await client.post(
                "/v1/chat/completions", json=body("gemini-model"), headers=headers
            )
            assert no_auth.status_code == 503
    assert gemini.calls == []
