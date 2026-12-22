"""Gemini adapter tests use only synthetic HTTPX transports."""

import asyncio
import json
from collections.abc import AsyncIterator

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.providers import ModelCapabilities
from services.gateway.providers.errors import (
    ProviderAuthenticationError,
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from services.gateway.providers.gemini import GEMINI_CHAT_URL, GeminiAdapter

KEY = "synthetic-test-credential"
MODEL = "configured-model"


def caps(**changes: bool) -> ModelCapabilities:
    values = {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": True,
        "json_schema_output": True,
        "token_usage_reporting": True,
        "streaming_usage_reporting": True,
    }
    values.update(changes)
    return ModelCapabilities(**values)


def make_adapter(client: httpx.AsyncClient, **changes: bool) -> GeminiAdapter:
    return GeminiAdapter(client, SecretStr(KEY), {MODEL: caps(**changes)})


def request(**changes) -> ChatCompletionRequest:
    data = {"model": "auto", "messages": [{"role": "user", "content": "Hello"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def completion(**changes):
    data = {
        "id": "completion-1",
        "object": "chat.completion",
        "created": 1,
        "model": MODEL,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "Hello"},
                "finish_reason": "stop",
            }
        ],
    }
    data.update(changes)
    return data


def chunk(delta=None, finish=None, **changes):
    data = {
        "id": "chunk-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": MODEL,
        "choices": [{"index": 0, "delta": delta or {}, "finish_reason": finish}],
    }
    data.update(changes)
    return data


def event(data):
    return f"data: {json.dumps(data)}\n\n".encode()


class TrackedStream(httpx.AsyncByteStream):
    def __init__(self, parts: list[bytes], failure: BaseException | None = None):
        self.parts = parts
        self.failure = failure
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for part in self.parts:
            yield part
        if self.failure is not None:
            raise self.failure

    async def aclose(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_request_payload_alias_null_content_zero_and_model_substitution():
    captured = []

    def handler(sent):
        captured.append(sent)
        return httpx.Response(200, json=completion())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = make_adapter(client)
        original = request(
            temperature=0.0,
            top_p=0.0,
            messages=[
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call-1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{}"},
                        }
                    ],
                }
            ],
            tools=[{"type": "function", "function": {"name": "lookup"}}],
            tool_choice={"type": "function", "function": {"name": "lookup"}},
            response_format={
                "type": "json_schema",
                "json_schema": {"name": "answer", "schema": {"type": "object"}},
            },
        )
        result = await adapter.complete(original, model=MODEL)
        assert result.model == MODEL
        assert original.model == "auto"
        assert original.stream is False
        assert len(captured) == 1
        sent = captured[0]
        assert str(sent.url) == GEMINI_CHAT_URL
        assert sent.headers["authorization"] == f"Bearer {KEY}"
        payload = json.loads(sent.content)
        assert payload["model"] == MODEL
        assert payload["stream"] is False
        assert payload["temperature"] == 0.0
        assert payload["top_p"] == 0.0
        assert payload["messages"][0]["content"] is None
        assert payload["messages"][0]["tool_calls"][0]["function"]["arguments"] == "{}"
        assert payload["response_format"]["json_schema"]["schema"] == {"type": "object"}
        assert "schema_" not in payload["response_format"]["json_schema"]
        assert "stream_options" not in payload
        assert KEY not in repr(adapter)


@pytest.mark.asyncio
async def test_client_default_team_credentials_are_not_forwarded():
    captured = []

    def handler(sent):
        captured.append(sent)
        return httpx.Response(200, json=completion())

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        headers={"X-Tomato-Team-Key": "team-secret"},
        cookies={"session": "team-session"},
        auth=("team", "password"),
    ) as client:
        await make_adapter(client).complete(request(), model=MODEL)
    assert captured[0].headers["authorization"] == f"Bearer {KEY}"
    assert "x-tomato-team-key" not in captured[0].headers
    assert "cookie" not in captured[0].headers


@pytest.mark.asyncio
async def test_unsupported_feature_rejected_before_io_and_client_stays_open():
    calls = 0

    def handler(_):
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=completion())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = make_adapter(client, json_schema_output=False)
        assert calls == 0
        with pytest.raises(ProviderCapabilityError):
            await adapter.complete(
                request(
                    response_format={
                        "type": "json_schema",
                        "json_schema": {"name": "answer", "schema": {"type": "object"}},
                    }
                ),
                model=MODEL,
            )
        assert calls == 0
        assert not client.is_closed
    assert client.is_closed


@pytest.mark.asyncio
async def test_text_completion_strips_provider_extras_and_preserves_usage():
    provider_data = completion(
        provider_metadata={"untrusted": "ignored"},
        usage={
            "prompt_tokens": 2,
            "completion_tokens": 3,
            "total_tokens": 5,
            "prompt_tokens_details": {"cached_tokens": 0},
        },
    )
    provider_data["choices"][0]["message"]["provider_extra"] = "ignored"

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=provider_data))
    ) as client:
        result = await make_adapter(client).complete(request(), model=MODEL)
    assert result.choices[0].message.content == "Hello"
    assert result.usage.total_tokens == 5
    assert "provider_metadata" not in result.model_dump()
    assert "prompt_tokens_details" not in result.usage.model_dump()


@pytest.mark.asyncio
async def test_tool_completion_and_missing_vs_zero_usage():
    tool_data = completion(
        choices=[
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call-1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{incomplete"},
                            "provider_extra": "ignored",
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=tool_data))
    ) as client:
        missing = await make_adapter(client).complete(request(), model=MODEL)
    assert missing.usage is None
    assert "usage" not in missing.model_fields_set
    assert missing.choices[0].message.tool_calls[0].function.arguments == "{incomplete"

    zero_data = completion(usage={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=zero_data))
    ) as client:
        zero = await make_adapter(client).complete(request(), model=MODEL)
    assert zero.usage.total_tokens == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("data", ["not-json", json.dumps({"choices": []}), json.dumps({"id": "x"})])
async def test_malformed_or_incomplete_completion_is_protocol_error(data):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=data))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            await make_adapter(client).complete(request(), model=MODEL)


@pytest.mark.asyncio
async def test_stream_text_fragments_done_and_cleanup():
    stream = TrackedStream(
        [
            b": keepalive\n\n",
            event(chunk({"role": "assistant", "content": "Hel"})),
            event(chunk({"content": "lo"}, finish="stop")),
            b"data: [DONE]\n\n",
        ]
    )
    captured = []

    def handler(sent):
        captured.append(sent)
        return httpx.Response(200, stream=stream)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        original = request()
        chunks = [part async for part in make_adapter(client).stream(original, model=MODEL)]
        assert not client.is_closed
        assert original.stream is False
    assert [part.choices[0].delta.content for part in chunks] == ["Hel", "lo"]
    assert len(captured) == 1
    assert json.loads(captured[0].content)["stream"] is True
    assert stream.closed


@pytest.mark.asyncio
async def test_stream_multiline_data_and_fragmented_bytes():
    document = json.dumps(chunk({"content": "OK"}, finish="stop"))
    split = document.index('"choices"')
    text = f"data: {document[:split]}\ndata: {document[split:]}\n\ndata: [DONE]\n\n"
    wire = text.encode()
    stream = TrackedStream([wire[:2], wire[2:17], wire[17:31], wire[31:]])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        chunks = [part async for part in make_adapter(client).stream(request(), model=MODEL)]
    assert chunks[0].choices[0].delta.content == "OK"
    assert stream.closed


@pytest.mark.asyncio
async def test_stream_partial_tool_arguments_and_usage_only_chunk():
    first = chunk(
        {
            "tool_calls": [
                {
                    "index": 0,
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": "{"},
                }
            ]
        }
    )
    second = chunk(
        {"tool_calls": [{"index": 0, "function": {"arguments": '"order_id":"DEMO-1"}'}}]},
        finish="tool_calls",
    )
    usage = chunk(choices=[], usage={"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5})
    stream = TrackedStream([event(first), event(second), event(usage), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        chunks = [
            part async for part in make_adapter(client).stream(request(stream=True), model=MODEL)
        ]
    assert chunks[0].choices[0].delta.tool_calls[0].function.arguments == "{"
    assert chunks[1].choices[0].delta.tool_calls[0].function.arguments == '"order_id":"DEMO-1"}'
    assert chunks[2].choices == []
    assert chunks[2].usage.total_tokens == 5


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "parts",
    [
        [b"data: not-json\n\n"],
        [event({"not": "a chunk"})],
        [event(chunk(choices=[]))],
        [event(chunk({"content": "partial"}, finish="stop"))],
        [b"data: [DONE]\n\n"],
    ],
)
async def test_invalid_or_premature_stream_is_protocol_error(parts):
    stream = TrackedStream(parts)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            _ = [part async for part in make_adapter(client).stream(request(), model=MODEL)]
    assert stream.closed


@pytest.mark.asyncio
async def test_stream_failure_after_valid_chunk_closes_response():
    stream = TrackedStream([event(chunk({"content": "OK"})), b"data: broken\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        seen = []
        with pytest.raises(ProviderProtocolError):
            async for part in make_adapter(client).stream(request(), model=MODEL):
                seen.append(part)
    assert len(seen) == 1
    assert stream.closed


@pytest.mark.asyncio
async def test_explicit_stream_generator_close_releases_response():
    stream = TrackedStream([event(chunk({"content": "OK"})), event(chunk({}, finish="stop"))])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        generator = make_adapter(client).stream(request(), model=MODEL)
        await anext(generator)
        await generator.aclose()
        assert stream.closed


@pytest.mark.asyncio
async def test_stream_cancellation_propagates_and_closes_response():
    stream = TrackedStream([event(chunk({"content": "OK"}))], asyncio.CancelledError())
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(asyncio.CancelledError):
            _ = [part async for part in make_adapter(client).stream(request(), model=MODEL)]
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "error_type"),
    [
        (400, ProviderInvalidRequestError),
        (401, ProviderAuthenticationError),
        (403, ProviderAuthenticationError),
        (429, ProviderRateLimitError),
        (500, ProviderServerError),
        (503, ProviderServerError),
        (302, ProviderProtocolError),
    ],
)
async def test_http_error_mapping_and_safe_diagnostics(status, error_type):
    def handler(_):
        return httpx.Response(status, text=f"provider-body {KEY}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(error_type) as caught:
            await make_adapter(client).complete(request(), model=MODEL)
    error = caught.value
    assert error.http_status == status
    assert KEY not in str(error)
    assert "provider-body" not in str(error)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("header", "expected"),
    [("2", 2.0), ("2.5", 2.5), ("-1", None), ("NaN", None), ("invalid", None)],
)
async def test_retry_after_parsing(header, expected):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(429, headers={"Retry-After": header})
        )
    ) as client:
        with pytest.raises(ProviderRateLimitError) as caught:
            await make_adapter(client).complete(request(), model=MODEL)
    assert caught.value.retry_after_seconds == expected


@pytest.mark.asyncio
async def test_retry_after_http_date_is_accepted():
    from datetime import UTC, datetime, timedelta
    from email.utils import format_datetime

    future = format_datetime(datetime.now(UTC) + timedelta(seconds=60), usegmt=True)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(429, headers={"Retry-After": future})
        )
    ) as client:
        with pytest.raises(ProviderRateLimitError) as caught:
            await make_adapter(client).complete(request(), model=MODEL)
    assert 0 <= caught.value.retry_after_seconds <= 60


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "error_type"),
    [
        (httpx.ConnectTimeout("synthetic timeout"), ProviderTimeoutError),
        (httpx.ConnectError("synthetic connection"), ProviderConnectionError),
        (httpx.RemoteProtocolError("synthetic protocol"), ProviderProtocolError),
    ],
)
async def test_transport_error_mapping(failure, error_type):
    def handler(_):
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(error_type) as caught:
            await make_adapter(client).complete(request(), model=MODEL)
    assert "synthetic" not in str(caught.value)


@pytest.mark.asyncio
async def test_stream_http_error_mapping_and_shared_client_lifecycle():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(429, headers={"Retry-After": "3"}))
    ) as client:
        adapter = make_adapter(client)
        with pytest.raises(ProviderRateLimitError):
            _ = [part async for part in adapter.stream(request(), model=MODEL)]
        assert not client.is_closed
