"""Groq adapter checks use synthetic HTTPX responses only."""

import asyncio
import json
from collections.abc import AsyncIterator

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.providers import GeminiAdapter, GroqAdapter, ModelCapabilities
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
from services.gateway.providers.gemini import GEMINI_CHAT_URL
from services.gateway.providers.groq import GROQ_CHAT_URL

MODEL = "configured-groq-model"
GROQ_KEY = "synthetic-groq-key"
GEMINI_KEY = "synthetic-gemini-key"


def caps(**changes):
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


def adapter(client, **changes):
    return GroqAdapter(client, SecretStr(GROQ_KEY), {MODEL: caps(**changes)})


def request(**changes):
    data = {"model": "auto", "messages": [{"role": "user", "content": "Hello"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def completion(**changes):
    data = {
        "id": "groq-completion",
        "object": "chat.completion",
        "created": 7,
        "model": MODEL,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "OK"},
                "finish_reason": "stop",
            }
        ],
    }
    data.update(changes)
    return data


def chunk(delta=None, finish=None, **changes):
    data = {
        "id": "groq-chunk",
        "object": "chat.completion.chunk",
        "created": 7,
        "model": MODEL,
        "choices": [{"index": 0, "delta": delta or {}, "finish_reason": finish}],
    }
    data.update(changes)
    return data


def event(data):
    return f"data: {json.dumps(data)}\n\n".encode()


class TrackedStream(httpx.AsyncByteStream):
    def __init__(self, parts, failure=None):
        self.parts = parts
        self.failure = failure
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for part in self.parts:
            yield part
        if self.failure is not None:
            raise self.failure

    async def aclose(self):
        self.closed = True


@pytest.mark.asyncio
async def test_request_payload_endpoint_secret_isolation_and_no_mutation():
    sent = []

    def handler(outgoing):
        sent.append(outgoing)
        return httpx.Response(200, json=completion())

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        headers={"X-Tomato-Team-Key": "team-secret"},
        auth=("team", "password"),
    ) as client:
        groq = adapter(client)
        assert not sent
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
            tool_choice="required",
            response_format={
                "type": "json_schema",
                "json_schema": {"name": "answer", "schema": {"type": "object"}},
            },
        )
        result = await groq.complete(original, model=MODEL)
        assert result.model == MODEL
        assert original.model == "auto"
        assert not client.is_closed
    assert len(sent) == 1
    outgoing = sent[0]
    assert str(outgoing.url) == GROQ_CHAT_URL
    assert outgoing.headers["authorization"] == f"Bearer {GROQ_KEY}"
    assert "x-tomato-team-key" not in outgoing.headers
    assert GEMINI_KEY not in str(outgoing.headers)
    assert GROQ_KEY not in repr(groq)
    data = json.loads(outgoing.content)
    assert data["model"] == MODEL
    assert data["stream"] is False
    assert data["temperature"] == 0.0
    assert data["top_p"] == 0.0
    assert data["messages"][0]["content"] is None
    assert data["tools"][0]["function"]["name"] == "lookup"
    assert data["tool_choice"] == "required"
    assert data["response_format"]["json_schema"]["schema"] == {"type": "object"}
    assert "schema_" not in data["response_format"]["json_schema"]
    assert all(value is not None for value in outgoing.extensions["timeout"].values())


@pytest.mark.asyncio
async def test_capability_rejection_precedes_network_io():
    sent = []

    def handler(outgoing):
        sent.append(outgoing)
        return httpx.Response(200, json=completion())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        groq = adapter(client, json_schema_output=False)
        structured = request(
            response_format={
                "type": "json_schema",
                "json_schema": {"name": "answer", "schema": {"type": "object"}},
            }
        )
        with pytest.raises(ProviderCapabilityError) as caught:
            await groq.complete(structured, model=MODEL)
        assert caught.value.provider == "groq"
        with pytest.raises(ProviderCapabilityError):
            await groq.complete(request(), model="unknown-model")
    assert sent == []


@pytest.mark.asyncio
async def test_text_tool_usage_and_extra_field_normalization():
    tool_response = completion(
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
                            "groq_extra": True,
                        }
                    ],
                    "groq_extra": True,
                },
                "finish_reason": "tool_calls",
            }
        ],
        usage={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "groq_extra": 1},
        groq_extra={"ignored": True},
    )
    responses = iter([completion(), tool_response])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=next(responses)))
    ) as client:
        groq = adapter(client)
        text = await groq.complete(request(), model=MODEL)
        tool = await groq.complete(request(), model=MODEL)
    assert text.choices[0].message.content == "OK"
    assert text.usage is None and "usage" not in text.model_fields_set
    assert tool.usage.total_tokens == 0
    assert tool.choices[0].message.tool_calls[0].function.arguments == "{incomplete"
    assert "groq_extra" not in tool.model_dump()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body", ["bad-json", json.dumps({"id": "only"}), json.dumps(completion(choices=[]))]
)
async def test_malformed_responses_become_protocol_errors(body):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body))
    ) as client:
        with pytest.raises(ProviderProtocolError) as caught:
            await adapter(client).complete(request(), model=MODEL)
    assert caught.value.provider == "groq"


@pytest.mark.asyncio
async def test_stream_fragmented_multiline_tool_arguments_and_usage():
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
    usage = chunk(choices=[], usage={"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3})
    first_json = json.dumps(first)
    split = first_json.index('"choices"')
    wire = (
        b": keepalive\n\n"
        + f"data: {first_json[:split]}\ndata: {first_json[split:]}\n\n".encode()
        + event(second)
        + event(usage)
        + b"data: [DONE]\n\n"
    )
    stream = TrackedStream([wire[:1], wire[1:19], wire[19:31], wire[31:]])
    outgoing = []

    def handler(sent):
        outgoing.append(sent)
        return httpx.Response(200, stream=stream)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        original = request()
        chunks = [part async for part in adapter(client).stream(original, model=MODEL)]
        assert not client.is_closed
    assert stream.closed
    assert original.stream is False
    assert json.loads(outgoing[0].content)["stream"] is True
    assert chunks[0].choices[0].delta.tool_calls[0].function.arguments == "{"
    assert chunks[1].choices[0].delta.tool_calls[0].function.arguments == '"order_id":"DEMO-1"}'
    assert chunks[2].choices == [] and chunks[2].usage.total_tokens == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "parts",
    [
        [event(chunk({"content": "partial"}, finish="stop"))],
        [b"data: [DONE]\n\n"],
        [event(chunk(choices=[]))],
        [b"data: broken\n\n"],
        [event(chunk({"content": "OK"})), b"data: broken\n\n"],
    ],
)
async def test_bad_or_incomplete_stream_closes_response(parts):
    stream = TrackedStream(parts)
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError) as caught:
            _ = [part async for part in adapter(client).stream(request(), model=MODEL)]
    assert caught.value.provider == "groq"
    assert stream.closed


@pytest.mark.asyncio
async def test_explicit_generator_closure_and_cancellation():
    stream = TrackedStream([event(chunk({"content": "OK"})), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        generator = adapter(client).stream(request(), model=MODEL)
        await anext(generator)
        await generator.aclose()
        assert stream.closed

    cancelled = TrackedStream([event(chunk({"content": "OK"}))], asyncio.CancelledError())
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=cancelled))
    ) as client:
        with pytest.raises(asyncio.CancelledError):
            _ = [part async for part in adapter(client).stream(request(), model=MODEL)]
    assert cancelled.closed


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
async def test_http_status_mapping_and_safe_errors(status, error_type):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(status, text=f"untrusted-body {GROQ_KEY}")
        )
    ) as client:
        with pytest.raises(error_type) as caught:
            await adapter(client).complete(request(), model=MODEL)
    assert caught.value.provider == "groq"
    assert caught.value.http_status == status
    assert GROQ_KEY not in str(caught.value)
    assert "untrusted-body" not in str(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("header", "expected"),
    [("3", 3.0), ("-1", None), ("NaN", None), ("invalid", None)],
)
async def test_retry_after_metadata(header, expected):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(429, headers={"Retry-After": header})
        )
    ) as client:
        with pytest.raises(ProviderRateLimitError) as caught:
            await adapter(client).complete(request(), model=MODEL)
    assert caught.value.retry_after_seconds == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "error_type"),
    [
        (httpx.ReadTimeout("unsafe timeout"), ProviderTimeoutError),
        (httpx.ConnectError("unsafe connection"), ProviderConnectionError),
        (httpx.RemoteProtocolError("unsafe protocol"), ProviderProtocolError),
    ],
)
async def test_transport_failure_mapping(failure, error_type):
    def handler(_):
        raise failure

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(error_type) as caught:
            await adapter(client).complete(request(), model=MODEL)
    assert "unsafe" not in str(caught.value)


@pytest.mark.asyncio
async def test_two_adapters_keep_endpoints_and_credentials_separate():
    outgoing = []

    def handler(sent):
        outgoing.append(sent)
        data = completion(model="gemini-model" if str(sent.url) == GEMINI_CHAT_URL else MODEL)
        return httpx.Response(200, json=data)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        groq = adapter(client)
        gemini = GeminiAdapter(client, SecretStr(GEMINI_KEY), {"gemini-model": caps()})
        await groq.complete(request(), model=MODEL)
        await gemini.complete(request(), model="gemini-model")
    assert [str(item.url) for item in outgoing] == [GROQ_CHAT_URL, GEMINI_CHAT_URL]
    assert outgoing[0].headers["authorization"] == f"Bearer {GROQ_KEY}"
    assert outgoing[1].headers["authorization"] == f"Bearer {GEMINI_KEY}"
    assert GROQ_KEY not in str(outgoing[1].headers)
    assert GEMINI_KEY not in str(outgoing[0].headers)
