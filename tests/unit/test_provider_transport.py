"""Shared SSE limits and single-choice policy for both adapters."""

import json

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.providers import GeminiAdapter, GroqAdapter, ModelCapabilities
from services.gateway.providers.errors import ProviderProtocolError
from services.gateway.providers.transport import MAX_SSE_EVENT_BYTES


def capabilities():
    return ModelCapabilities(
        text_chat=True,
        streaming=True,
        function_tools=True,
        streamed_tool_calls=True,
        json_object_output=True,
        json_schema_output=True,
        token_usage_reporting=True,
        streaming_usage_reporting=True,
    )


def request():
    return ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "Hello"}]}
    )


def adapter(adapter_type, client):
    return adapter_type(client, SecretStr("synthetic-key"), {"configured-model": capabilities()})


def chunk(*, choices=None, usage=None):
    data = {
        "id": "chunk-1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": "configured-model",
        "choices": choices
        if choices is not None
        else [{"index": 0, "delta": {"content": "OK"}, "finish_reason": "stop"}],
    }
    if usage is not None:
        data["usage"] = usage
    return data


def event(data):
    return f"data: {json.dumps(data)}\n\n".encode()


class TrackedStream(httpx.AsyncByteStream):
    def __init__(self, parts):
        self.parts = parts
        self.closed = False

    async def __aiter__(self):
        for part in self.parts:
            yield part

    async def aclose(self):
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_max_size_comment_event_is_accepted(adapter_type):
    # Includes the colon, LF, and blank-line LF: exactly MAX_SSE_EVENT_BYTES.
    comment = b":" + b"x" * (MAX_SSE_EVENT_BYTES - 3) + b"\n\n"
    assert len(comment) == MAX_SSE_EVENT_BYTES
    stream = TrackedStream([comment, event(chunk()), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        parts = [
            part
            async for part in adapter(adapter_type, client).stream(
                request(), model="configured-model"
            )
        ]
    assert len(parts) == 1
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
@pytest.mark.parametrize(
    "oversized",
    [
        b":" + b"x" * MAX_SSE_EVENT_BYTES,
        b"data: " + b"x" * 33000 + b"\ndata: " + b"y" * 33000 + b"\n\n",
    ],
    ids=["oversized-line", "oversized-multiline-event"],
)
async def test_oversized_event_fails_while_accumulating_and_closes(adapter_type, oversized):
    stream = TrackedStream([oversized])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError) as caught:
            _ = [
                part
                async for part in adapter(adapter_type, client).stream(
                    request(), model="configured-model"
                )
            ]
    assert caught.value.provider == adapter_type.__name__.removesuffix("Adapter").lower()
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_unterminated_event_is_rejected(adapter_type):
    stream = TrackedStream([b"data: " + b"x" * (MAX_SSE_EVENT_BYTES - 6)])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            _ = [
                part
                async for part in adapter(adapter_type, client).stream(
                    request(), model="configured-model"
                )
            ]
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_utf8_code_point_split_across_bytes_is_preserved(adapter_type):
    expected = "café"
    data = chunk(choices=[{"index": 0, "delta": {"content": expected}, "finish_reason": "stop"}])
    wire = b"data: " + json.dumps(data, ensure_ascii=False).encode("utf-8") + b"\n\n"
    split = wire.index("é".encode()) + 1
    stream = TrackedStream([wire[:split], wire[split:], b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        parts = [
            part
            async for part in adapter(adapter_type, client).stream(
                request(), model="configured-model"
            )
        ]
    assert parts[0].choices[0].delta.content == expected
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
@pytest.mark.parametrize(
    "invalid_choices",
    [
        [
            {"index": 0, "delta": {"content": "one"}, "finish_reason": "stop"},
            {"index": 1, "delta": {"content": "two"}, "finish_reason": "stop"},
        ],
        [{"index": 1, "delta": {"content": "one"}, "finish_reason": "stop"}],
    ],
)
async def test_multiple_or_nonzero_choice_is_rejected(adapter_type, invalid_choices):
    stream = TrackedStream([event(chunk(choices=invalid_choices)), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            _ = [
                part
                async for part in adapter(adapter_type, client).stream(
                    request(), model="configured-model"
                )
            ]
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_usage_only_after_finish_is_allowed_but_later_choice_is_rejected(adapter_type):
    usage = chunk(choices=[], usage={"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2})
    valid = TrackedStream([event(chunk()), event(usage), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=valid))
    ) as client:
        parts = [
            part
            async for part in adapter(adapter_type, client).stream(
                request(), model="configured-model"
            )
        ]
    assert len(parts) == 2 and parts[1].choices == []
    assert valid.closed

    invalid = TrackedStream([event(chunk()), event(chunk()), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=invalid))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            _ = [
                part
                async for part in adapter(adapter_type, client).stream(
                    request(), model="configured-model"
                )
            ]
    assert invalid.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_partial_terminal_usage_is_rejected(adapter_type):
    partial_usage = chunk(
        choices=[],
        usage={"prompt_tokens": 2, "completion_tokens": 1},
    )
    stream = TrackedStream([event(chunk()), event(partial_usage), b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        with pytest.raises(ProviderProtocolError):
            _ = [
                part
                async for part in adapter(adapter_type, client).stream(
                    request(), model="configured-model"
                )
            ]
    assert stream.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", [GeminiAdapter, GroqAdapter])
async def test_outer_generator_close_immediately_closes_retained_inner_stream(
    adapter_type, monkeypatch
):
    # Keep more than one HTTPX read chunk pending after the first SSE event.
    # Otherwise HTTPX can exhaust and close the mock stream before this test
    # reaches outer.aclose(), hiding a delegation cleanup gap.
    stream = TrackedStream([event(chunk()) + b": " + b"x" * 5000 + b"\n\n", b"data: [DONE]\n\n"])
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
    ) as client:
        provider = adapter(adapter_type, client)
        inner_generators = []
        original_stream = provider._transport.stream

        def retain_inner(*args, **kwargs):
            inner = original_stream(*args, **kwargs)
            inner_generators.append(inner)
            return inner

        monkeypatch.setattr(provider._transport, "stream", retain_inner)
        outer = provider.stream(request(), model="configured-model")
        await anext(outer)
        assert not stream.closed
        await outer.aclose()
        try:
            assert stream.closed
            assert not client.is_closed
        finally:
            await inner_generators[0].aclose()
