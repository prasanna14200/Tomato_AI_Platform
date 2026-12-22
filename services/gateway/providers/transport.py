"""Shared OpenAI-compatible HTTP transport for configured provider adapters.

One SSE event is limited to 64 KiB, counted as bytes while data arrives. HTTPX
connect/read/write/pool timeouts are finite operation timeouts, not an overall
request deadline. End-to-end deadline policy belongs to Stage 3.
"""

import json
import math
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from pydantic import SecretStr

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)

from .errors import (
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)

MAX_SSE_EVENT_BYTES = 64 * 1024
_READ_CHUNK_BYTES = 4096
_TIMEOUT = httpx.Timeout(15.0, connect=5.0)
_PROVIDER_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")


def build_payload(request: ChatCompletionRequest, *, model: str, streaming: bool) -> dict[str, Any]:
    """Serialize supported fields without mutating the validated request."""
    payload = request.model_dump(mode="json", by_alias=True, exclude_unset=True, exclude_none=True)
    for original, serialized in zip(request.messages, payload["messages"], strict=True):
        if original.role == "assistant" and original.content is None and original.tool_calls:
            serialized["content"] = None
    payload["model"] = model
    payload["stream"] = streaming
    return payload


def _fields(value: Any, *names: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("expected object")
    return {name: value[name] for name in names if name in value}


def _tool_call(value: Any, *, delta: bool = False) -> dict[str, Any]:
    names = ("index", "id", "type", "function") if delta else ("id", "type", "function")
    result = _fields(value, *names)
    if "function" in result and result["function"] is not None:
        result["function"] = _fields(result["function"], "name", "arguments")
    return result


def _usage(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    return _fields(value, "prompt_tokens", "completion_tokens", "total_tokens")


def normalize_completion(data: Any) -> ChatCompletionResponse:
    """Discard provider-only fields before strict public-schema validation."""
    result = _fields(data, "id", "object", "created", "model", "choices", "usage")
    choices = result.get("choices")
    if not isinstance(choices, list):
        raise ValueError("missing choices")
    normalized = []
    for choice in choices:
        item = _fields(choice, "index", "message", "finish_reason")
        message = _fields(item["message"], "role", "content", "tool_calls")
        if "tool_calls" in message and message["tool_calls"] is not None:
            message["tool_calls"] = [_tool_call(call) for call in message["tool_calls"]]
        item["message"] = message
        normalized.append(item)
    result["choices"] = normalized
    if "usage" in result:
        result["usage"] = _usage(result["usage"])
    return ChatCompletionResponse.model_validate(result)


def normalize_chunk(data: Any) -> ChatCompletionChunk:
    """Preserve partial deltas; support one choice and usage-only chunks."""
    result = _fields(data, "id", "object", "created", "model", "choices", "usage")
    choices = result.get("choices")
    if not isinstance(choices, list) or len(choices) > 1:
        raise ValueError("stream supports at most one choice")
    normalized = []
    for choice in choices:
        item = _fields(choice, "index", "delta", "finish_reason")
        delta = _fields(item["delta"], "role", "content", "tool_calls")
        if "tool_calls" in delta and delta["tool_calls"] is not None:
            delta["tool_calls"] = [_tool_call(call, delta=True) for call in delta["tool_calls"]]
        item["delta"] = delta
        normalized.append(item)
    result["choices"] = normalized
    if "usage" in result:
        result["usage"] = _usage(result["usage"])
    chunk = ChatCompletionChunk.model_validate(result)
    if chunk.choices and chunk.choices[0].index != 0:
        raise ValueError("stream choice index must be zero")
    if not chunk.choices and chunk.usage is None:
        raise ValueError("empty chunk without usage")
    return chunk


def _retry_after(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                return None
            seconds = (date - datetime.now(UTC)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _http_error(provider: str, response: httpx.Response) -> Exception:
    status = response.status_code
    if status == 429:
        return ProviderRateLimitError(
            provider,
            http_status=status,
            retry_after_seconds=_retry_after(response.headers.get("retry-after")),
        )
    if status in (401, 403):
        return ProviderAuthenticationError(provider, http_status=status)
    if 500 <= status <= 599:
        return ProviderServerError(provider, http_status=status)
    if 400 <= status <= 499:
        return ProviderInvalidRequestError(provider, http_status=status)
    return ProviderProtocolError(provider, http_status=status)


async def _sse_data(response: httpx.Response, provider: str) -> AsyncIterator[str]:
    """Yield complete data events with a byte bound enforced before accumulation."""
    line = bytearray()
    data_lines: list[str] = []
    event_bytes = 0
    async for block in response.aiter_bytes(chunk_size=_READ_CHUNK_BYTES):
        for byte in block:
            event_bytes += 1
            if event_bytes > MAX_SSE_EVENT_BYTES:
                raise ProviderProtocolError(provider)
            if byte != 10:  # LF; CR is removed after the line is complete.
                line.append(byte)
                continue
            raw_line = bytes(line)
            line.clear()
            if raw_line.endswith(b"\r"):
                raw_line = raw_line[:-1]
            try:
                decoded = raw_line.decode("utf-8")
            except UnicodeDecodeError:
                raise ProviderProtocolError(provider) from None
            if not decoded:
                if data_lines:
                    yield "\n".join(data_lines)
                    data_lines.clear()
                event_bytes = 0
            elif decoded.startswith("data:"):
                value = decoded[5:]
                data_lines.append(value[1:] if value.startswith(" ") else value)
            # Comments and other SSE fields are ignored but counted in the limit.
    if line or data_lines or event_bytes:
        raise ProviderProtocolError(provider)


class ProviderTransport:
    """A configured HTTP transport; its caller owns and closes the AsyncClient."""

    def __init__(
        self, provider: str, endpoint: str, client: httpx.AsyncClient, api_key: SecretStr
    ) -> None:
        if not isinstance(provider, str) or not _PROVIDER_NAME.fullmatch(provider):
            raise ValueError("provider must be a stable lowercase identifier")
        if not isinstance(endpoint, str) or httpx.URL(endpoint).scheme != "https":
            raise ValueError("provider endpoint must use HTTPS")
        if not isinstance(client, httpx.AsyncClient):
            raise TypeError("client must be an HTTPX AsyncClient")
        if not isinstance(api_key, SecretStr) or not api_key.get_secret_value():
            raise ValueError("api_key must be a nonempty SecretStr")
        self._provider = provider
        self._endpoint = endpoint
        self._client = client
        self._api_key = api_key

    def _request(self, payload: dict[str, Any], *, streaming: bool) -> httpx.Request:
        headers = {"Authorization": f"Bearer {self._api_key.get_secret_value()}"}
        if streaming:
            headers["Accept"] = "text/event-stream"
        # Direct Request prevents inherited client headers, cookies, and team keys.
        return httpx.Request(
            "POST",
            self._endpoint,
            json=payload,
            headers=headers,
            extensions={"timeout": _TIMEOUT.as_dict()},
        )

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        payload = build_payload(request, model=model, streaming=False)
        try:
            response = await self._client.send(
                self._request(payload, streaming=False), auth=None, follow_redirects=False
            )
        except httpx.TimeoutException:
            raise ProviderTimeoutError(self._provider) from None
        except (httpx.RemoteProtocolError, httpx.DecodingError):
            raise ProviderProtocolError(self._provider) from None
        except httpx.TransportError:
            raise ProviderConnectionError(self._provider) from None
        if response.status_code != 200:
            raise _http_error(self._provider, response)
        try:
            return normalize_completion(response.json())
        except (ValueError, TypeError, KeyError, IndexError):
            raise ProviderProtocolError(self._provider) from None

    async def stream(
        self, request: ChatCompletionRequest, *, model: str
    ) -> AsyncIterator[ChatCompletionChunk]:
        payload = build_payload(request, model=model, streaming=True)
        try:
            response = await self._client.send(
                self._request(payload, streaming=True),
                stream=True,
                auth=None,
                follow_redirects=False,
            )
            try:
                if response.status_code != 200:
                    raise _http_error(self._provider, response)
                finished = False
                done = False
                async for data in _sse_data(response, self._provider):
                    if data == "[DONE]":
                        done = True
                        break
                    try:
                        chunk = normalize_chunk(json.loads(data))
                    except (ValueError, TypeError, KeyError, IndexError):
                        raise ProviderProtocolError(self._provider) from None
                    if chunk.choices:
                        if finished:
                            raise ProviderProtocolError(self._provider)
                        if chunk.choices[0].finish_reason is not None:
                            finished = True
                    yield chunk
                if not done or not finished:
                    raise ProviderProtocolError(self._provider)
            finally:
                await response.aclose()
        except httpx.TimeoutException:
            raise ProviderTimeoutError(self._provider) from None
        except (httpx.RemoteProtocolError, httpx.DecodingError):
            raise ProviderProtocolError(self._provider) from None
        except httpx.TransportError:
            raise ProviderConnectionError(self._provider) from None
