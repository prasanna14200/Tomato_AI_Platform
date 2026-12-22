"""Gemini's OpenAI-compatible chat-completions transport.

This adapter is exercised with mocked HTTPX responses. No model capability has
been verified against a live Gemini account.
"""

import json
import math
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from types import MappingProxyType
from typing import Any

import httpx
from pydantic import SecretStr

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)

from .base import ModelCapabilities, ProviderAdapter
from .errors import (
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)

GEMINI_CHAT_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"
_TIMEOUT = httpx.Timeout(15.0, connect=5.0)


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


def _completion(data: Any) -> ChatCompletionResponse:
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


def _chunk(data: Any) -> ChatCompletionChunk:
    result = _fields(data, "id", "object", "created", "model", "choices", "usage")
    choices = result.get("choices")
    if not isinstance(choices, list):
        raise ValueError("missing choices")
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


def _http_error(response: httpx.Response) -> Exception:
    status = response.status_code
    if status == 429:
        return ProviderRateLimitError(
            "gemini",
            http_status=status,
            retry_after_seconds=_retry_after(response.headers.get("retry-after")),
        )
    if status in (401, 403):
        return ProviderAuthenticationError("gemini", http_status=status)
    if 500 <= status <= 599:
        return ProviderServerError("gemini", http_status=status)
    if 400 <= status <= 499:
        return ProviderInvalidRequestError("gemini", http_status=status)
    return ProviderProtocolError("gemini", http_status=status)


class GeminiAdapter(ProviderAdapter):
    """One configured Gemini account and an application-owned HTTPX client.

    Inject a dedicated AsyncClient without team credentials in its default
    headers. The application closes the client during shutdown; this adapter
    never closes it or makes network calls in its constructor.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        model_capabilities: Mapping[str, ModelCapabilities],
    ) -> None:
        if not isinstance(client, httpx.AsyncClient):
            raise TypeError("client must be an HTTPX AsyncClient")
        if not isinstance(api_key, SecretStr) or not api_key.get_secret_value():
            raise ValueError("api_key must be a nonempty SecretStr")
        if not model_capabilities or any(
            not isinstance(model, str)
            or not model.strip()
            or not isinstance(caps, ModelCapabilities)
            for model, caps in model_capabilities.items()
        ):
            raise ValueError("explicit model capabilities are required")
        self._client = client
        self._api_key = api_key
        self._model_capabilities = MappingProxyType(dict(model_capabilities))

    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self) -> Mapping[str, ModelCapabilities]:
        return self._model_capabilities

    def _payload(
        self, request: ChatCompletionRequest, *, model: str, streaming: bool
    ) -> dict[str, Any]:
        payload = request.model_dump(
            mode="json", by_alias=True, exclude_unset=True, exclude_none=True
        )
        for original, serialized in zip(request.messages, payload["messages"], strict=True):
            if original.role == "assistant" and original.content is None and original.tool_calls:
                serialized["content"] = None
        payload["model"] = model
        payload["stream"] = streaming
        return payload

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._api_key.get_secret_value()}"}

    def _request(self, payload: dict[str, Any], *, streaming: bool) -> httpx.Request:
        headers = self._headers()
        if streaming:
            headers["Accept"] = "text/event-stream"
        # A direct Request avoids inheriting client default headers, cookies, or
        # team credentials. Explicit auth=None on send also disables client auth.
        return httpx.Request(
            "POST",
            GEMINI_CHAT_URL,
            json=payload,
            headers=headers,
            extensions={"timeout": _TIMEOUT.as_dict()},
        )

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        if request.stream or request.stream_options is not None:
            raise ProviderInvalidRequestError(self.name)
        self.validate_capabilities(request, model=model)
        payload = self._payload(request, model=model, streaming=False)
        try:
            response = await self._client.send(
                self._request(payload, streaming=False), auth=None, follow_redirects=False
            )
        except httpx.TimeoutException:
            raise ProviderTimeoutError(self.name) from None
        except httpx.RemoteProtocolError:
            raise ProviderProtocolError(self.name) from None
        except httpx.TransportError:
            raise ProviderConnectionError(self.name) from None
        if response.status_code != 200:
            raise _http_error(response)
        try:
            return _completion(response.json())
        except (ValueError, TypeError, KeyError, IndexError):
            raise ProviderProtocolError(self.name) from None

    async def stream(
        self, request: ChatCompletionRequest, *, model: str
    ) -> AsyncIterator[ChatCompletionChunk]:
        effective = request.model_copy(update={"stream": True})
        self.validate_capabilities(effective, model=model)
        payload = self._payload(effective, model=model, streaming=True)
        try:
            response = await self._client.send(
                self._request(payload, streaming=True),
                stream=True,
                auth=None,
                follow_redirects=False,
            )
            try:
                if response.status_code != 200:
                    raise _http_error(response)
                data_lines: list[str] = []
                finished = False
                done = False
                async for line in response.aiter_lines():
                    if line == "":
                        if not data_lines:
                            continue
                        data = "\n".join(data_lines)
                        data_lines.clear()
                        if data == "[DONE]":
                            done = True
                            break
                        try:
                            chunk = _chunk(json.loads(data))
                        except (ValueError, TypeError, KeyError, IndexError):
                            raise ProviderProtocolError(self.name) from None
                        if any(choice.finish_reason is not None for choice in chunk.choices):
                            finished = True
                        yield chunk
                    elif line.startswith("data:"):
                        value = line[5:]
                        data_lines.append(value[1:] if value.startswith(" ") else value)
                    elif line.startswith(":"):
                        continue
                if not done or not finished or data_lines:
                    raise ProviderProtocolError(self.name)
            finally:
                await response.aclose()
        except httpx.TimeoutException:
            raise ProviderTimeoutError(self.name) from None
        except httpx.RemoteProtocolError:
            raise ProviderProtocolError(self.name) from None
        except httpx.TransportError:
            raise ProviderConnectionError(self.name) from None
