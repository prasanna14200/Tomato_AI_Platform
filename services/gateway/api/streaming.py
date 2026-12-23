"""Gateway SSE framing and deterministic ownership of one provider stream."""

import json
import logging
from collections.abc import AsyncIterator

from fastapi.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ErrorDetail,
    ErrorResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.service import ChatService
from services.gateway.providers.errors import ProviderError, ProviderProtocolError

STREAM_STATE_KEY = "_tomato_owned_stream_response"
_logger = logging.getLogger("tomato.gateway")


def _frame(chunk: ChatCompletionChunk) -> bytes:
    """Revalidate adapter output and emit one alias-aware UTF-8 SSE data event."""
    try:
        if not isinstance(chunk, ChatCompletionChunk):
            raise ValueError("adapter returned a non-chunk")
        data = chunk.model_dump(mode="json", by_alias=True, exclude_unset=True)
        ChatCompletionChunk.model_validate(data)
        encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except Exception:
        raise ProviderProtocolError("gateway") from None
    return b"data: " + encoded + b"\n\n"


def _terminal_error(exc: Exception) -> bytes:
    if isinstance(exc, ProviderError):
        code, message = exc.code, exc.safe_message
    else:
        code, message = "internal_error", "Internal server error."
    _logger.error("Streaming request failed; %s", code)
    envelope = ErrorResponse(error=ErrorDetail(message=message, type="stream_error", code=code))
    return b"event: error\ndata: " + envelope.model_dump_json().encode("utf-8") + b"\n\n"


class OwnedStreamingResponse(StreamingResponse):
    """Close the upstream on completion, ASGI abort, or explicit abandonment."""

    def __init__(
        self, upstream: AsyncIterator[ChatCompletionChunk], first_event: bytes, first_finished: bool
    ) -> None:
        self._upstream = upstream
        self._first_event = first_event
        self._first_finished = first_finished
        self._closed = False
        super().__init__(
            self._events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            await self._upstream.aclose()

    async def _events(self) -> AsyncIterator[bytes]:
        try:
            yield self._first_event
            finished = self._first_finished
            async for chunk in self._upstream:
                event = _frame(chunk)
                if chunk.choices:
                    if finished:
                        raise ProviderProtocolError("gateway")
                    if chunk.choices[0].finish_reason is not None:
                        finished = True
                yield event
            if not finished:
                raise ProviderProtocolError("gateway")
            yield b"data: [DONE]\n\n"
        except Exception as exc:
            yield _terminal_error(exc)
        finally:
            await self.aclose()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self.aclose()


async def prepare_stream(
    service: ChatService, request: ChatCompletionRequest, *, team: AuthenticatedTeam
) -> OwnedStreamingResponse:
    """Prefetch and validate the first event before any HTTP response start."""
    upstream = service.stream(request, team=team)
    try:
        try:
            first = await anext(upstream)
        except StopAsyncIteration:
            raise ProviderProtocolError("gateway") from None
        first_event = _frame(first)
        first_finished = bool(first.choices and first.choices[0].finish_reason is not None)
        return OwnedStreamingResponse(upstream, first_event, first_finished)
    except BaseException:
        await upstream.aclose()
        raise
