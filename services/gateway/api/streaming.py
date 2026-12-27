"""Gateway SSE framing and deterministic ownership of one provider stream."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator

import anyio
from fastapi import Request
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
from services.gateway.routing.executor import (
    ExecutionAccountingError,
    ExecutionDeadlineError,
    ExecutionUnavailableError,
)

STREAM_STATE_KEY = "_tomato_owned_stream_response"
_logger = logging.getLogger("tomato.gateway")
_CLEANUP_TIMEOUT_SECONDS = 5.0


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
    if isinstance(exc, ExecutionAccountingError):
        code, message = "accounting_unavailable", "Provider attempt accounting unavailable."
    elif isinstance(exc, ProviderError):
        code, message = exc.code, exc.safe_message
    elif isinstance(exc, ExecutionDeadlineError):
        code, message = "execution_deadline", "Overall execution deadline expired."
    elif isinstance(exc, ExecutionUnavailableError):
        code, message = "no_eligible_provider", "No eligible provider is available."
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
        self._close_task: asyncio.Task[None] | None = None
        self._close_complete = False
        self._trace_outcome: str | None = None
        super().__init__(
            self._events(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    async def aclose(self) -> None:
        if self._close_complete:
            return
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._upstream.aclose())
        close_task = self._close_task
        deadline = asyncio.get_running_loop().time() + _CLEANUP_TIMEOUT_SECONDS
        interrupted = False
        timed_out = False
        # AnyIO shields cancellation scopes; asyncio.shield keeps a direct
        # task.cancel() from cancelling the one shared upstream close operation.
        with anyio.CancelScope(shield=True):
            while not close_task.done():
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    close_task.cancel()
                    timed_out = True
                    break
                try:
                    await asyncio.wait_for(asyncio.shield(close_task), remaining)
                except asyncio.CancelledError:
                    interrupted = True
                    asyncio.current_task().uncancel()
                except TimeoutError:
                    close_task.cancel()
                    timed_out = True
                    break
                except Exception:
                    self._close_complete = close_task.done()
                    raise
            if not close_task.done():
                # Cooperative async generators respond to cancellation here.
                # Keep the task joined before returning to the ASGI caller.
                try:
                    await asyncio.wait_for(close_task, _CLEANUP_TIMEOUT_SECONDS)
                except asyncio.CancelledError:
                    if not timed_out:
                        raise
        self._close_complete = close_task.done()
        if interrupted:
            if not close_task.cancelled() and close_task.exception() is not None:
                _logger.error("Streaming cleanup failed; internal_error")
            raise asyncio.CancelledError
        if timed_out:
            raise TimeoutError("upstream stream cleanup timed out")
        await close_task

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
            await self.aclose()
            self._trace_outcome = "complete"
            yield b"data: [DONE]\n\n"
        except Exception as exc:
            self._trace_outcome = "failed"
            yield _terminal_error(exc)
        finally:
            try:
                await self.aclose()
            except Exception:
                _logger.error("Streaming cleanup failed; internal_error")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except asyncio.CancelledError:
            self._trace_outcome = "cancelled"
            try:
                await self.aclose()
            except Exception:
                _logger.error("Streaming cleanup failed; internal_error")
            raise
        except BaseException:
            self._trace_outcome = "failed"
            try:
                await self.aclose()
            except Exception:
                _logger.error("Streaming cleanup failed; internal_error")
            raise
        else:
            if self._trace_outcome is None:
                self._trace_outcome = "disconnected"
            await self.aclose()


async def prepare_stream(
    service: ChatService,
    request: ChatCompletionRequest,
    *,
    team: AuthenticatedTeam,
    http_request: Request | None = None,
    execution_kwargs: dict | None = None,
) -> OwnedStreamingResponse:
    """Prefetch and validate the first event before any HTTP response start."""
    upstream = service.stream(request, team=team, **(execution_kwargs or {}))
    disconnect_task = None
    if http_request is not None:
        owner_task = asyncio.current_task()

        async def watch_disconnect() -> None:
            # The request body is fully parsed before this route runs. Starlette's
            # response-side receive listener has not started yet.
            while True:
                event = await http_request.receive()
                if event["type"] == "http.disconnect":
                    owner_task.cancel()
                    return

        disconnect_task = asyncio.create_task(watch_disconnect(), name="tomato-prefetch-disconnect")
    try:
        try:
            first = await anext(upstream)
        except StopAsyncIteration:
            raise ProviderProtocolError("gateway") from None
        first_event = _frame(first)
        first_finished = bool(first.choices and first.choices[0].finish_reason is not None)
        return OwnedStreamingResponse(upstream, first_event, first_finished)
    except BaseException:
        try:
            await upstream.aclose()
        except Exception:
            _logger.error("Streaming cleanup failed; internal_error")
        raise
    finally:
        if disconnect_task is not None:
            disconnect_task.cancel()
            with anyio.CancelScope(shield=True):
                try:
                    await disconnect_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    _logger.error("Streaming disconnect watcher failed; internal_error")
