"""Deterministic cleanup cancellation and failure regressions."""

import asyncio

import anyio
import pytest
from test_chat_streaming import chunk, key_for, setup_app
from test_chat_streaming_lifecycle import asgi_scope, starts

from services.gateway.api import streaming
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.api.streaming import OwnedStreamingResponse, prepare_stream
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.providers.errors import ProviderProtocolError, ProviderTimeoutError


class SuspendedCloser:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.completed = asyncio.Event()
        self.attempts = 0

    async def aclose(self):
        self.attempts += 1
        self.entered.set()
        await self.release.wait()
        self.completed.set()


@pytest.mark.asyncio
async def test_asyncio_cancellation_during_close_does_not_mark_cleanup_complete():
    upstream = SuspendedCloser()
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)
    closing = asyncio.create_task(response.aclose())
    await asyncio.wait_for(upstream.entered.wait(), 2)
    closing.cancel()
    upstream.release.set()
    with pytest.raises(asyncio.CancelledError):
        await closing
    await response.aclose()
    assert upstream.completed.is_set()
    assert upstream.attempts == 1


@pytest.mark.asyncio
async def test_anyio_cancellation_during_close_does_not_mark_cleanup_complete():
    upstream = SuspendedCloser()
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)

    async def cancel_when_entered(scope):
        await upstream.entered.wait()
        scope.cancel()
        upstream.release.set()

    async with anyio.create_task_group() as group:
        with anyio.CancelScope() as scope:
            group.start_soon(cancel_when_entered, scope)
            await response.aclose()
    await response.aclose()
    assert upstream.completed.is_set()
    assert upstream.attempts == 1


@pytest.mark.asyncio
async def test_concurrent_close_waits_on_one_upstream_operation():
    upstream = SuspendedCloser()
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)
    first = asyncio.create_task(response.aclose())
    await asyncio.wait_for(upstream.entered.wait(), 2)
    second = asyncio.create_task(response.aclose())
    upstream.release.set()
    await asyncio.gather(first, second)
    assert upstream.completed.is_set() and upstream.attempts == 1
    assert response._close_complete


@pytest.mark.asyncio
async def test_cooperative_cleanup_timeout_cancels_and_joins_task(monkeypatch):
    upstream = SuspendedCloser()
    monkeypatch.setattr(streaming, "_CLEANUP_TIMEOUT_SECONDS", 0.02)
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)
    with pytest.raises(TimeoutError):
        await response.aclose()
    assert response._close_task.done()
    assert response._close_task.cancelled()
    assert not upstream.completed.is_set()


@pytest.mark.asyncio
async def test_cancellation_remains_original_when_cleanup_raises(caplog):
    class FailingSuspendedCloser(SuspendedCloser):
        async def aclose(self):
            self.entered.set()
            await self.release.wait()
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    upstream = FailingSuspendedCloser()
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)
    closing = asyncio.create_task(response.aclose())
    await asyncio.wait_for(upstream.entered.wait(), 2)
    closing.cancel()
    upstream.release.set()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert response._close_task.done()
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text


@pytest.mark.asyncio
async def test_failed_close_is_completed_once_and_not_reentered():
    class FailingCloser:
        attempts = 0

        async def aclose(self):
            self.attempts += 1
            raise RuntimeError("synthetic-close-failure")

    upstream = FailingCloser()
    response = OwnedStreamingResponse(upstream, b"data: {}\n\n", True)
    with pytest.raises(RuntimeError, match="synthetic-close-failure"):
        await response.aclose()
    assert response._close_complete
    await response.aclose()
    assert upstream.attempts == 1


@pytest.mark.asyncio
async def test_prefetch_cleanup_failure_does_not_mask_protocol_error(caplog):
    class InvalidFirst:
        async def __anext__(self):
            return object()

        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    class StubService:
        def stream(self, request, *, team):
            return InvalidFirst()

    request = ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "Hi"}], "stream": True}
    )
    team = AuthenticatedTeam(team_id="team_a", team_name="Team A", key_id="key_a")
    with pytest.raises(ProviderProtocolError):
        await prepare_stream(StubService(), request, team=team)
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text


@pytest.mark.asyncio
async def test_prefetch_cleanup_failure_does_not_mask_cancellation(caplog):
    entered = asyncio.Event()

    class BlockedFirst:
        async def __anext__(self):
            entered.set()
            await asyncio.Event().wait()

        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    class StubService:
        def stream(self, request, *, team):
            return BlockedFirst()

    request = ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "Hi"}], "stream": True}
    )
    team = AuthenticatedTeam(team_id="team_a", team_name="Team A", key_id="key_a")
    task = asyncio.create_task(prepare_stream(StubService(), request, team=team))
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text


@pytest.mark.asyncio
async def test_chat_service_cleanup_failure_preserves_provider_error(caplog):
    class FailingIterator:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise ProviderTimeoutError("gemini")

        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    app, gemini, _ = await setup_app()
    gemini.stream = lambda request, *, model: FailingIterator()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        team = await app.state.auth_service.authenticate(key)
        request = ChatCompletionRequest.model_validate(
            {"model": "auto", "messages": [{"role": "user", "content": "Hi"}], "stream": True}
        )
        with pytest.raises(ProviderTimeoutError):
            await anext(app.state.chat_service.stream(request, team=team))
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text


@pytest.mark.asyncio
async def test_response_cleanup_failure_does_not_mask_provider_or_send_failure(caplog):
    class FailingIterator:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise ProviderProtocolError("gemini")

        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    response = OwnedStreamingResponse(FailingIterator(), b"data: {}\n\n", False)
    assert await anext(response.body_iterator) == b"data: {}\n\n"
    terminal = await anext(response.body_iterator)
    assert b"event: error" in terminal and b"provider_protocol_error" in terminal
    with pytest.raises(StopAsyncIteration):
        await anext(response.body_iterator)
    assert b"[DONE]" not in terminal
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text

    class FailingCloseOnly:
        async def aclose(self):
            raise RuntimeError("synthetic-sensitive-cleanup-marker")

    response = OwnedStreamingResponse(FailingCloseOnly(), b"data: {}\n\n", True)

    async def receive():
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.body":
            raise RuntimeError("original-send-failure")

    with pytest.raises(RuntimeError, match="original-send-failure"):
        await response(asgi_scope("unused"), receive, send)
    assert "synthetic-sensitive-cleanup-marker" not in caplog.text


@pytest.mark.asyncio
async def test_disconnect_during_prefetch_stops_upstream_without_releasing_first_chunk():
    app, gemini, _ = await setup_app()
    entered = asyncio.Event()
    disconnected = asyncio.Event()
    closed = asyncio.Event()
    received = False
    messages = []

    async def blocked(request, *, model):
        gemini.calls.append((request, model))
        try:
            entered.set()
            await asyncio.Event().wait()
            yield chunk(model, delta={"content": "unreachable"}, finish="stop")
        finally:
            closed.set()

    async def receive():
        nonlocal received
        if not received:
            received = True
            return {
                "type": "http.request",
                "body": (
                    b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}'
                ),
                "more_body": False,
            }
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    gemini.stream = blocked
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        scope["asgi"]["spec_version"] = "2.0"
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(entered.wait(), 2)
        disconnected.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert closed.is_set()
        assert starts(messages) == []
        assert not app.state.http_client.is_closed
        assert not any(
            task.get_name() == "tomato-prefetch-disconnect" for task in asyncio.all_tasks()
        )
