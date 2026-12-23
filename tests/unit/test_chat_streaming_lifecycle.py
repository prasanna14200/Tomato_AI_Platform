"""Direct ASGI tests for stream ownership, backpressure, and disconnection."""

import asyncio
import logging

import httpx
import pytest
from starlette.requests import Request
from test_chat_streaming import MARKER, body, chunk, key_for, setup_app

from services.gateway.api import streaming
from services.gateway.api.chat import create_chat_completion
from services.gateway.api.schemas import ChatCompletionRequest


def asgi_scope(key):
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/v1/chat/completions",
        "raw_path": b"/v1/chat/completions",
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"content-type", b"application/json"),
            (b"authorization", f"Bearer {key}".encode()),
        ],
        "server": ("test", 80),
        "client": ("test", 123),
    }


def asgi_io(payload, *, on_send=None):
    messages = []
    received = False

    async def receive():
        nonlocal received
        if not received:
            received = True
            return {"type": "http.request", "body": payload, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if on_send is not None:
            await on_send(message)

    return receive, send, messages


def starts(messages):
    return [message for message in messages if message["type"] == "http.response.start"]


@pytest.mark.asyncio
async def test_first_chunk_reaches_send_before_later_upstream_is_released():
    app, gemini, _ = await setup_app()
    release = asyncio.Event()
    first_sent = asyncio.Event()
    closed = asyncio.Event()

    async def controlled(request, *, model):
        gemini.calls.append((request, model))
        try:
            yield chunk(model, delta={"content": "first"})
            await release.wait()
            yield chunk(model, delta={"content": "second"}, finish="stop")
        finally:
            gemini.closed += 1
            closed.set()

    gemini.stream = controlled

    async def on_send(message):
        if message["type"] == "http.response.body" and b"first" in message.get("body", b""):
            first_sent.set()

    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        receive, send, messages = asgi_io(
            b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}',
            on_send=on_send,
        )
        task = asyncio.create_task(app(asgi_scope(key), receive, send))
        try:
            await asyncio.wait_for(first_sent.wait(), 2)
            assert not closed.is_set()
            assert not task.done()
            assert len([m for m in messages if m["type"] == "http.response.body"]) == 1
        finally:
            release.set()
        await asyncio.wait_for(task, 2)
        assert closed.is_set()
        assert not app.state.http_client.is_closed
    assert len(gemini.calls) == 1
    assert len(starts(messages)) == 1 and starts(messages)[0]["status"] == 200
    assert sum(b"[DONE]" in m.get("body", b"") for m in messages) == 1


@pytest.mark.asyncio
async def test_disconnect_and_downstream_send_failure_close_upstream_without_second_start(caplog):
    app, gemini, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        for failure in (OSError("disconnected"), RuntimeError(MARKER)):

            async def fail_send(message, error=failure):
                if message["type"] == "http.response.body":
                    raise error

            receive, send, messages = asgi_io(
                b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}',
                on_send=fail_send,
            )
            with caplog.at_level(logging.ERROR):
                await app(asgi_scope(key), receive, send)
            assert len(starts(messages)) == 1
            assert all(b"[DONE]" not in m.get("body", b"") for m in messages)
            assert not app.state.http_client.is_closed
        assert gemini.closed == 2
    assert MARKER not in caplog.text


@pytest.mark.asyncio
async def test_prefetch_cancellation_closes_upstream_and_propagates():
    app, gemini, _ = await setup_app()
    entered = asyncio.Event()
    closed = asyncio.Event()

    async def blocked(request, *, model):
        gemini.calls.append((request, model))
        try:
            entered.set()
            await asyncio.Event().wait()
            yield chunk(model, delta={"content": "unreachable"})
        finally:
            gemini.closed += 1
            closed.set()

    gemini.stream = blocked
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        receive, send, messages = asgi_io(
            b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}'
        )
        task = asyncio.create_task(app(asgi_scope(key), receive, send))
        await asyncio.wait_for(entered.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set() and gemini.closed == 1
        assert starts(messages) == []
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_midstream_cancellation_closes_upstream_without_terminal_event():
    app, gemini, _ = await setup_app()
    first_sent = asyncio.Event()
    closed = asyncio.Event()

    async def blocked_after_first(request, *, model):
        gemini.calls.append((request, model))
        try:
            yield chunk(model, delta={"content": "first"})
            await asyncio.Event().wait()
            yield chunk(model, delta={"content": "unreachable"})
        finally:
            gemini.closed += 1
            closed.set()

    gemini.stream = blocked_after_first

    async def on_send(message):
        if message["type"] == "http.response.body" and b"first" in message.get("body", b""):
            first_sent.set()

    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        receive, send, messages = asgi_io(
            b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}',
            on_send=on_send,
        )
        task = asyncio.create_task(app(asgi_scope(key), receive, send))
        await asyncio.wait_for(first_sent.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set() and gemini.closed == 1
        assert len(starts(messages)) == 1
        assert all(b"[DONE]" not in m.get("body", b"") for m in messages)
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_receive_side_client_disconnect_stops_upstream_consumption():
    app, gemini, _ = await setup_app()
    first_sent = asyncio.Event()
    disconnect = asyncio.Event()
    closed = asyncio.Event()
    received = False
    messages = []

    async def controlled(request, *, model):
        gemini.calls.append((request, model))
        try:
            yield chunk(model, delta={"content": "first"})
            await asyncio.Event().wait()
            yield chunk(model, delta={"content": "unreachable"})
        finally:
            gemini.closed += 1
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
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body" and b"first" in message.get("body", b""):
            first_sent.set()

    gemini.stream = controlled
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        scope["asgi"]["spec_version"] = "2.0"
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(first_sent.wait(), 2)
        disconnect.set()
        await asyncio.wait_for(task, 2)
        assert closed.is_set() and gemini.closed == 1
        assert len(starts(messages)) == 1
        assert all(b"[DONE]" not in m.get("body", b"") for m in messages)
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_response_start_send_failure_closes_prefetched_upstream():
    app, gemini, _ = await setup_app()

    async def fail_on_start(message):
        if message["type"] == "http.response.start":
            raise OSError("synthetic disconnect")

    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        receive, send, messages = asgi_io(
            b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}',
            on_send=fail_on_start,
        )
        await app(asgi_scope(key), receive, send)
        assert len(starts(messages)) == 1
        assert gemini.closed == 1
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_midstream_unexpected_error_has_one_response_start_and_safe_log(caplog):
    app, gemini, _ = await setup_app()
    gemini.failure = RuntimeError(MARKER)
    gemini.fail_after = 1
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        receive, send, messages = asgi_io(
            b'{"model":"auto","messages":[{"role":"user","content":"Hi"}],"stream":true}'
        )
        with caplog.at_level(logging.ERROR):
            await app(asgi_scope(key), receive, send)
        bodies = b"".join(m.get("body", b"") for m in messages)
        assert len(starts(messages)) == 1 and starts(messages)[0]["status"] == 200
        assert b"event: error\n" in bodies and b"[DONE]" not in bodies
        assert MARKER.encode() not in bodies and MARKER not in caplog.text
        assert gemini.closed == 1 and not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_response_abandonment_and_early_body_close_release_upstream():
    app, gemini, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        team = await app.state.auth_service.authenticate(key)
        request = ChatCompletionRequest.model_validate(body())
        response = await streaming.prepare_stream(app.state.chat_service, request, team=team)
        assert gemini.closed == 0
        await response.aclose()  # Response body was never entered.
        assert gemini.closed == 1

        response = await streaming.prepare_stream(app.state.chat_service, request, team=team)
        first = await anext(response.body_iterator)
        assert first.startswith(b"data: ")
        await response.body_iterator.aclose()
        assert gemini.closed == 2
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_response_construction_failure_closes_prefetched_stream(monkeypatch):
    app, gemini, _ = await setup_app()

    def fail_construction(*_args):
        raise RuntimeError(MARKER)

    monkeypatch.setattr(streaming, "OwnedStreamingResponse", fail_construction)
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        team = await app.state.auth_service.authenticate(key)
        request = ChatCompletionRequest.model_validate(body())
        with pytest.raises(RuntimeError, match=MARKER):
            await streaming.prepare_stream(app.state.chat_service, request, team=team)
        assert gemini.closed == 1


@pytest.mark.asyncio
async def test_response_ownership_transfer_failure_closes_prefetched_stream():
    class RejectState(dict):
        def __setitem__(self, _key, _value):
            raise RuntimeError(MARKER)

    app, gemini, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        team = await app.state.auth_service.authenticate(key)
        request = ChatCompletionRequest.model_validate(body())
        http_request = Request({"type": "http", "state": RejectState()})
        with pytest.raises(RuntimeError, match=MARKER):
            await create_chat_completion(request, team, app.state.chat_service, http_request)
        assert gemini.closed == 1


@pytest.mark.asyncio
async def test_concurrent_streams_have_independent_models_and_state():
    app, gemini, groq = await setup_app()
    async with app.router.lifespan_context(app):
        _, key_a = await key_for(app, "team_a")
        _, key_b = await key_for(app, "team_b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            first, second = await asyncio.gather(
                client.post(
                    "/v1/chat/completions",
                    json=body("auto"),
                    headers={"Authorization": f"Bearer {key_a}"},
                ),
                client.post(
                    "/v1/chat/completions",
                    json=body("auto"),
                    headers={"Authorization": f"Bearer {key_b}"},
                ),
            )
        assert first.status_code == second.status_code == 200
        assert b"gemini-model" in first.content and b"groq-model" in second.content
        assert gemini.closed == groq.closed == 1
        assert not app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_outer_cleanup_failure_does_not_leak_raw_exception_to_logs(caplog):
    app, _, _ = await setup_app()

    class FailingCloser:
        async def aclose(self):
            raise RuntimeError(MARKER)

    @app.get("/cleanup-test")
    async def cleanup_test(request: Request):
        request.scope.setdefault("state", {})[streaming.STREAM_STATE_KEY] = FailingCloser()
        return {"ok": True}

    async with app.router.lifespan_context(app):
        with caplog.at_level(logging.ERROR):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.get("/cleanup-test")
    assert result.status_code == 200 and result.json() == {"ok": True}
    assert MARKER not in caplog.text
    assert "Streaming cleanup failed; internal_error" in caplog.text
