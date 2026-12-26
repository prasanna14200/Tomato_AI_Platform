"""Server-owned request identity and ASGI lifetime regressions."""

import asyncio
from dataclasses import FrozenInstanceError
from uuid import UUID

import httpx
import pytest
from starlette.requests import Request
from test_chat_streaming import chunk, key_for, setup_app
from test_chat_streaming_lifecycle import asgi_scope

from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.observability import correlation as correlation_module
from services.gateway.observability.correlation import (
    CORRELATION_STATE_KEY,
    CorrelationError,
    RequestCorrelation,
    RequestId,
    TraceId,
    bind_authenticated_team,
    current_correlation,
    enter_correlation,
    exit_correlation,
)
from services.gateway.providers.errors import ProviderProtocolError


def _team(team_id="team_a"):
    return AuthenticatedTeam(team_id, "Synthetic team", "key_1")


@pytest.mark.parametrize("identity", [RequestId, TraceId])
def test_generated_identity_is_canonical_uuid4(identity):
    value = identity.new()
    assert type(value.value) is str
    assert len(value.value) == 32
    assert value.value == value.value.lower()
    assert UUID(hex=value.value).version == 4
    assert identity(value.value) == value


@pytest.mark.parametrize("identity", [RequestId, TraceId])
@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        4,
        b"0" * 32,
        "0" * 32,
        "A" * 32,
        "0" * 33,
        "not-a-uuid",
        "12345678-1234-4234-8234-123456789abc",
        "12345678123452348123456789abcdef",  # RFC variant, wrong version
        "12345678123442340123456789abcdef",  # Version nibble 4, wrong variant
    ],
)
def test_malformed_identity_fails_with_fixed_error(identity, value):
    with pytest.raises(CorrelationError, match="^invalid request correlation$"):
        identity(value)


def test_context_is_immutable_unbound_and_rejects_cross_team_binding():
    first = RequestCorrelation.new()
    second = RequestCorrelation.new()
    assert first is not second
    assert first.team_id is None and second.team_id is None
    with pytest.raises(FrozenInstanceError):
        first.team_id = "team_a"
    with pytest.raises(TypeError):
        RequestCorrelation(first.request_id, first.trace_id, team_id="team_a")
    with pytest.raises(CorrelationError):
        first.bind("team_a")
    bound = first.bind(_team())
    assert bound is not first
    assert first.team_id is None
    assert bound.team_id == "team_a"
    assert bound.request_id is first.request_id and bound.trace_id is first.trace_id
    assert bound.bind(_team()) is bound
    with pytest.raises(CorrelationError):
        bound.bind(_team("team_b"))


def test_nested_scope_context_restores_previous_state_and_cleans_scope():
    assert current_correlation() is None
    outer = {"type": "http"}
    outer_token = enter_correlation(outer)
    first = current_correlation()
    try:
        assert outer["state"][CORRELATION_STATE_KEY] is first
        inner = {"type": "http"}
        inner_token = enter_correlation(inner)
        try:
            assert current_correlation() is not first
            assert current_correlation().team_id is None
        finally:
            exit_correlation(inner, inner_token)
        assert current_correlation() is first
        assert CORRELATION_STATE_KEY not in inner["state"]
        bound = bind_authenticated_team(outer, _team())
        assert current_correlation() is bound
        assert outer["state"][CORRELATION_STATE_KEY] is bound
        with pytest.raises(CorrelationError):
            bind_authenticated_team(outer, _team("team_b"))
        assert outer["state"][CORRELATION_STATE_KEY] is bound
    finally:
        exit_correlation(outer, outer_token)
    assert current_correlation() is None
    assert CORRELATION_STATE_KEY not in outer["state"]


def test_duplicate_or_malformed_scope_identity_fails_without_replacing_it():
    scope = {"type": "http"}
    token = enter_correlation(scope)
    original = current_correlation()
    try:
        with pytest.raises(CorrelationError):
            enter_correlation(scope)
        assert scope["state"][CORRELATION_STATE_KEY] is original
        assert current_correlation() is original
    finally:
        exit_correlation(scope, token)
    with pytest.raises(CorrelationError):
        enter_correlation({"type": "http", "state": "invalid"})
    replacement_token = enter_correlation(scope)
    try:
        assert current_correlation() is not original
    finally:
        exit_correlation(scope, replacement_token)


def test_mismatched_cleanup_token_cannot_clear_another_scope():
    outer = {"type": "http"}
    outer_token = enter_correlation(outer)
    inner = {"type": "http"}
    inner_token = enter_correlation(inner)
    try:
        with pytest.raises(CorrelationError):
            exit_correlation(inner, outer_token)
        assert inner["state"][CORRELATION_STATE_KEY] is current_correlation()
    finally:
        exit_correlation(inner, inner_token)
        exit_correlation(outer, outer_token)
    assert current_correlation() is None


def test_failed_context_installation_does_not_leave_partial_scope_state(monkeypatch):
    class FailingContextVar:
        def set(self, _value):
            raise RuntimeError("synthetic-contextvar-failure")

    monkeypatch.setattr(correlation_module, "_CURRENT", FailingContextVar())
    scope = {"type": "http"}
    with pytest.raises(RuntimeError, match="synthetic-contextvar-failure"):
        enter_correlation(scope)
    assert CORRELATION_STATE_KEY not in scope["state"]


def test_failed_team_binding_does_not_publish_partial_scope_state(monkeypatch):
    scope = {"type": "http"}
    token = enter_correlation(scope)
    unbound = current_correlation()
    actual = correlation_module._CURRENT

    class FailingSetter:
        def get(self):
            return actual.get()

        def set(self, _value):
            raise RuntimeError("synthetic-contextvar-bind-failure")

    monkeypatch.setattr(correlation_module, "_CURRENT", FailingSetter())
    try:
        with pytest.raises(RuntimeError, match="synthetic-contextvar-bind-failure"):
            bind_authenticated_team(scope, _team())
        assert scope["state"][CORRELATION_STATE_KEY] is unbound
        assert current_correlation() is unbound
    finally:
        monkeypatch.setattr(correlation_module, "_CURRENT", actual)
        exit_correlation(scope, token)


@pytest.mark.asyncio
async def test_gateway_missing_correlation_cannot_silently_use_standalone_auth_path():
    app, _, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        scope["app"] = app
        scope["_tomato_correlation_required"] = True
        with pytest.raises(CorrelationError):
            await get_authenticated_team(Request(scope), app.state.auth_service)
        scope["_tomato_correlation_required"] = False
        with pytest.raises(CorrelationError):
            await get_authenticated_team(Request(scope), app.state.auth_service)


@pytest.mark.asyncio
async def test_ingress_identity_creation_failure_returns_sanitized_500(monkeypatch, caplog):
    app, _, _ = await setup_app()

    def broken_uuid4():
        raise RuntimeError("synthetic-sensitive-correlation-marker")

    monkeypatch.setattr(correlation_module, "uuid4", broken_uuid4)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                json={"model": "auto", "messages": [{"role": "user", "content": "Hi"}]},
            )
    assert result.status_code == 500
    assert "synthetic-sensitive-correlation-marker" not in result.text
    assert "synthetic-sensitive-correlation-marker" not in caplog.text
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_send_failure_with_corrupted_scope_cannot_leave_task_context_bound():
    app, gemini, _ = await setup_app()

    async def complete(_request, *, model):
        return _response(model)

    gemini.complete = complete
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {
                    "type": "http.request",
                    "body": b'{"model":"auto","messages":[{"role":"user","content":"Hi"}]}',
                    "more_body": False,
                }
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                scope["_tomato_correlation_owner_token"] = object()
                raise RuntimeError("synthetic-send-failure")

        await app(scope, receive, send)
    assert current_correlation() is None
    assert CORRELATION_STATE_KEY not in scope["state"]


@pytest.mark.asyncio
async def test_concurrent_contexts_survive_suspension_without_cross_request_leak():
    ready = asyncio.Event()
    both = asyncio.Event()
    seen = []

    async def run(team_id):
        scope = {"type": "http"}
        token = enter_correlation(scope)
        try:
            before = bind_authenticated_team(scope, _team(team_id))
            seen.append(before)
            if len(seen) == 2:
                both.set()
            ready.set()
            await asyncio.wait_for(both.wait(), 1)
            assert current_correlation() is before
            assert scope["state"][CORRELATION_STATE_KEY] is before
        finally:
            exit_correlation(scope, token)
        assert current_correlation() is None

    await asyncio.gather(run("team_a"), run("team_b"))
    assert ready.is_set()
    assert {item.team_id for item in seen} == {"team_a", "team_b"}
    assert seen[0] is not seen[1]


@pytest.mark.asyncio
async def test_child_tasks_inherit_snapshot_and_parent_reset_does_not_erase_it():
    scope = {"type": "http"}
    token = enter_correlation(scope)
    unbound = current_correlation()
    pre_auth_release = asyncio.Event()
    post_auth_release = asyncio.Event()

    async def child(release):
        await release.wait()
        return current_correlation()

    before_binding = asyncio.create_task(child(pre_auth_release))
    bound = bind_authenticated_team(scope, _team())
    after_binding = asyncio.create_task(child(post_auth_release))
    try:
        pre_auth_release.set()
        assert await asyncio.wait_for(before_binding, 1) is unbound
        assert current_correlation() is bound
    finally:
        exit_correlation(scope, token)
    assert current_correlation() is None
    post_auth_release.set()
    assert await asyncio.wait_for(after_binding, 1) is bound


@pytest.mark.asyncio
async def test_another_task_cannot_reset_owner_token_or_clear_scope():
    scope = {"type": "http"}
    token = enter_correlation(scope)
    owned = current_correlation()

    async def wrong_task():
        with pytest.raises(CorrelationError):
            exit_correlation(scope, token)
        assert current_correlation() is owned

    try:
        await asyncio.wait_for(asyncio.create_task(wrong_task()), 1)
        assert scope["state"][CORRELATION_STATE_KEY] is owned
    finally:
        exit_correlation(scope, token)
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_exception_and_cancellation_reset_request_context():
    async def run(raise_cancel):
        scope = {"type": "http"}
        token = enter_correlation(scope)
        try:
            bind_authenticated_team(scope, _team())
            await asyncio.sleep(0)
            if raise_cancel:
                raise asyncio.CancelledError
            raise RuntimeError("synthetic-sensitive-exception")
        finally:
            exit_correlation(scope, token)
            assert CORRELATION_STATE_KEY not in scope["state"]
            assert current_correlation() is None

    with pytest.raises(RuntimeError):
        await run(False)
    with pytest.raises(asyncio.CancelledError):
        await run(True)


def _response(model):
    return ChatCompletionResponse.model_validate(
        {
            "id": "synthetic",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop",
                }
            ],
        }
    )


@pytest.mark.asyncio
async def test_authenticated_json_and_stream_share_bound_identity_through_provider_lifetime():
    app, gemini, _ = await setup_app()
    observed = []

    async def complete(_request, *, model):
        observed.append(("json", current_correlation()))
        await asyncio.sleep(0)
        assert current_correlation() is observed[-1][1]
        return _response(model)

    async def stream(_request, *, model):
        observed.append(("stream-first", current_correlation()))
        yield chunk(model, delta={"content": "one"})
        observed.append(("stream-lazy", current_correlation()))
        yield chunk(model, delta={"content": "two"}, finish="stop")

    gemini.complete = complete
    gemini.stream = stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            headers = {
                "Authorization": f"Bearer {key}",
                "X-Request-ID": "untrusted-client-id",
                "X-Trace-ID": "untrusted-client-trace",
            }
            payload = {"model": "auto", "messages": [{"role": "user", "content": "Hi"}]}
            json_result = await client.post("/v1/chat/completions", headers=headers, json=payload)
            stream_result = await client.post(
                "/v1/chat/completions", headers=headers, json={**payload, "stream": True}
            )
    assert json_result.status_code == stream_result.status_code == 200
    assert b"[DONE]" in stream_result.content
    assert [label for label, _ in observed] == ["json", "stream-first", "stream-lazy"]
    json_context, first_stream, lazy_stream = (item for _, item in observed)
    assert json_context.team_id == first_stream.team_id == lazy_stream.team_id == "team_a"
    assert first_stream is lazy_stream
    assert json_context is not first_stream
    assert all(item.request_id.value != "untrusted-client-id" for _, item in observed)
    assert all(item.trace_id.value != "untrusted-client-trace" for _, item in observed)
    assert current_correlation() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("mode, expected_status", [("auth", 401), ("validation", 400)])
async def test_failed_auth_or_validation_keeps_internal_identity_unbound(mode, expected_status):
    app, _, _ = await setup_app()
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = {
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
                (b"authorization", f"Bearer {key if mode == 'validation' else 'bad'}".encode()),
                (b"x-trace-id", b"untrusted"),
            ],
            "server": ("test", 80),
            "client": ("test", 123),
        }
        body = (
            b'{"model":"auto","messages":[]}'
            if mode == "validation"
            else b'{"model":"auto","messages":[{"role":"user","content":"Hi"}]}'
        )
        sent = []
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {"type": "http.request", "body": body, "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                correlation = current_correlation()
                assert correlation is scope["state"][CORRELATION_STATE_KEY]
                assert correlation.team_id == (None if mode == "auth" else "team_a")
            sent.append(message)

        await app(scope, receive, send)
    assert (
        next(item for item in sent if item["type"] == "http.response.start")["status"]
        == expected_status
    )
    assert CORRELATION_STATE_KEY not in scope["state"]
    assert "_tomato_execution_evidence" not in scope["state"]
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_concurrent_gateway_requests_bind_only_their_authenticated_teams():
    app, gemini, groq = await setup_app()
    observed = []
    both_ready = asyncio.Event()

    async def complete(_request, *, model):
        context = current_correlation()
        observed.append((model, context))
        if len(observed) == 2:
            both_ready.set()
        await asyncio.wait_for(both_ready.wait(), 2)
        assert current_correlation() is context
        return _response(model)

    gemini.complete = complete
    groq.complete = complete
    async with app.router.lifespan_context(app):
        _, key_a = await key_for(app, "team_a")
        _, key_b = await key_for(app, "team_b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            payload = {"model": "auto", "messages": [{"role": "user", "content": "Hi"}]}
            responses = await asyncio.gather(
                client.post(
                    "/v1/chat/completions",
                    headers={"Authorization": f"Bearer {key_a}"},
                    json=payload,
                ),
                client.post(
                    "/v1/chat/completions",
                    headers={"Authorization": f"Bearer {key_b}"},
                    json=payload,
                ),
            )
    assert [response.status_code for response in responses] == [200, 200]
    assert {context.team_id for _, context in observed} == {"team_a", "team_b"}
    assert observed[0][1] is not observed[1][1]
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_gateway_exception_cleans_context_without_exposing_exception_message():
    app, gemini, _ = await setup_app()
    observed = []

    async def fail(_request, *, model):
        observed.append(current_correlation())
        raise RuntimeError("synthetic-sensitive-correlation-marker")

    gemini.complete = fail
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {key}"},
                json={"model": "auto", "messages": [{"role": "user", "content": "Hi"}]},
            )
    assert result.status_code >= 500
    assert "synthetic-sensitive-correlation-marker" not in result.text
    assert len(observed) == 1 and observed[0].team_id == "team_a"
    assert current_correlation() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("corrupt_owner", [False, True])
async def test_stream_cancellation_retains_bound_context_until_cleanup_then_discards_it(
    corrupt_owner,
):
    app, gemini, _ = await setup_app()
    first_sent = asyncio.Event()
    closed = asyncio.Event()
    observed = []

    async def waiting_stream(_request, *, model):
        try:
            observed.append(("first", current_correlation()))
            yield chunk(model, delta={"content": "first"})
            await asyncio.Event().wait()
        finally:
            observed.append(("cleanup", current_correlation()))
            closed.set()

    gemini.stream = waiting_stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {
                    "type": "http.request",
                    "body": (
                        b'{"model":"auto","messages":'
                        b'[{"role":"user","content":"Hi"}],"stream":true}'
                    ),
                    "more_body": False,
                }
            await asyncio.Event().wait()

        async def send(message):
            if message["type"] == "http.response.body" and b"first" in message.get("body", b""):
                assert current_correlation() is observed[0][1]
                if corrupt_owner:
                    scope["_tomato_correlation_owner_token"] = object()
                first_sent.set()

        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.wait_for(first_sent.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        await asyncio.wait_for(closed.wait(), 2)
    assert [name for name, _ in observed] == ["first", "cleanup"]
    assert observed[0][1] is observed[1][1]
    assert observed[0][1].team_id == "team_a"
    assert CORRELATION_STATE_KEY not in scope["state"]
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_stream_failure_keeps_identity_until_upstream_cleanup():
    app, gemini, _ = await setup_app()
    observed = []

    async def failing_stream(_request, *, model):
        try:
            observed.append(("first", current_correlation()))
            yield chunk(model, delta={"content": "first"})
            observed.append(("failure", current_correlation()))
            raise RuntimeError("synthetic-sensitive-stream-marker")
        finally:
            observed.append(("cleanup", current_correlation()))

    gemini.stream = failing_stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {key}"},
                json={
                    "model": "auto",
                    "messages": [{"role": "user", "content": "Hi"}],
                    "stream": True,
                },
            )
    assert result.status_code == 200
    assert b"event: error" in result.content
    assert b"[DONE]" not in result.content
    assert b"synthetic-sensitive-stream-marker" not in result.content
    assert [name for name, _ in observed] == ["first", "failure", "cleanup"]
    assert all(context is observed[0][1] for _, context in observed)
    assert observed[0][1].team_id == "team_a"
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_prefetch_provider_failure_has_bound_identity_and_cleans_it():
    app, gemini, _ = await setup_app()
    observed = []

    async def failing_stream(_request, *, model):
        observed.append(current_correlation())
        raise ProviderProtocolError("gemini")
        yield chunk(model, delta={"content": "unreachable"})

    gemini.stream = failing_stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {key}"},
                json={
                    "model": "auto",
                    "messages": [{"role": "user", "content": "Hi"}],
                    "stream": True,
                },
            )
    assert result.status_code >= 400
    assert len(observed) == 1 and observed[0].team_id == "team_a"
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_downstream_stream_send_failure_keeps_context_through_upstream_cleanup():
    app, gemini, _ = await setup_app()
    observed = []

    async def waiting_stream(_request, *, model):
        try:
            observed.append(("provider", current_correlation()))
            yield chunk(model, delta={"content": "first"})
            await asyncio.Event().wait()
        finally:
            observed.append(("cleanup", current_correlation()))

    gemini.stream = waiting_stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {
                    "type": "http.request",
                    "body": (
                        b'{"model":"auto","messages":'
                        b'[{"role":"user","content":"Hi"}],"stream":true}'
                    ),
                    "more_body": False,
                }
            await asyncio.Event().wait()

        async def send(message):
            if message["type"] == "http.response.body":
                assert current_correlation() is observed[0][1]
                raise RuntimeError("synthetic-sensitive-send-marker")

        await asyncio.wait_for(app(scope, receive, send), 2)
    assert [name for name, _ in observed] == ["provider", "cleanup"]
    assert observed[0][1] is observed[1][1]
    assert observed[0][1].team_id == "team_a"
    assert CORRELATION_STATE_KEY not in scope["state"]
    assert current_correlation() is None


@pytest.mark.asyncio
async def test_client_disconnect_keeps_context_through_stream_cleanup():
    app, gemini, _ = await setup_app()
    first_sent = asyncio.Event()
    closed = asyncio.Event()
    observed = []

    async def waiting_stream(_request, *, model):
        try:
            observed.append(("provider", current_correlation()))
            yield chunk(model, delta={"content": "first"})
            await asyncio.Event().wait()
        finally:
            observed.append(("cleanup", current_correlation()))
            closed.set()

    gemini.stream = waiting_stream
    async with app.router.lifespan_context(app):
        _, key = await key_for(app, "team_a")
        scope = asgi_scope(key)
        scope["asgi"]["spec_version"] = "2.0"  # Receive-side disconnect listener.
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {
                    "type": "http.request",
                    "body": (
                        b'{"model":"auto","messages":'
                        b'[{"role":"user","content":"Hi"}],"stream":true}'
                    ),
                    "more_body": False,
                }
            await first_sent.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.body" and b"first" in message.get("body", b""):
                assert current_correlation() is observed[0][1]
                first_sent.set()

        await asyncio.wait_for(app(scope, receive, send), 2)
        await asyncio.wait_for(closed.wait(), 2)
    assert [name for name, _ in observed] == ["provider", "cleanup"]
    assert observed[0][1] is observed[1][1]
    assert observed[0][1].team_id == "team_a"
    assert CORRELATION_STATE_KEY not in scope["state"]
    assert current_correlation() is None
