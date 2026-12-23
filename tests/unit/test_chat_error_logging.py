"""Unexpected chat errors stay safe in both HTTP responses and server logs."""

import asyncio
import logging
from types import SimpleNamespace

import httpx
import pytest
from uvicorn.protocols.http.h11_impl import RequestResponseCycle

from services.gateway.auth.dependencies import get_authenticated_team
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.dependencies import get_chat_service
from services.gateway.main import create_app

SENSITIVE = "synthetic-sensitive-exception-marker"


class FailingChatService:
    async def complete(self, request, *, team):
        raise RuntimeError(SENSITIVE)


class CancelledChatService:
    async def complete(self, request, *, team):
        raise asyncio.CancelledError


@pytest.mark.asyncio
async def test_unexpected_error_is_sanitized_in_response_and_uvicorn_logs(caplog):
    app = create_app()
    app.dependency_overrides[get_authenticated_team] = lambda: AuthenticatedTeam(
        team_id="team_a", team_name="Team A", key_id="key_a"
    )
    app.dependency_overrides[get_chat_service] = lambda: FailingChatService()
    payload = b'{"model":"auto","messages":[{"role":"user","content":"Hello"}]}'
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
        if message["type"] == "http.response.start":
            cycle.response_started = True
        elif message["type"] == "http.response.body" and not message.get("more_body", False):
            cycle.response_complete = True

    cycle = SimpleNamespace(
        scope={
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/v1/chat/completions",
            "raw_path": b"/v1/chat/completions",
            "query_string": b"",
            "root_path": "",
            "headers": [(b"content-type", b"application/json")],
            "server": ("test", 80),
            "client": ("test", 123),
        },
        receive=receive,
        send=send,
        response_started=False,
        response_complete=False,
        disconnected=False,
        transport=SimpleNamespace(close=lambda: None),
        logger=logging.getLogger("uvicorn.error"),
    )
    with caplog.at_level(logging.ERROR):
        await RequestResponseCycle.run_asgi(cycle, app)

    assert messages[0]["type"] == "http.response.start"
    assert messages[0]["status"] == 500
    body = b"".join(message.get("body", b"") for message in messages)
    assert b"internal_error" in body
    assert SENSITIVE.encode() not in body
    assert SENSITIVE not in caplog.text
    assert "Unhandled gateway request; internal_error" in caplog.text


@pytest.mark.asyncio
async def test_cancellation_still_propagates_without_error_log(caplog):
    app = create_app()
    app.dependency_overrides[get_authenticated_team] = lambda: AuthenticatedTeam(
        team_id="team_a", team_name="Team A", key_id="key_a"
    )
    app.dependency_overrides[get_chat_service] = lambda: CancelledChatService()
    with caplog.at_level(logging.ERROR):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            with pytest.raises(asyncio.CancelledError):
                await client.post(
                    "/v1/chat/completions",
                    json={"model": "auto", "messages": [{"role": "user", "content": "Hi"}]},
                )
    assert "Unhandled gateway request" not in caplog.text
