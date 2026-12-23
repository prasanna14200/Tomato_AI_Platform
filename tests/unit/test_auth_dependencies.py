"""FastAPI dependency tests verify real HTTP envelopes without production routes."""

from typing import Annotated

import httpx
import pytest
from fastapi import Depends, FastAPI
from pydantic import SecretStr

from services.gateway.auth.dependencies import get_authenticated_team, install_auth_error_handler
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.auth.service import AuthService
from services.gateway.main import app as gateway_app

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")


async def make_app():
    repository = InMemoryAuthRepository()
    await repository.create_team(Team("team_a", "Team A"))
    service = AuthService(repository, PEPPER)
    issued = await service.issue_key("team_a")
    calls = []
    app = FastAPI()
    install_auth_error_handler(app)
    app.state.auth_service = service

    @app.get("/protected")
    async def protected(team: Annotated[AuthenticatedTeam, Depends(get_authenticated_team)]):
        calls.append(team)
        return {"team_id": team.team_id, "key_id": team.key_id}

    return app, repository, service, issued, calls


def assert_unauthorized(response, secret=""):
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    body = response.json()
    assert set(body) == {"error"}
    assert body["error"]["type"] == "authentication_error"
    assert body["error"]["code"] == "invalid_api_key"
    assert "detail" not in body
    if secret:
        assert secret not in response.text
    assert PEPPER.get_secret_value() not in response.text


@pytest.mark.asyncio
async def test_valid_bearer_and_case_insensitive_scheme_return_trusted_identity():
    app, _, _, issued, calls = await make_app()
    key = issued.reveal_for_delivery()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.get(
            "/protected",
            headers={"Authorization": f"Bearer {key}", "X-Team-ID": "spoofed_team"},
        )
        second = await client.get("/protected", headers={"Authorization": f"bEaReR {key}"})
    assert first.status_code == second.status_code == 200
    assert first.json() == {"team_id": "team_a", "key_id": issued.record.key_id}
    assert len(calls) == 2
    assert all(call.team_id == "team_a" for call in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "header",
    [
        None,
        "Basic token",
        "Bearer",
        "Bearer ",
        "Bearer malformed",
        "Bearer tomato_" + "x" * 5000,
        "Bearer tomato_" + "x" * 43 + ", Bearer tomato_" + "y" * 43,
        "Bearer  tomato_" + "x" * 43,
    ],
    ids=[
        "missing",
        "scheme",
        "no-token",
        "empty",
        "malformed",
        "oversized",
        "combined",
        "ambiguous-spacing",
    ],
)
async def test_bad_headers_get_generic_401_and_do_not_reach_route(header):
    app, _, _, _, calls = await make_app()
    headers = {} if header is None else {"Authorization": header}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/protected", headers=headers)
    assert_unauthorized(response, header or "")
    assert calls == []


@pytest.mark.asyncio
async def test_duplicate_authorization_headers_are_rejected():
    app, _, _, issued, calls = await make_app()
    key = issued.reveal_for_delivery()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            "/protected",
            headers=[("Authorization", f"Bearer {key}"), ("authorization", f"Bearer {key}")],
        )
    assert_unauthorized(response, key)
    assert calls == []


@pytest.mark.asyncio
async def test_unknown_revoked_and_disabled_keys_share_generic_401():
    app, _, service, issued, calls = await make_app()
    key = issued.reveal_for_delivery()
    unknown = "tomato_" + "A" * 43
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.get("/protected", headers={"Authorization": f"Bearer {unknown}"})
        await service.revoke_key(issued.record.key_id)
        second = await client.get("/protected", headers={"Authorization": f"Bearer {key}"})
        new_key = await service.issue_key("team_a")
        await service.disable_team("team_a")
        third = await client.get(
            "/protected", headers={"Authorization": f"Bearer {new_key.reveal_for_delivery()}"}
        )
    for response in (first, second, third):
        assert_unauthorized(response, key)
    assert calls == []


@pytest.mark.asyncio
async def test_missing_service_and_repository_failure_map_to_503():
    app, repository, _, issued, calls = await make_app()
    key = issued.reveal_for_delivery()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        app.state.auth_service = None
        missing = await client.get("/protected", headers={"Authorization": f"Bearer {key}"})
        assert missing.status_code == 503
        assert set(missing.json()) == {"error"}
        assert missing.json()["error"]["code"] == "authentication_unavailable"
        app.state.auth_service = AuthService(repository, PEPPER)

        async def fail_lookup(_digest):
            raise RuntimeError("synthetic sensitive storage detail")

        repository.get_key_by_digest = fail_lookup
        failed = await client.get("/protected", headers={"Authorization": f"Bearer {key}"})
    assert failed.status_code == 503
    assert failed.json()["error"]["type"] == "service_unavailable"
    assert "sensitive" not in failed.text
    assert key not in failed.text
    assert calls == []


@pytest.mark.asyncio
async def test_gateway_health_routes_stay_available_without_auth_configuration():
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=gateway_app), base_url="http://test"
    ) as client:
        live = await client.get("/health/live")
        ready = await client.get("/health/ready")
        missing_route = await client.get("/v1/chat/completions")
    assert live.status_code == 200 and live.json() == {"status": "live"}
    assert ready.status_code == 200 and ready.json() == {"status": "ready", "scope": "bootstrap"}
    # Stage 2.6 adds POST at this path; GET now correctly reports method not allowed.
    assert missing_route.status_code == 405
