import asyncio
import json

import httpx
import pytest
from pydantic import SecretStr

from agents.refund.demo import RefundDemoResult, _verify_trace_prompt, run_synthetic_refund_demo
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.main import create_app
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from shared.config import Settings

_PEPPER = SecretStr("synthetic-refund-api-pepper-32-bytes")


@pytest.mark.asyncio
async def test_authenticated_refund_demo_is_synthetic_tenant_bound_and_idempotent() -> None:
    auth = InMemoryAuthRepository()
    await auth.create_team(Team("tenant-a", "Tenant A"))
    await auth.create_team(Team("tenant-b", "Tenant B"))
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_eval_hooks=False,
            enable_redis_foundation=False,
        ),
        auth_repository=auth,
    )

    async with app.router.lifespan_context(app):
        first_key = await app.state.auth_service.issue_key("tenant-a")
        second_key = await app.state.auth_service.issue_key("tenant-b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            unauthorized = await client.post("/api/refunds/demo")
            first = await client.post(
                "/api/refunds/demo",
                headers={"Authorization": f"Bearer {first_key.reveal_for_delivery()}"},
                json={
                    "team_id": "tenant-b",
                    "order_id": "order-other-tenant",
                    "amount_paise": 9_000,
                },
            )
            second = await client.post(
                "/api/refunds/demo",
                headers={"Authorization": f"Bearer {second_key.reveal_for_delivery()}"},
            )

    assert unauthorized.status_code == 401
    assert first.status_code == 200
    assert second.status_code == 200
    first_body = first.json()
    second_body = second.json()
    assert first_body["synthetic"] is True
    assert first_body["first_status"] == "executed"
    assert first_body["replay_status"] == "replayed"
    assert first_body["prompt_id"] == "refund-agent"
    assert first_body["prompt_version"] == "v1"
    assert first_body["trace_prompt_verified"] is True
    assert first_body["replay_trace_prompt_verified"] is True
    assert first_body["trace_submitted"] is False
    assert first_body["trace_id"] != second_body["trace_id"]
    assert "api_key" not in first_body


@pytest.mark.asyncio
async def test_refund_demo_uses_authenticated_tenant_and_is_hidden_from_openapi(
    monkeypatch,
) -> None:
    from services.gateway.api import refund_demo

    auth = InMemoryAuthRepository()
    await auth.create_team(Team("tenant-a", "Tenant A"))
    await auth.create_team(Team("tenant-b", "Tenant B"))
    app = create_app(
        settings=Settings(_env_file=None, api_key_pepper=_PEPPER),
        auth_repository=auth,
    )
    received_teams: list[Team] = []

    async def demo(team: Team) -> RefundDemoResult:
        received_teams.append(team)
        return RefundDemoResult(
            team_id=team.team_id,
            first_status="executed",
            replay_status="replayed",
            prompt_id="refund-agent",
            prompt_version="v1",
            request_id="request-demo",
            trace_id="trace-demo",
            replay_request_id="request-replay",
            replay_trace_id="trace-replay",
            trace_prompt_verified=True,
            replay_trace_prompt_verified=True,
            trace_events=(),
        )

    monkeypatch.setattr(refund_demo, "run_synthetic_refund_demo", demo)
    async with app.router.lifespan_context(app):
        first_key = await app.state.auth_service.issue_key("tenant-a")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/api/refunds/demo",
                headers={"Authorization": f"Bearer {first_key.reveal_for_delivery()}"},
                json={"team_id": "tenant-b"},
            )

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert received_teams == [Team("tenant-a", "Tenant A")]
    assert "/api/refunds/demo" not in app.openapi()["paths"]


@pytest.mark.asyncio
async def test_refund_traces_are_persisted_in_parent_tenant_scoped_store(tmp_path) -> None:
    auth = InMemoryAuthRepository()
    await auth.create_team(Team("tenant-a", "Tenant A"))
    await auth.create_team(Team("tenant-b", "Tenant B"))
    trace_path = str(tmp_path / "refund-traces.sqlite3")
    trace_queue = BoundedTraceQueue()
    app = create_app(
        settings=Settings(_env_file=None, api_key_pepper=_PEPPER),
        auth_repository=auth,
        trace_queue=trace_queue,
        trace_persistence=TracePersistenceConfig.for_path(trace_path),
        trace_retrieval=TraceRetrievalConfig(trace_path),
    )

    async with app.router.lifespan_context(app):
        first_key = await app.state.auth_service.issue_key("tenant-a")
        second_key = await app.state.auth_service.issue_key("tenant-b")
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            headers = {"Authorization": f"Bearer {first_key.reveal_for_delivery()}"}
            refund = await client.post("/api/refunds/demo", headers=headers)
            assert refund.status_code == 200
            body = refund.json()
            assert body["trace_submitted"] is True

            trace = None
            for _ in range(40):
                trace = await client.get(f"/v1/traces/{body['trace_id']}", headers=headers)
                if trace.status_code != 404:
                    break
                await asyncio.sleep(0.025)
            replay = await client.get(f"/v1/traces/{body['replay_trace_id']}", headers=headers)
            foreign = await client.get(
                f"/v1/traces/{body['trace_id']}",
                headers={"Authorization": f"Bearer {second_key.reveal_for_delivery()}"},
            )

    assert trace is not None and trace.status_code == 200
    assert replay.status_code == 200
    assert foreign.status_code == 404
    events = trace.json()["events"]
    assert any(event["event_type"] == "actual_attempt" for event in events), [
        event["event_type"] for event in events
    ]
    assert any(
        event["event_type"] == "control_plane_resolution"
        and event["prompt_id"] == "refund-agent"
        and event["prompt_version"] == "v1"
        for event in events
    )
    assert any(
        event["event_type"] == "actual_attempt" and event["outcome"] == "success"
        for event in events
    )
    assert any(event["event_type"] == "request_finished" for event in events)


@pytest.mark.asyncio
async def test_refund_trace_verification_waits_for_persisted_completion() -> None:
    team = Team("tenant-a", "Tenant A")
    result = await run_synthetic_refund_demo(team)
    complete_events = [
        json.loads(event.to_bytes())
        for event in result.trace_events
        if event.trace_id.value == result.trace_id
    ]
    responses = iter(
        (
            {
                "trace_id": result.trace_id,
                "events": complete_events[:1],
                "has_more": False,
            },
            {
                "trace_id": result.trace_id,
                "events": complete_events,
                "has_more": False,
            },
        )
    )

    class Client:
        calls = 0

        async def get(self, _path, *, headers):
            assert headers["Authorization"].startswith("Bearer ")
            self.calls += 1
            return httpx.Response(200, json=next(responses))

    client = Client()
    prompt_verified, events = await _verify_trace_prompt(
        client, result.trace_id, team, "synthetic-credential"
    )

    assert client.calls == 2
    assert prompt_verified is True
    assert any(event.event_type == "request_finished" for event in events)
