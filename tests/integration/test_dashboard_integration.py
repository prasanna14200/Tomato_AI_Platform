import asyncio
import json
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.accounting.budget import (
    BudgetReservationService,
    ProviderBudgetUsage,
    TeamBudgetState,
    TeamBudgetUsage,
)
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.main import create_app
from services.gateway.observability.persistence import TracePersistenceConfig
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=True,
    streamed_tool_calls=True,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)
_PEPPER = SecretStr("dashboard-integration-test-pepper-32-bytes")
_PROMPT_ID = PromptIdentity("dashboard-system", "v1")


class LocalFixtureProvider(ProviderAdapter):
    def __init__(self, name: str, model: str) -> None:
        self._name = name
        self._model = model
        self.calls = 0

    @property
    def name(self) -> str:
        return self._name

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {self._model: _CAPABILITIES}

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        self.calls += 1
        assert request.messages[0].content == "Synthetic registered prompt."
        return ChatCompletionResponse.model_validate(
            {
                "id": "local-fixture-response",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "fixture response"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6},
            }
        )

    def stream(self, request: ChatCompletionRequest, *, model: str):
        async def unsupported():
            if False:
                yield ChatCompletionChunk.model_construct()

        return unsupported()


def _team_record(team_id: str, model: str, prompt: bool) -> TeamConfigRecord:
    target = ResolvedTarget("fixture", model)
    return TeamConfigRecord(
        team_id=team_id,
        name=f"Team {team_id}",
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({target})),
        prompt_binding=PromptBinding(_PROMPT_ID) if prompt else None,
    )


def _app(tmp_path):
    team_a = Team("team-a", "Team A")
    team_b = Team("team-b", "Team B")
    target_a = ResolvedTarget("fixture", "model-a")
    target_b = ResolvedTarget("fixture", "model-b")
    registry = ProviderRegistry()
    provider_a = LocalFixtureProvider("fixture", "model-a")
    provider_b = LocalFixtureProvider("fixture-b", "model-b")
    registry.register(provider_a)
    registry.register(provider_b)
    prompts = PromptRegistry()
    prompts.register(PromptDefinition(_PROMPT_ID, "Synthetic registered prompt."))
    snapshot = ControlPlaneSnapshot.from_records(
        version="dashboard-v1",
        teams=[
            _team_record(team_a.team_id, target_a.model, True),
            _team_record(team_b.team_id, target_b.model, False),
        ],
        providers=[
            ProviderModelRecord(
                target_a,
                _CAPABILITIES,
                profile=ModelProfile(
                    target_a,
                    input_inr_per_million_tokens=Decimal("1"),
                    output_inr_per_million_tokens=Decimal("1"),
                    metadata_provenance="deterministic-local-test",
                ),
            ),
            ProviderModelRecord(
                target_b,
                _CAPABILITIES,
                profile=ModelProfile(
                    target_b,
                    input_inr_per_million_tokens=Decimal("1"),
                    output_inr_per_million_tokens=Decimal("1"),
                    metadata_provenance="deterministic-local-test",
                ),
            ),
        ],
    )
    auth = InMemoryAuthRepository()
    queue = BoundedTraceQueue()
    trace_path = str(tmp_path / "dashboard-traces.sqlite3")
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_redis_foundation=False,
            enable_eval_hooks=False,
        ),
        auth_repository=auth,
        provider_registry=registry,
        control_plane_repository=ControlPlaneRepository(snapshot),
        prompt_registry=prompts,
        trace_queue=queue,
        trace_persistence=TracePersistenceConfig.for_path(trace_path),
        trace_retrieval=TraceRetrievalConfig(trace_path),
    )
    return app, auth, team_a, team_b, provider_a


@pytest.mark.asyncio
async def test_authenticated_dashboard_reads_team_policy_executes_chat_and_isolates_trace(
    tmp_path, monkeypatch
) -> None:
    app, auth, team_a, team_b, provider = _app(tmp_path)
    await auth.create_team(team_a)
    await auth.create_team(team_b)
    async with app.router.lifespan_context(app):
        key_a = await app.state.auth_service.issue_key(team_a.team_id)
        key_b = await app.state.auth_service.issue_key(team_b.team_id)
        headers_a = {"Authorization": f"Bearer {key_a.reveal_for_delivery()}"}
        headers_b = {"Authorization": f"Bearer {key_b.reveal_for_delivery()}"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            unauthenticated = await client.get("/api/dashboard/providers")
            providers_a = await client.get("/api/dashboard/providers", headers=headers_a)
            providers_b = await client.get("/api/dashboard/providers", headers=headers_b)
            config_a = await client.get("/api/dashboard/configuration", headers=headers_a)
            usage_a = await client.get("/api/dashboard/usage", headers=headers_a)
            chat = await client.post(
                "/v1/chat/completions",
                headers=headers_a,
                json={
                    "model": "model-a",
                    "messages": [{"role": "user", "content": "hello fixture"}],
                    "stream": False,
                },
            )

            assert unauthenticated.status_code == 401
            assert [item["model"] for item in providers_a.json()["models"]] == ["model-a"]
            assert [item["model"] for item in providers_b.json()["models"]] == ["model-b"]
            assert config_a.json()["team_id"] == team_a.team_id
            assert config_a.json()["prompt"] == {
                "status": "registered",
                "prompt_id": _PROMPT_ID.prompt_id,
                "version": _PROMPT_ID.version,
                "registered": True,
            }
            assert "Synthetic registered prompt." not in config_a.text
            assert usage_a.json() == {"status": "disabled", "data": None}
            assert chat.status_code == 200, chat.text
            assert chat.json()["choices"][0]["message"]["content"] == "fixture response"
            assert chat.json()["usage"]["total_tokens"] == 6
            assert chat.headers["x-request-id"]
            assert chat.headers["x-trace-id"]
            assert chat.headers["x-prompt-id"] == _PROMPT_ID.prompt_id
            assert chat.headers["x-prompt-version"] == _PROMPT_ID.version
            assert chat.headers["x-tomato-provider"] == "fixture"
            assert json.loads(chat.headers["x-tomato-route-attempts"])[-1]["outcome"] == "success"
            trace_id = chat.headers["x-trace-id"]
            trace_a = None
            for _ in range(20):
                trace_a = await client.get(f"/v1/traces/{trace_id}", headers=headers_a)
                if trace_a.status_code == 200:
                    break
                await asyncio.sleep(0.05)
            trace_b = await client.get(f"/v1/traces/{trace_id}", headers=headers_b)
            app.state.accounting_enforcement_active = True
            app.state.budget_reservation_service = object.__new__(BudgetReservationService)
            settled_state = TeamBudgetState(
                team_a.team_id,
                "a" * 32,
                10**24,
                10**20,
                0,
                1,
                1,
            )

            async def usage_summary(_service, requested_team_id):
                if requested_team_id != team_a.team_id:
                    return None
                return TeamBudgetUsage(
                    settled_state,
                    1,
                    (("SETTLED", 1),),
                    4,
                    2,
                    6,
                    True,
                    (ProviderBudgetUsage("fixture", "model-a", 1, 1, 0, 10**20, 4, 2, 6, True),),
                )

            monkeypatch.setattr(BudgetReservationService, "usage_summary", usage_summary)
            live_usage_a = await client.get("/api/dashboard/usage", headers=headers_a)
            live_usage_b = await client.get("/api/dashboard/usage", headers=headers_b)

    assert provider.calls == 1
    assert trace_a is not None and trace_a.status_code == 200
    assert any(
        event["event_type"] == "control_plane_resolution"
        and event["prompt_version"] == _PROMPT_ID.version
        for event in trace_a.json()["events"]
    )
    assert trace_b.status_code == 404
    assert live_usage_a.status_code == 200
    assert live_usage_a.json()["data"]["settled_modeled_inr"] == "0.0001"
    assert live_usage_a.json()["data"]["total_tokens"] == 6
    assert live_usage_a.json()["data"]["request_count"] is None
    assert live_usage_b.json() == {"status": "not_provisioned", "data": None}


@pytest.mark.asyncio
async def test_budget_usage_summary_uses_only_settled_exact_evidence(monkeypatch) -> None:
    team_id = "team-a"
    state = TeamBudgetState(
        team_id,
        "a" * 32,
        10**24,
        125_000_000_000_000_000_000_000,
        0,
        2,
        2,
    )
    records = {
        "a:" + "1" * 32: json.dumps(
            {
                "provider": "fixture",
                "model": "model-a",
                "status": "SETTLED",
                "actual_cost": "125000000000000000000000",
                "prompt_tokens": "4",
                "completion_tokens": "2",
                "total_tokens": "6",
            }
        ),
        "a:" + "2" * 32: json.dumps(
            {
                "provider": "fixture",
                "model": "model-a",
                "status": "UNCERTAIN",
            }
        ),
    }

    async def read(self, requested_team_id):
        assert requested_team_id == team_id
        return state, records

    monkeypatch.setattr(BudgetReservationService, "_read", read)
    service = object.__new__(BudgetReservationService)
    summary = await service.usage_summary(team_id)

    assert summary is not None
    assert summary.reservation_count == 2
    assert dict(summary.status_counts)["SETTLED"] == 1
    assert summary.usage_complete is False
    assert summary.settled_total_tokens is None
    assert summary.providers[0].attempt_count == 2
    assert summary.providers[0].total_tokens is None
    assert summary.providers[0].settled_units == state.settled_units
