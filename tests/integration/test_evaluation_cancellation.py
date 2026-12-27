"""Cancellation propagation through the runner and authenticated ASGI gateway."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationDataset,
    EvaluationRunConfig,
    EvaluatorSpec,
    RunId,
)
from services.evaluation.runner import EvaluationRunCancelled, EvaluationRunner
from services.gateway.api.eval_hooks import EvaluationPolicy
from services.gateway.api.schemas import ChatCompletionChunk
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_PEPPER = SecretStr("synthetic-evaluation-cancel-pepper-32-bytes")
_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=False,
    function_tools=False,
    streamed_tool_calls=False,
    json_object_output=False,
    json_schema_output=False,
    token_usage_reporting=True,
    streaming_usage_reporting=False,
)


class WaitingAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.invocation_count = 0

    @property
    def name(self) -> str:
        return "waiting"

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {"waiting-model": _CAPABILITIES}

    async def complete(self, request, *, model):
        self.invocation_count += 1
        self.started.set()
        await asyncio.Event().wait()

    async def stream(self, request, *, model):
        if False:
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "unreachable",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [],
                }
            )


@pytest.mark.asyncio
async def test_cancellation_stops_local_runner_without_claiming_remote_financial_cancellation():
    team_id = f"team_{uuid4().hex}"
    team = Team(team_id, "Cancellation integration team")
    target = ResolvedTarget("waiting", "waiting-model")
    adapter = WaitingAdapter()
    auth_repository = InMemoryAuthRepository()
    await auth_repository.create_team(team)
    team_record = TeamConfigRecord(
        team_id=team_id,
        name=team.name,
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({target})),
    )
    provider_record = ProviderModelRecord(
        target,
        _CAPABILITIES,
        ModelProfile(
            target,
            Decimal("1"),
            Decimal("1"),
            metadata_provenance="synthetic-cancellation-test",
        ),
    )
    repository = ControlPlaneRepository(
        ControlPlaneSnapshot.from_records(
            version="snapshot-v1",
            teams=[team_record],
            providers=[provider_record],
        )
    )
    providers = ProviderRegistry()
    providers.register(adapter)
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_eval_hooks=True,
            enable_redis_foundation=False,
        ),
        auth_repository=auth_repository,
        provider_registry=providers,
        control_plane_repository=repository,
        prompt_registry=PromptRegistry(),
    )
    dataset = EvaluationDataset(
        DatasetId("cancellation-dataset"),
        DatasetVersion("v1"),
        [
            EvaluationCase(
                CaseId(f"case-{index}"),
                {
                    "model": "waiting-model",
                    "messages": [{"role": "user", "content": "synthetic request"}],
                },
                EvaluatorSpec.builtin("exact_text"),
                "never returned",
            )
            for index in (1, 2)
        ],
    )

    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team_id)
        runner = EvaluationRunner(
            EvaluationRunConfig(
                RunId.new(),
                AuthenticatedTeam(team_id, team.name, issued.record.key_id),
                dataset.dataset_id,
                dataset.version,
                dataset.digest,
                requested_target=target,
                concurrency=1,
            ),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        task = asyncio.create_task(runner.run())
        await asyncio.wait_for(adapter.started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(EvaluationRunCancelled) as cancellation:
            await task

    partial = cancellation.value.partial_result
    assert partial.status == "cancelled"
    assert [item.record.outcome for item in partial.cases] == ["cancelled", "not_executed"]
    assert adapter.invocation_count == 1
    assert partial.cases[0].record.receipt is None
    assert partial.cases[0].scoring_input is None
