"""Authenticated gateway HTTP integration for evaluation execution."""

from __future__ import annotations

import json
from dataclasses import replace
from decimal import Decimal
from uuid import uuid4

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
from services.evaluation.receipts import (
    EvaluationExecutionCollector,
    EvaluationRequestMetadata,
    encode_request_metadata,
)
from services.evaluation.runner import EvaluationRunner
from services.gateway.api.eval_hooks import EvaluationPolicy
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.main import create_app
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderInvalidRequestError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_PEPPER = SecretStr("synthetic-evaluation-pepper-at-least-32-bytes")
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


class SyntheticEvaluationAdapter(ProviderAdapter):
    def __init__(self, provider: str = "synthetic", model: str = "test-model") -> None:
        self._provider = provider
        self._model = model
        self.calls: list[object] = []

    @property
    def name(self) -> str:
        return self._provider

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {self._model: _CAPABILITIES}

    async def complete(self, request, *, model):
        self.calls.append(request)
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-evaluation",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": '{"answer":"ok"}'},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )

    async def stream(self, request, *, model):
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-evaluation-stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {"index": 0, "delta": {"content": "synthetic"}, "finish_reason": "stop"}
                ],
            }
        )


async def _application(
    *,
    prompt_identity: PromptIdentity | None = None,
    duplicate_model: bool = False,
    enable_eval_hooks: bool = True,
):
    team_id = f"team_{uuid4().hex}"
    team = Team(team_id, "Synthetic evaluation team")
    target = ResolvedTarget("synthetic", "test-model")
    adapter = SyntheticEvaluationAdapter()
    adapters = [adapter]
    if duplicate_model:
        adapters.append(SyntheticEvaluationAdapter("other-synthetic", "test-model"))
    auth_repository = InMemoryAuthRepository()
    await auth_repository.create_team(team)

    prompt_registry = PromptRegistry()
    if prompt_identity is not None:
        prompt_registry.register(PromptDefinition(prompt_identity, "Pinned synthetic instruction"))

    team_record = TeamConfigRecord(
        team_id=team_id,
        name=team.name,
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({target})),
        prompt_binding=PromptBinding(prompt_identity) if prompt_identity is not None else None,
    )
    provider_records = [
        ProviderModelRecord(
            target=ResolvedTarget(item.name, "test-model"),
            capabilities=_CAPABILITIES,
            profile=ModelProfile(
                ResolvedTarget(item.name, "test-model"),
                input_inr_per_million_tokens=Decimal("1"),
                output_inr_per_million_tokens=Decimal("1"),
                metadata_provenance="synthetic-evaluation-test",
            ),
        )
        for item in adapters
    ]
    repository = ControlPlaneRepository(
        ControlPlaneSnapshot.from_records(
            version="snapshot-v1",
            teams=[team_record],
            providers=provider_records,
        )
    )
    providers = ProviderRegistry()
    for item in adapters:
        providers.register(item)
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_eval_hooks=enable_eval_hooks,
            enable_redis_foundation=False,
        ),
        auth_repository=auth_repository,
        provider_registry=providers,
        control_plane_repository=repository,
        prompt_registry=prompt_registry,
    )
    return app, team, target, adapter, tuple(adapters[1:])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "expected_status"),
    [
        ("missing_bearer", 401),
        ("invalid_bearer", 401),
        ("duplicate_bearer", 401),
        ("non_evaluation_team", 403),
        ("disabled_hooks", 403),
        ("forged_team", 400),
        ("duplicate_evaluation_header", 400),
        ("malformed_evaluation_header", 400),
        ("unauthorized_cache_bypass", 403),
    ],
)
async def test_evaluation_authorization_rejects_untrusted_requests(scenario, expected_status):
    app, team, _target, adapter, _ = await _application(
        enable_eval_hooks=scenario != "disabled_hooks"
    )
    dataset = _dataset()
    metadata = EvaluationRequestMetadata(
        RunId.new(),
        "case-1",
        "evaluation_bypass" if scenario == "unauthorized_cache_bypass" else "normal",
    )
    raw_metadata = encode_request_metadata(metadata).decode("utf-8")
    if scenario == "forged_team":
        raw_metadata = json.dumps({**json.loads(raw_metadata), "team_id": "forged-team"})
    if scenario == "malformed_evaluation_header":
        raw_metadata = "{not-json"

    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(team.team_id)
        authorization = f"Bearer {issued.reveal_for_delivery()}"
        headers = [("X-Tomato-Evaluation", raw_metadata)]
        if scenario not in {"missing_bearer"}:
            bearer = "Bearer tomato_" + "0" * 43 if scenario == "invalid_bearer" else authorization
            headers.append(("Authorization", bearer))
        if scenario == "duplicate_bearer":
            headers.append(("Authorization", authorization))
        if scenario == "duplicate_evaluation_header":
            headers.append(("X-Tomato-Evaluation", raw_metadata))
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8080",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                json=dataset.cases[0]
                .request_copy()
                .model_dump(mode="json", by_alias=True, exclude_unset=True),
                headers=headers,
            )

    assert response.status_code == expected_status
    assert "execution_receipt" not in response.text
    assert adapter.calls == []


def _dataset(model: str = "test-model") -> EvaluationDataset:
    return EvaluationDataset(
        DatasetId("http-evaluation"),
        DatasetVersion("v1"),
        [
            EvaluationCase(
                CaseId("case-1"),
                {"model": model, "messages": [{"role": "user", "content": "synthetic prompt"}]},
                EvaluatorSpec.builtin("exact_text"),
                "expected",
            )
        ],
    )


def _config(dataset, team, target, *, requested_target=None, requested_prompt=None):
    return EvaluationRunConfig(
        RunId.new(),
        AuthenticatedTeam(team.team_id, team.name, "synthetic-key-id"),
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
        requested_target=target if requested_target is None else requested_target,
        requested_prompt=requested_prompt,
    )


@pytest.mark.asyncio
async def test_runner_uses_authenticated_gateway_and_non_evaluation_response_stays_compatible():
    app, team, target, adapter, _ = await _application()
    dataset = _dataset()
    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team.team_id)
        credential = SecretStr(issued.reveal_for_delivery())
        runner = EvaluationRunner(
            _config(dataset, team, target),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=credential,
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        result = await runner.run()
        assert result.status == "completed"
        assert result.cases[0].record.receipt is not None
        assert result.cases[0].record.receipt.evidence.actual_successful_target == target
        assert result.cases[0].scoring_input.to_payload()["assistant_text"] == '{"answer":"ok"}'

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8080",
        ) as client:
            ordinary = await client.post(
                "/v1/chat/completions",
                json={
                    "model": "test-model",
                    "messages": [{"role": "user", "content": "ordinary request"}],
                },
                headers={"Authorization": f"Bearer {credential.get_secret_value()}"},
            )
        assert ordinary.status_code == 200
        assert ordinary.json()["object"] == "chat.completion"
        assert "execution_receipt" not in ordinary.json()
    assert len(adapter.calls) == 2


@pytest.mark.asyncio
async def test_multiple_cases_capture_mixed_control_plane_revisions_through_gateway():
    app, team, target, adapter, _ = await _application()
    dataset = EvaluationDataset(
        DatasetId("mixed-revision-dataset"),
        DatasetVersion("v1"),
        [
            EvaluationCase(
                CaseId(f"case-{index}"),
                {
                    "model": "test-model",
                    "messages": [{"role": "user", "content": f"revision-{index}"}],
                },
                EvaluatorSpec.builtin("exact_text"),
                "expected",
            )
            for index in (1, 2)
        ],
    )
    async with app.router.lifespan_context(app):
        repository = app.state.gateway_control_plane._repository
        snapshot_v1 = repository.require_snapshot()
        team_v2 = replace(
            snapshot_v1.teams[team.team_id],
            version="team-v2",
        )
        snapshot_v2 = ControlPlaneSnapshot.from_records(
            version="snapshot-v2",
            teams=[team_v2],
            providers=list(snapshot_v1.providers.values()),
        )

        inner = httpx.ASGITransport(app=app)
        first_completed = False

        class SnapshotActivatingTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                nonlocal first_completed
                response = await inner.handle_async_request(request)
                if response.status_code == 200 and not first_completed:
                    first_completed = True
                    outcome = repository.activate_snapshot(
                        snapshot_v2,
                        expected_version="snapshot-v1",
                    )
                    assert outcome.status == "activated"
                return response

            async def aclose(self) -> None:
                await inner.aclose()

        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team.team_id)
        runner = EvaluationRunner(
            EvaluationRunConfig(
                RunId.new(),
                AuthenticatedTeam(team.team_id, team.name, issued.record.key_id),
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
            transport=SnapshotActivatingTransport(),
        )
        result = await runner.run()

    assert result.status == "completed"
    first_receipt = result.cases[0].record.receipt
    second_receipt = result.cases[1].record.receipt
    assert first_receipt is not None
    assert second_receipt is not None
    assert first_receipt.evidence.captured_revision == "snapshot-v1"
    assert second_receipt.evidence.captured_revision == "snapshot-v2"
    assert first_receipt.evidence.captured_digest == snapshot_v1.digest
    assert second_receipt.evidence.captured_digest == snapshot_v2.digest
    assert first_receipt.evidence.captured_revision == "snapshot-v1"
    assert len(adapter.calls) == 2


@pytest.mark.asyncio
async def test_trace_submission_failure_does_not_corrupt_receipt_or_provider_execution(monkeypatch):
    app, team, target, adapter, _ = await _application()
    dataset = _dataset()

    def fail_submit(_self, _event):
        raise RuntimeError("synthetic trace sink failure")

    monkeypatch.setattr(BoundedTraceQueue, "submit", fail_submit)
    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        app.state.trace_request_events = True
        app.state.trace_queue = BoundedTraceQueue()
        issued = await app.state.auth_service.issue_key(team.team_id)
        runner = EvaluationRunner(
            _config(dataset, team, target),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        result = await runner.run()

    assert result.status == "completed"
    assert result.cases[0].record.outcome == "executed"
    assert result.cases[0].record.receipt is not None
    assert result.cases[0].record.receipt.evidence.actual_successful_target == target
    assert result.cases[0].scoring_input is not None
    assert adapter.calls


@pytest.mark.asyncio
async def test_requested_target_mismatch_fails_before_synthetic_provider_invocation():
    app, team, target, adapter, _ = await _application()
    dataset = _dataset()
    wrong = ResolvedTarget("synthetic", "different-model")
    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team.team_id)
        runner = EvaluationRunner(
            _config(dataset, team, target, requested_target=wrong),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        result = await runner.run()
    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is not None
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_requested_prompt_mismatch_is_sanitized_and_never_invokes_provider():
    captured = PromptIdentity("captured-prompt", "v1")
    app, team, target, adapter, _ = await _application(prompt_identity=captured)
    dataset = _dataset()
    requested = PromptIdentity("expected-prompt", "v1")
    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team.team_id)
        runner = EvaluationRunner(
            _config(dataset, team, target, requested_prompt=requested),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        result = await runner.run()
        metadata = EvaluationRequestMetadata(
            RunId.new(),
            dataset.cases[0].case_id.value,
            "normal",
            target,
            requested,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8080",
        ) as client:
            direct = await client.post(
                "/v1/chat/completions",
                json=dataset.cases[0]
                .request_copy()
                .model_dump(mode="json", by_alias=True, exclude_unset=True),
                headers=[
                    ("Authorization", f"Bearer {issued.reveal_for_delivery()}"),
                    ("X-Tomato-Evaluation", encode_request_metadata(metadata).decode("utf-8")),
                ],
            )
    record = result.cases[0].record
    assert record.outcome == "infrastructure_error"
    assert record.failure_category == "policy"
    assert record.receipt is not None
    assert record.receipt.evidence.resolved_prompt == captured
    assert direct.status_code == 409
    assert direct.json()["error"]["error"]["code"] == "evaluation_prompt_mismatch"
    assert adapter.calls == []


@pytest.mark.asyncio
async def test_failed_attempt_observer_keeps_attempt_evidence_unknown(monkeypatch):
    app, team, target, adapter, _ = await _application()
    dataset = _dataset()

    async def fail_complete(self, request, *, model):
        self.calls.append(request)
        raise ProviderInvalidRequestError()

    def fail_attempt_observer(_self, _attempt):
        raise RuntimeError("synthetic observation failure")

    monkeypatch.setattr(SyntheticEvaluationAdapter, "complete", fail_complete)
    monkeypatch.setattr(EvaluationExecutionCollector, "record_attempt", fail_attempt_observer)
    async with app.router.lifespan_context(app):
        app.state.eval_policy_store.store(team.team_id, EvaluationPolicy(100, 0, ()))
        issued = await app.state.auth_service.issue_key(team.team_id)
        runner = EvaluationRunner(
            _config(dataset, team, target),
            dataset,
            gateway_origin="http://127.0.0.1:8080",
            credential=SecretStr(issued.reveal_for_delivery()),
            allow_insecure_local_origin=True,
            transport=httpx.ASGITransport(app=app),
        )
        result = await runner.run()

    record = result.cases[0].record
    assert record.outcome == "infrastructure_error"
    assert record.receipt is not None
    assert record.receipt.evidence.attempts is None
    assert record.receipt.metrics.actual_attempt_count is None
    assert len(adapter.calls) == 1


@pytest.mark.asyncio
async def test_duplicate_model_names_are_rejected_before_provider_selection():
    app, team, _target, primary, others = await _application(duplicate_model=True)
    with pytest.raises(ValueError, match="model identifier maps to multiple providers"):
        async with app.router.lifespan_context(app):
            pytest.fail("ambiguous model registry unexpectedly started")
    assert primary.calls == []
    assert all(not adapter.calls for adapter in others)
