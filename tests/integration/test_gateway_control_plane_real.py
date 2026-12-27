"""Opt-in end-to-end gateway checks for pinned control-plane budget requests."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import Mapping
from dataclasses import replace
from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from agents.refund.contracts import CustomerId, TenantId, TrustedContext
from agents.refund.evaluation import build_refund_evaluation_dataset
from agents.refund.execution import RefundExecutionEngine
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.gateway import REFUND_PROMPT, REFUND_PROMPT_CONTENT
from services.control_plane.contracts import (
    BudgetPolicySpec,
    ControlPlaneSnapshot,
    ModelAccessPolicy,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.prompt_versioning import (
    PromptLifecycleAuthority,
    PromptVersionManager,
)
from services.control_plane.repository import ControlPlaneRepository
from services.evaluation.contracts import EvaluationRunConfig, RunId
from services.evaluation.integration import adapt_run_result
from services.evaluation.persistence import (
    EvaluationPersistenceStore,
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)
from services.evaluation.runner import EvaluationRunner
from services.gateway.accounting.budget import BudgetAttemptAccounting, BudgetReservationService
from services.gateway.api.eval_hooks import EvaluationPolicy
from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam, Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_eligibility import (
    CachePermissionPolicy,
    CacheReuseAssessment,
    StaticCachePermissionResolver,
)
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.cache_storage import RedisCompletionCache
from services.gateway.guardrails.integration import (
    GuardrailGatewayIntegration,
    StaticCacheReuseResolver,
    StaticPromptIdentityResolver,
)
from services.gateway.guardrails.pii import (
    PIIProtectionMode,
    PIIProtectionPolicy,
    StaticPIIProtectionPolicyResolver,
)
from services.gateway.guardrails.policy import (
    GuardrailPolicySnapshot,
    StaticGuardrailPolicyResolver,
)
from services.gateway.guardrails.streaming_compatibility import (
    StaticStreamingProtectionRequirementResolver,
    StreamingProtectionRequirement,
)
from services.gateway.main import create_app
from services.gateway.observability.metrics import ProviderMetrics
from services.gateway.observability.persistence import (
    TracePersistenceConfig,
    TracePersistenceError,
)
from services.gateway.observability.queue import BoundedTraceQueue
from services.gateway.observability.retrieval import TraceRetrievalConfig
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderTimeoutError
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.backoff import RetryPolicy
from services.gateway.routing.executor import ExecutionPolicy
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys

_PEPPER = SecretStr("synthetic-control-plane-pepper-32-bytes")
_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=False,
    streamed_tool_calls=False,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)


class SyntheticGatewayAdapter(ProviderAdapter):
    def __init__(
        self,
        name: str = "gemini",
        model: str = "gemini-model",
        *,
        price: Decimal = Decimal("1"),
        failures: int = 0,
        refund_evaluation: bool = False,
    ) -> None:
        self._name = name
        self._model = model
        self.price = price
        self.failures = failures
        self.refund_evaluation = refund_evaluation
        self.calls: list[tuple[str, object]] = []

    @property
    def name(self) -> str:
        return self._name

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {self._model: _CAPABILITIES}

    async def complete(self, request, *, model):
        self.calls.append(("complete", request))
        if self.refund_evaluation:
            user_text = request.messages[-1].content or ""
            scenarios = (
                ("ineligible synthetic refund", "ineligible"),
                ("eligible synthetic refund", "eligible"),
                ("unknown synthetic order", "unknown-order"),
                ("unauthorized synthetic order", "unauthorized-order"),
                ("duplicate synthetic refund", "duplicate-refund"),
                ("invalid synthetic tool arguments", "invalid-tool-arguments"),
            )
            if "provider timeout" in user_text:
                raise ProviderTimeoutError(self.name)
            answer = next((label for prompt, label in scenarios if prompt in user_text), None)
            if answer is None:
                raise AssertionError("budget denial must happen before provider invocation")
            return ChatCompletionResponse.model_validate(
                {
                    "id": "synthetic-refund-evaluation",
                    "object": "chat.completion",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": answer},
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
        if self.failures:
            self.failures -= 1
            raise ProviderTimeoutError(self.name)
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-control-plane",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "synthetic result"},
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
        self.calls.append(("stream", request))
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-control-plane-stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {"content": "synthetic"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )
        yield ChatCompletionChunk.model_validate(
            {
                "id": "synthetic-control-plane-stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": 2,
                    "completion_tokens": 1,
                    "total_tokens": 3,
                },
            }
        )


class ToolCapabilityAdapter(SyntheticGatewayAdapter):
    def __init__(self, *args, function_tools: bool, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._function_tools = function_tools

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {
            self._model: replace(
                _CAPABILITIES,
                function_tools=self._function_tools,
                streamed_tool_calls=self._function_tools,
            )
        }


def _configured() -> tuple[RedisFoundation, RedisKeys]:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis integration")
    namespace = f"tomato:test:v1:gwcp_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    return RedisFoundation.create(options), RedisKeys(namespace)


async def _make_app(
    foundation: RedisFoundation,
    team_id: str,
    adapters: tuple[SyntheticGatewayAdapter, ...],
    *,
    budget_inr: str = "1.00",
    budget_overrides: Mapping[str, str] | None = None,
    additional_teams: tuple[Team, ...] = (),
    prompt_identity: PromptIdentity | None = None,
    prompt_definitions: tuple[PromptDefinition, ...] = (),
    execution_policy: ExecutionPolicy | None = None,
    model_access: ModelAccessPolicy | None = None,
    guardrail_integration: GuardrailGatewayIntegration | None = None,
    trace_queue: BoundedTraceQueue | None = None,
    trace_persistence: TracePersistenceConfig | None = None,
    trace_retrieval: TraceRetrievalConfig | None = None,
    provider_metrics: ProviderMetrics | None = None,
    enable_eval_hooks: bool = False,
    evaluation_database_path: str = "evaluation.sqlite3",
):
    team = Team(team_id, "Synthetic control-plane team")
    teams = (team, *additional_teams)
    budget_policies = {
        current.team_id: BudgetPolicySpec.from_inr(
            team_id=current.team_id,
            rpm=100,
            budget_inr=(budget_overrides or {}).get(current.team_id, budget_inr),
            version="budget-v1",
            accounting_required=True,
        )
        for current in teams
    }
    budget_policy = budget_policies[team_id]
    targets = tuple(
        ResolvedTarget(adapter.name, next(iter(adapter.model_capabilities))) for adapter in adapters
    )
    team_records = tuple(
        TeamConfigRecord(
            team_id=current.team_id,
            name=current.name,
            active=True,
            version="team-v1",
            default_target=targets[0],
            routing_policy=RoutingPolicy("cheapest"),
            budget_policy=budget_policies[current.team_id],
            model_access=model_access,
            cache_permission=(
                CachePermissionPolicy(current.team_id, True, "v1")
                if guardrail_integration is not None and guardrail_integration.cache_enabled
                else None
            ),
            prompt_binding=(
                PromptBinding(prompt_identity) if prompt_identity is not None else None
            ),
        )
        for current in teams
    )
    team_record = team_records[0]
    provider_records = tuple(
        ProviderModelRecord(
            target=target,
            capabilities=adapter.model_capabilities[target.model],
            profile=ModelProfile(
                target,
                input_inr_per_million_tokens=adapter.price,
                output_inr_per_million_tokens=adapter.price,
                metadata_provenance="synthetic-control-plane-test",
            ),
            accounting_eligible=True,
        )
        for adapter, target in zip(adapters, targets, strict=True)
    )
    snapshot = ControlPlaneSnapshot.from_records(
        version="snapshot-v1",
        teams=list(team_records),
        providers=list(provider_records),
    )
    repository = ControlPlaneRepository(snapshot)
    prompt_registry = PromptRegistry()
    for definition in prompt_definitions:
        prompt_registry.register(definition)
    auth_repository = InMemoryAuthRepository()
    for current in teams:
        await auth_repository.create_team(current)
    providers = ProviderRegistry()
    for adapter in adapters:
        providers.register(adapter)
    settings = Settings(
        _env_file=None,
        api_key_pepper=_PEPPER,
        enable_eval_hooks=enable_eval_hooks,
        evaluation_database_path=evaluation_database_path,
        enable_redis_foundation=True,
        redis_url=foundation.options.url,
        redis_accounting_namespace=foundation.options.namespace,
    )
    app = create_app(
        settings=settings,
        auth_repository=auth_repository,
        provider_registry=providers,
        control_plane_repository=repository,
        prompt_registry=prompt_registry,
        accounting=BudgetAttemptAccounting(BudgetReservationService(foundation)),
        accounting_enforcement_active=True,
        accounting_eligibility=lambda _target: True,
        execution_policy=execution_policy,
        redis_client=foundation._client,
        guardrail_integration=guardrail_integration,
        trace_queue=trace_queue,
        trace_persistence=trace_persistence,
        trace_retrieval=trace_retrieval,
        provider_metrics=provider_metrics,
    )
    return app, team, team_record, provider_records, budget_policy, repository


async def _cleanup(
    foundation: RedisFoundation,
    keys: RedisKeys,
    team_id: str,
    key_id: str | None = None,
) -> None:
    values = [keys.team_accounting(team_id).value]
    if key_id is not None:
        values.append(keys.rate_history(key_id).value)
    await foundation._client.delete(*values)
    await foundation.aclose()


def _headers(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


def _payload(*, stream: bool = False) -> dict[str, object]:
    return {
        "model": "auto",
        "stream": stream,
        "messages": [{"role": "user", "content": "synthetic request"}],
    }


def _cache_integration(foundation: RedisFoundation, team_id: str):
    cache = RedisCompletionCache(foundation)
    guardrail_policy = GuardrailPolicySnapshot.create(
        team_id=team_id,
        source_version=1,
        blocked_topics=(),
    )
    pii_policy = PIIProtectionPolicy.create(team_id=team_id, mode=PIIProtectionMode.MASK)
    prompt_identity = PromptIdentity("cache-prompt", "v1")
    integration = GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver({team_id: guardrail_policy}),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii_policy}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii_policy}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                team_id: StreamingProtectionRequirement(
                    team_id=team_id,
                    output_protection="not_required",
                    authority="synthetic-cache-test",
                    version=1,
                    pii_policy=None,
                )
            }
        ),
        cache_permission_resolver=StaticCachePermissionResolver(
            {team_id: CachePermissionPolicy(team_id, True, "v1")}
        ),
        cache_reuse_resolver=StaticCacheReuseResolver(
            {
                team_id: CacheReuseAssessment(
                    team_id,
                    "reusable",
                    "synthetic-cache-test",
                    "v1",
                )
            }
        ),
        prompt_identity_resolver=StaticPromptIdentityResolver({team_id: prompt_identity}),
        cache=cache,
        cache_enabled=True,
    )
    return integration, cache


@pytest.mark.asyncio
async def test_real_gateway_budget_denial_prevents_provider_invocation_and_reservation() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter()
    refund_engine = RefundExecutionEngine(build_synthetic_order_fixtures())
    (
        app,
        team,
        _,
        _,
        budget_policy,
        _,
    ) = await _make_app(foundation, team_id, (adapter,), budget_inr="0.00")
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        found = await service._read(team_id)
        assert response.status_code == 402
        assert response.json()["error"]["code"] == "budget_exceeded"
        assert adapter.calls == []
        assert (
            refund_engine.refund_records(
                TrustedContext(TenantId(team_id), CustomerId("customer-a"))
            )
            == ()
        )
        assert found is not None
        assert found[0].reservation_count == 0
        assert found[0].held_units == 0
        assert len(found[1]) == 7
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_refund_evaluation_runs_all_cases_through_gateway_and_persists_actual_evidence(
    tmp_path,
) -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter(refund_evaluation=True)
    evaluation_database = str(tmp_path / "refund-evaluation-hooks.sqlite3")
    app, team, _team_record, _providers, budget_policy, _repository = await _make_app(
        foundation,
        team_id,
        (adapter,),
        budget_inr="0.01",
        prompt_identity=REFUND_PROMPT,
        prompt_definitions=(PromptDefinition(REFUND_PROMPT, REFUND_PROMPT_CONTENT),),
        enable_eval_hooks=True,
        evaluation_database_path=evaluation_database,
    )
    service = BudgetReservationService(foundation)
    key_id = None
    try:
        await foundation.check_connectivity()
        await service.initialize(
            team_id,
            budget_policy.initial_budget_units,
            provisioning_authorized=True,
        )
        async with app.router.lifespan_context(app):
            app.state.eval_policy_store.store(team_id, EvaluationPolicy(100, 1, ()))
            issued = await app.state.auth_service.issue_key(team_id)
            key_id = issued.record.key_id
            evaluation_target = ResolvedTarget(adapter.name, next(iter(adapter.model_capabilities)))
            dataset = build_refund_evaluation_dataset(model=evaluation_target.model)
            config = EvaluationRunConfig(
                RunId.new(),
                AuthenticatedTeam(team_id, team.name, issued.record.key_id),
                dataset.dataset_id,
                dataset.version,
                dataset.digest,
                requested_target=evaluation_target,
                requested_prompt=REFUND_PROMPT,
                cache_mode="evaluation_bypass",
                concurrency=1,
            )

            runner = EvaluationRunner(
                config,
                dataset,
                gateway_origin="http://127.0.0.1:8080",
                credential=SecretStr(issued.reveal_for_delivery()),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            )
            run_result = await runner.run()
            results, summary = adapt_run_result(config, dataset, run_result)
            persisted = PersistedEvaluationRun(
                config.run_id,
                dataset.dataset_id,
                dataset.version,
                dataset.digest,
                run_result.status,
                config.cache_mode,
                tuple(
                    PersistedEvaluationCase(
                        order,
                        case_result,
                        (
                            execution.record.receipt.financial.status
                            if execution.record.receipt is not None
                            else "unknown"
                        ),
                    )
                    for order, (case_result, execution) in enumerate(
                        zip(results, run_result.cases, strict=True),
                        start=1,
                    )
                ),
                team_id,
                summary,
            )
            with EvaluationPersistenceStore(
                str(tmp_path / "refund-evaluation-results.sqlite3")
            ) as evaluation_store:
                evaluation_store.save_run(team_id, persisted, summary)
                loaded = evaluation_store.get_run(team_id, config.run_id)
                loaded_summary = evaluation_store.get_run_summary(team_id, config.run_id)

        assert run_result.status == "completed"
        assert len(run_result.cases) == 8
        assert [case.record.case_id for case in run_result.cases] == [
            case.case_id.value for case in dataset.cases
        ]
        assert all(case.record.receipt is not None for case in run_result.cases), [
            (
                case.record.case_id,
                case.record.outcome,
                case.record.failure_category,
                case.record.receipt is not None,
            )
            for case in run_result.cases
        ]
        assert all(
            case.record.receipt.evidence.resolved_prompt == REFUND_PROMPT
            for case in run_result.cases
            if case.record.receipt is not None
        )
        assert [result.score_basis_points for result in results[:6]] == [10_000] * 6
        assert [result.outcome.value for result in results[6:]] == [
            "infrastructure_error",
            "infrastructure_error",
        ]
        assert [run_result.cases[index].record.failure_category for index in (6, 7)] == [
            "provider",
            "accounting",
        ]
        assert summary.passed_cases == 6
        assert summary.infrastructure_errors == 2
        assert len(loaded.cases) == 8
        assert loaded_summary.passed_cases == 6
        assert loaded_summary.infrastructure_errors == 2
        assert (
            sum(
                1 for _, request in adapter.calls if request.messages[-1].content == "budget denial"
            )
            == 0
        )
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_success_uses_redis_reservation_and_settlement() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter()
    (
        app,
        team,
        _,
        _,
        budget_policy,
        _,
    ) = await _make_app(foundation, team_id, (adapter,))
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        found = await service._read(team_id)
        assert response.status_code == 200, response.text
        assert [call[0] for call in adapter.calls] == ["complete"]
        assert found is not None
        assert found[0].reservation_count == 1
        assert found[0].held_units == 0
        assert found[0].settled_units > 0
        attempts = [json.loads(value) for name, value in found[1].items() if name.startswith("a:")]
        assert len(attempts) == 1
        assert attempts[0]["status"] == "SETTLED"
        assert attempts[0]["generation"] == found[0].generation
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_retries_and_fallback_keep_one_captured_budget_identity() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    first = SyntheticGatewayAdapter(failures=2)
    fallback = SyntheticGatewayAdapter(
        name="groq",
        model="groq-model",
        price=Decimal("2"),
    )
    policy = ExecutionPolicy(
        retry=RetryPolicy(
            max_attempts=2,
            base_delay_seconds=0.001,
            max_backoff_seconds=0.001,
        ),
        max_total_attempts=4,
    )
    (
        app,
        team,
        _,
        _,
        budget_policy,
        _,
    ) = await _make_app(foundation, team_id, (first, fallback), execution_policy=policy)
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            authenticated = AuthenticatedTeam(team_id, team.name, key_id)
            effective, context = await app.state.gateway_control_plane.resolve_request(
                authenticated,
                ChatCompletionRequest.model_validate(_payload()),
                budget_service=app.state.budget_reservation_service,
            )
            _, ranked = app.state.gateway_control_plane.plan(
                effective,
                context,
                app.state.provider_registry,
                accounting_required=True,
            )
            assert [item.target.provider for item in ranked.candidates] == ["gemini", "groq"]

            captured_state = {}

            async def capture_scope(scope, receive, send):
                try:
                    await app(scope, receive, send)
                finally:
                    if scope["type"] == "http":
                        captured_state.update(scope.get("state", {}))

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=capture_scope), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        found = await service._read(team_id)
        assert response.status_code == 200, response.text
        assert [call[0] for call in first.calls] == ["complete", "complete"]
        assert [call[0] for call in fallback.calls] == ["complete"]
        assert found is not None
        attempts = [json.loads(value) for name, value in found[1].items() if name.startswith("a:")]
        assert len(attempts) == 3
        assert {item["generation"] for item in attempts} == {found[0].generation}
        assert sorted(item["status"] for item in attempts) == [
            "SETTLED",
            "UNCERTAIN",
            "UNCERTAIN",
        ]
        actual_attempts = captured_state["_tomato_execution_evidence"]["attempts"]
        assert all(item.actual_attempt is not None for item in actual_attempts)
        actual_attempt_ids = [item.actual_attempt.attempt_id.value for item in actual_attempts]
        assert len(actual_attempt_ids) == 3
        assert len(set(actual_attempt_ids)) == 3
        assert context.budget_identity.generation not in actual_attempt_ids
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_policy_denial_cannot_be_bypassed_by_cached_response(
    monkeypatch,
) -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter()
    integration, cache = _cache_integration(foundation, team_id)
    app, team, team_record, provider_records, budget_policy, repository = await _make_app(
        foundation,
        team_id,
        (adapter,),
        guardrail_integration=integration,
    )
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        original_get = cache.get
        cache_reads = []

        async def counted_get(**kwargs):
            cache_reads.append(kwargs)
            return await original_get(**kwargs)

        monkeypatch.setattr(cache, "get", counted_get)
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                accepted = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )
                assert accepted.status_code == 200, accepted.text
                assert len(cache_reads) == 1
                stored = await original_get(**cache_reads[0])
                assert stored.status == "hit"

                denied_team = replace(
                    team_record,
                    version="team-v2",
                    default_target=None,
                    model_access=ModelAccessPolicy(allowed_providers=frozenset()),
                )
                denied_snapshot = ControlPlaneSnapshot.from_records(
                    version="snapshot-v2",
                    teams=[denied_team],
                    providers=list(provider_records),
                )
                repository.activate_snapshot(
                    denied_snapshot,
                    expected_version="snapshot-v1",
                )
                cache_reads.clear()
                denied = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )
                explicit_payload = _payload()
                explicit_payload["model"] = "gemini-model"
                denied_explicit = await client.post(
                    "/v1/chat/completions",
                    json=explicit_payload,
                    headers=_headers(issued.reveal_for_delivery()),
                )

        assert denied.status_code == denied_explicit.status_code == 503
        assert denied.json()["error"]["code"] == "no_eligible_provider"
        assert denied_explicit.json()["error"]["code"] in {
            "no_eligible_provider",
            "chat_unavailable",
        }
        assert cache_reads == []
        assert [call[0] for call in adapter.calls] == ["complete"]
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_prompt_version_change_separates_cached_responses() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    identity_v1 = PromptIdentity("assistant", "cache-v1")
    identity_v2 = PromptIdentity("assistant", "cache-v2")
    prompt_v1 = "synthetic cache prompt version one"
    prompt_v2 = "synthetic cache prompt version two"
    definitions = (
        PromptDefinition(identity_v1, prompt_v1),
        PromptDefinition(identity_v2, prompt_v2),
    )
    adapter = SyntheticGatewayAdapter()
    integration, _ = _cache_integration(foundation, team_id)
    app, team, team_record, provider_records, budget_policy, repository = await _make_app(
        foundation,
        team_id,
        (adapter,),
        prompt_identity=identity_v1,
        prompt_definitions=definitions,
        guardrail_integration=integration,
    )
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                first = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )
                replacement_team = replace(
                    team_record,
                    version="team-v2",
                    prompt_binding=PromptBinding(identity_v2),
                )
                replacement = ControlPlaneSnapshot.from_records(
                    version="snapshot-v2",
                    teams=[replacement_team],
                    providers=list(provider_records),
                )
                outcome = repository.activate_snapshot(
                    replacement,
                    expected_version="snapshot-v1",
                )
                second = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        assert first.status_code == second.status_code == 200
        assert outcome.status == "activated"
        assert [call[1].messages[0].content for call in adapter.calls] == [
            prompt_v1,
            prompt_v2,
        ]
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_fallback_invokes_only_capability_eligible_targets() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    first = ToolCapabilityAdapter(failures=1, function_tools=True)
    fallback = ToolCapabilityAdapter(
        name="groq",
        model="groq-model",
        price=Decimal("2"),
        function_tools=True,
    )
    excluded = ToolCapabilityAdapter(
        name="openai",
        model="unsupported-tools-model",
        price=Decimal("0"),
        function_tools=False,
    )
    policy = ExecutionPolicy(
        retry=RetryPolicy(max_attempts=1, base_delay_seconds=0.001, max_backoff_seconds=0.001),
        max_total_attempts=3,
    )
    app, team, _, _, budget_policy, _ = await _make_app(
        foundation,
        team_id,
        (first, fallback, excluded),
        execution_policy=policy,
    )
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            payload = _payload()
            payload["tools"] = [
                {
                    "type": "function",
                    "function": {"name": "lookup", "parameters": {"type": "object"}},
                }
            ]
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=payload,
                    headers=_headers(issued.reveal_for_delivery()),
                )

        assert response.status_code == 200, response.text
        assert [call[0] for call in first.calls] == ["complete"]
        assert [call[0] for call in fallback.calls] == ["complete"]
        assert excluded.calls == []
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_lifecycle_active_pointer_does_not_rewrite_pinned_prompt() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    identity_v1 = PromptIdentity("assistant", "v1")
    identity_v2 = PromptIdentity("assistant", "v2")
    definitions = (
        PromptDefinition(identity_v1, "synthetic pinned prompt version one"),
        PromptDefinition(identity_v2, "synthetic lifecycle-active prompt version two"),
    )
    adapter = SyntheticGatewayAdapter()
    app, team, _, _, budget_policy, repository = await _make_app(
        foundation,
        team_id,
        (adapter,),
        prompt_identity=identity_v1,
        prompt_definitions=definitions,
    )
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            authenticated = AuthenticatedTeam(team_id, team.name, key_id)
            registry = app.state.gateway_control_plane._prompt_registry
            authority = PromptLifecycleAuthority()
            manager = PromptVersionManager(registry, global_authority=authority)
            for identity in (identity_v1, identity_v2):
                assert (
                    manager.adopt_version(identity, authenticated, authority=authority).status
                    == "adopted"
                )
            manager.activate("assistant", identity_v1, authenticated, authority=authority)
            active = manager.activate("assistant", identity_v2, authenticated, authority=authority)
            assert active.status == "activated"

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response_after_activation = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )
                rollback = manager.rollback(
                    "assistant",
                    identity_v1,
                    authenticated,
                    authority=authority,
                )
                response_after_rollback = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        assert response_after_activation.status_code == response_after_rollback.status_code == 200
        assert rollback.status == "rolled_back"
        assert [call[1].messages[0].content for call in adapter.calls] == [
            definitions[0].content,
            definitions[0].content,
        ]
        assert manager.get_active_reference("assistant", authenticated).identity == identity_v1
        assert repository.require_snapshot().teams[team_id].prompt_binding.identity == identity_v1
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_trace_submission_failure_preserves_provider_and_settlement(
    tmp_path,
    monkeypatch,
) -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter()
    queue = BoundedTraceQueue()
    persistence = TracePersistenceConfig(
        str(tmp_path / "control-plane-traces.db"),
        collection_interval_seconds=0.01,
        busy_timeout_seconds=0.1,
        retry_delay_seconds=0.01,
        shutdown_deadline_seconds=2.0,
    )
    app, team, _, _, budget_policy, _ = await _make_app(
        foundation,
        team_id,
        (adapter,),
        trace_queue=queue,
        trace_persistence=persistence,
    )
    key_id = None
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )

        def fail_submission(_event):
            raise RuntimeError("synthetic trace sink failure")

        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            monkeypatch.setattr(queue, "submit", fail_submission)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        found = await service._read(team_id)
        assert response.status_code == 200
        assert [call[0] for call in adapter.calls] == ["complete"]
        assert found is not None
        assert found[0].held_units == 0
        assert found[0].settled_units > 0
        assert any(
            '"status":"SETTLED"' in value
            for name, value in found[1].items()
            if name.startswith("a:")
        )
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_trace_persistence_failure_preserves_provider_and_settlement(
    tmp_path,
    monkeypatch,
) -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    adapter = SyntheticGatewayAdapter()
    queue = BoundedTraceQueue()
    persistence = TracePersistenceConfig(
        str(tmp_path / "control-plane-persistence-failure.db"),
        collection_interval_seconds=0.01,
        busy_timeout_seconds=0.1,
        retry_delay_seconds=0.01,
        shutdown_deadline_seconds=2.0,
    )
    app, team, _, _, budget_policy, _ = await _make_app(
        foundation,
        team_id,
        (adapter,),
        trace_queue=queue,
        trace_persistence=persistence,
    )
    key_id = None
    persistence_failed = asyncio.Event()
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            worker = app.state.trace_persistence_worker

            async def fail_batch_write(_payloads):
                persistence_failed.set()
                raise TracePersistenceError("permanent_failure")

            monkeypatch.setattr(worker._store, "write_batch_async", fail_batch_write)
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )
            await asyncio.wait_for(persistence_failed.wait(), timeout=2.0)

        found = await service._read(team_id)
        assert response.status_code == 200
        assert [call[0] for call in adapter.calls] == ["complete"]
        assert found is not None
        assert found[0].held_units == 0
        assert found[0].settled_units > 0
    finally:
        await _cleanup(foundation, keys, team_id, key_id)


@pytest.mark.asyncio
async def test_real_gateway_inflight_request_keeps_captured_snapshot_after_activation() -> None:
    foundation, keys = _configured()
    team_id = f"team_{uuid.uuid4().hex}"
    identity_v1 = PromptIdentity("assistant", "v1")
    identity_v2 = PromptIdentity("assistant", "v2")
    definitions = (
        PromptDefinition(identity_v1, "synthetic prompt version one"),
        PromptDefinition(identity_v2, "synthetic prompt version two"),
    )
    adapter = SyntheticGatewayAdapter()
    app, team, team_record, provider_records, budget_policy, repository = await _make_app(
        foundation,
        team_id,
        (adapter,),
        prompt_identity=identity_v1,
        prompt_definitions=definitions,
    )
    key_id = None
    task = None
    release_reconciliation = asyncio.Event()
    reconciliation_started = asyncio.Event()
    try:
        service = BudgetReservationService(foundation)
        await foundation.check_connectivity()
        await service.initialize(
            team_id, budget_policy.initial_budget_units, provisioning_authorized=True
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key(team.team_id)
            key_id = issued.record.key_id
            app_budget_service = app.state.budget_reservation_service
            original_reconcile = app_budget_service.reconcile_limit
            team_resolver = app.state.gateway_control_plane._team_resolver
            original_capture = team_resolver.capture_snapshot
            captured_versions = []

            def record_capture():
                snapshot = original_capture()
                captured_versions.append(snapshot.version)
                return snapshot

            async def delayed_reconcile(request_team_id, expected_limit_units):
                result = await original_reconcile(request_team_id, expected_limit_units)
                reconciliation_started.set()
                await release_reconciliation.wait()
                return result

            app_budget_service.reconcile_limit = delayed_reconcile
            team_resolver.capture_snapshot = record_capture

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                task = asyncio.create_task(
                    client.post(
                        "/v1/chat/completions",
                        json=_payload(),
                        headers=_headers(issued.reveal_for_delivery()),
                    )
                )
                await asyncio.wait_for(reconciliation_started.wait(), timeout=3)
                before_activation = await service._read(team_id)
                replacement_team = replace(
                    team_record,
                    version="team-v2",
                    prompt_binding=PromptBinding(identity_v2),
                )
                replacement = ControlPlaneSnapshot.from_records(
                    version="snapshot-v2",
                    teams=[replacement_team],
                    providers=list(provider_records),
                )
                outcome = repository.activate_snapshot(replacement, expected_version="snapshot-v1")
                after_activation = await service._read(team_id)
                release_reconciliation.set()
                first_response = await task
                task = None
                app_budget_service.reconcile_limit = original_reconcile
                next_response = await client.post(
                    "/v1/chat/completions",
                    json=_payload(),
                    headers=_headers(issued.reveal_for_delivery()),
                )

        assert outcome.status == "activated"
        assert before_activation is not None
        assert after_activation == before_activation
        assert first_response.status_code == next_response.status_code == 200
        assert captured_versions == ["snapshot-v1", "snapshot-v2"]
        requests = [call[1] for call in adapter.calls]
        assert requests[0].messages[0].content == definitions[0].content
        assert requests[1].messages[0].content == definitions[1].content
    finally:
        release_reconciliation.set()
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        await _cleanup(foundation, keys, team_id, key_id)
