"""Opt-in Redis-backed accounting evidence for evaluation gateway requests."""

from __future__ import annotations

import json
import os
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    BudgetPolicySpec,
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
from services.evaluation.runner import EvaluationRunner
from services.gateway.accounting.budget import (
    BudgetAttemptAccounting,
    BudgetReservationService,
    ReservationId,
    ReservationRequest,
    UncertainEvidence,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.eval_hooks import EvaluationPolicy
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionResponse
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
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys

_PEPPER = SecretStr("synthetic-evaluation-redis-pepper-at-least-32")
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


class RedisSyntheticAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.calls = 0

    @property
    def name(self) -> str:
        return "redis-synthetic"

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {"redis-model": _CAPABILITIES}

    async def complete(self, request, *, model):
        self.calls += 1
        return ChatCompletionResponse.model_validate(
            {
                "id": "redis-synthetic-result",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "synthetic"},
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
                "id": "redis-synthetic-stream",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": model,
                "choices": [],
            }
        )


def _foundation() -> tuple[RedisFoundation, RedisKeys]:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis integration")
    namespace = f"tomato:test:v1:eval_{uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    return RedisFoundation.create(options), RedisKeys(namespace)


async def _cleanup(
    foundation: RedisFoundation,
    keys: RedisKeys,
    team_ids: tuple[str, ...],
    key_id: str | None,
) -> None:
    owned_keys = [keys.team_accounting(team_id).value for team_id in team_ids]
    if key_id is not None:
        owned_keys.append(keys.rate_history(key_id).value)
    await foundation._client.delete(*owned_keys)
    await foundation.aclose()


async def _app_for_budget(
    foundation,
    team_id: str,
    budget_inr: str,
    *,
    guardrail_integration: GuardrailGatewayIntegration | None = None,
):
    team = Team(team_id, "Redis evaluation team")
    target = ResolvedTarget("redis-synthetic", "redis-model")
    adapter = RedisSyntheticAdapter()
    budget_policy = BudgetPolicySpec.from_inr(
        team_id=team_id,
        rpm=100,
        budget_inr=budget_inr,
        version="budget-v1",
        accounting_required=True,
    )
    team_record = TeamConfigRecord(
        team_id=team_id,
        name=team.name,
        active=True,
        version="team-v1",
        default_target=target,
        routing_policy=RoutingPolicy("cheapest"),
        model_access=ModelAccessPolicy(allowed_models=frozenset({target})),
        budget_policy=budget_policy,
    )
    profile = ModelProfile(
        target,
        Decimal("1"),
        Decimal("1"),
        metadata_provenance="synthetic-redis-evaluation",
    )
    provider_record = ProviderModelRecord(
        target,
        _CAPABILITIES,
        profile=profile,
        accounting_eligible=True,
    )
    repository = ControlPlaneRepository(
        ControlPlaneSnapshot.from_records(
            version="snapshot-v1",
            teams=[team_record],
            providers=[provider_record],
        )
    )
    auth_repository = InMemoryAuthRepository()
    await auth_repository.create_team(team)
    providers = ProviderRegistry()
    providers.register(adapter)
    app = create_app(
        settings=Settings(
            _env_file=None,
            api_key_pepper=_PEPPER,
            enable_eval_hooks=True,
            enable_redis_foundation=True,
            redis_url=foundation.options.url,
            redis_accounting_namespace=foundation.options.namespace,
        ),
        auth_repository=auth_repository,
        provider_registry=providers,
        control_plane_repository=repository,
        prompt_registry=PromptRegistry(),
        accounting=BudgetAttemptAccounting(BudgetReservationService(foundation)),
        accounting_enforcement_active=True,
        accounting_eligibility=lambda _target: True,
        redis_client=foundation._client,
        guardrail_integration=guardrail_integration,
    )
    return app, team, target, adapter, budget_policy


def _dataset() -> EvaluationDataset:
    return EvaluationDataset(
        DatasetId("redis-evaluation"),
        DatasetVersion("v1"),
        [
            EvaluationCase(
                CaseId("case-1"),
                {
                    "model": "redis-model",
                    "messages": [{"role": "user", "content": "synthetic financial request"}],
                    "max_completion_tokens": 1,
                },
                EvaluatorSpec.builtin("exact_text"),
                "synthetic",
            )
        ],
    )


def _cache_integration(foundation: RedisFoundation, team_id: str) -> GuardrailGatewayIntegration:
    guardrail_policy = GuardrailPolicySnapshot.create(
        team_id=team_id,
        source_version=1,
        blocked_topics=(),
    )
    pii_policy = PIIProtectionPolicy.create(team_id=team_id, mode=PIIProtectionMode.MASK)
    return GuardrailGatewayIntegration(
        guardrail_resolver=StaticGuardrailPolicyResolver({team_id: guardrail_policy}),
        input_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii_policy}),
        output_pii_resolver=StaticPIIProtectionPolicyResolver({team_id: pii_policy}),
        streaming_resolver=StaticStreamingProtectionRequirementResolver(
            {
                team_id: StreamingProtectionRequirement(
                    team_id=team_id,
                    output_protection="not_required",
                    authority="synthetic-evaluation-redis-test",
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
                    "synthetic-evaluation-redis-test",
                    "v1",
                )
            }
        ),
        prompt_identity_resolver=StaticPromptIdentityResolver(
            {team_id: PromptIdentity("evaluation-cache-prompt", "v1")}
        ),
        cache=RedisCompletionCache(foundation),
        cache_enabled=True,
    )


@pytest.mark.asyncio
async def test_real_redis_reservation_requires_captured_limit_and_generation() -> None:
    foundation, keys = _foundation()
    service = BudgetReservationService(foundation)
    team_ids: list[str] = []
    target = ResolvedTarget("synthetic", "identity-model")
    pricing = PricingSnapshot(target, Decimal("1"), Decimal("1"), "synthetic-test")
    try:
        await foundation.check_connectivity()
        matching_team = f"team_{uuid4().hex}"
        team_ids.append(matching_team)
        await service.initialize_new(matching_team, 100, provisioning_authorized=True)
        captured = await service.reconcile_limit(matching_team, 100)
        admitted = await service.reserve(
            ReservationRequest.new(matching_team, AttemptCost(1), pricing),
            expected_limit_units=captured.limit_units,
            expected_generation=captured.generation,
        )
        assert admitted.status == "ADMITTED"

        mismatch_cases = ((101, 100, None), (99, 100, None), (100, 100, "0" * 32))
        for actual_limit, expected_limit, expected_generation in mismatch_cases:
            team_id = f"team_{uuid4().hex}"
            team_ids.append(team_id)
            await service.initialize_new(team_id, actual_limit, provisioning_authorized=True)
            actual = await service.reconcile_limit(team_id, actual_limit)
            before = await service._read(team_id)
            decision = await service.reserve(
                ReservationRequest.new(team_id, AttemptCost(1), pricing),
                expected_limit_units=expected_limit,
                expected_generation=expected_generation or actual.generation,
            )
            after = await service._read(team_id)
            assert decision.status == "LIMIT_MISMATCH"
            assert before == after
            assert after is not None and after[0].reservation_count == 0
            assert after[0].held_units == 0

        missing_team = f"team_{uuid4().hex}"
        team_ids.append(missing_team)
        missing = await service.reserve(
            ReservationRequest.new(missing_team, AttemptCost(1), pricing),
            expected_limit_units=100,
            expected_generation="1" * 32,
        )
        assert missing.status == "MISSING"
    finally:
        await _cleanup(foundation, keys, tuple(team_ids), None)


@pytest.mark.asyncio
async def test_real_gateway_evaluation_bypass_never_reads_or_writes_cache(monkeypatch) -> None:
    foundation, keys = _foundation()
    team_id = f"team_{uuid4().hex}"
    cache = _cache_integration(foundation, team_id)
    app, team, target, adapter, budget_policy = await _app_for_budget(
        foundation,
        team_id,
        "1.00",
        guardrail_integration=cache,
    )
    service = BudgetReservationService(foundation)
    cache_calls = {"get": 0, "put": 0}
    original_get = RedisCompletionCache.get
    original_put = RedisCompletionCache.put

    async def track_get(instance, *args, **kwargs):
        cache_calls["get"] += 1
        return await original_get(instance, *args, **kwargs)

    async def track_put(instance, *args, **kwargs):
        cache_calls["put"] += 1
        return await original_put(instance, *args, **kwargs)

    monkeypatch.setattr(RedisCompletionCache, "get", track_get)
    monkeypatch.setattr(RedisCompletionCache, "put", track_put)
    key_id = None
    try:
        await foundation.check_connectivity()
        await service.initialize_new(
            team_id,
            budget_policy.initial_budget_units,
            provisioning_authorized=True,
        )
        dataset = _dataset()
        async with app.router.lifespan_context(app):
            app.state.eval_policy_store.store(team_id, EvaluationPolicy(100, 0, ()))
            issued = await app.state.auth_service.issue_key(team_id)
            key_id = issued.record.key_id
            runner = EvaluationRunner(
                EvaluationRunConfig(
                    RunId.new(),
                    AuthenticatedTeam(team_id, team.name, key_id),
                    dataset.dataset_id,
                    dataset.version,
                    dataset.digest,
                    requested_target=target,
                    cache_mode="evaluation_bypass",
                ),
                dataset,
                gateway_origin="http://127.0.0.1:8080",
                credential=SecretStr(issued.reveal_for_delivery()),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            )
            result = await runner.run()

        receipt = result.cases[0].record.receipt
        assert result.cases[0].record.outcome == "executed"
        assert result.cases[0].scoring_input is not None
        assert receipt is not None
        assert receipt.cache_mode == "evaluation_bypass"
        assert receipt.evidence.cache_outcome == "bypass"
        assert receipt.cache_population_outcome == "bypass"
        assert cache_calls == {"get": 0, "put": 0}
        assert adapter.calls == 1
    finally:
        await _cleanup(foundation, keys, (team_id,), key_id)


@pytest.mark.asyncio
async def test_real_gateway_cache_hit_has_no_new_provider_attempt_or_expenditure() -> None:
    foundation, keys = _foundation()
    team_id = f"team_{uuid4().hex}"
    integration = _cache_integration(foundation, team_id)
    app, team, target, adapter, budget_policy = await _app_for_budget(
        foundation,
        team_id,
        "1.00",
        guardrail_integration=integration,
    )
    service = BudgetReservationService(foundation)
    key_id = None
    try:
        await foundation.check_connectivity()
        await service.initialize_new(
            team_id,
            budget_policy.initial_budget_units,
            provisioning_authorized=True,
        )
        dataset = _dataset()
        async with app.router.lifespan_context(app):
            app.state.eval_policy_store.store(team_id, EvaluationPolicy(100, 0, ()))
            issued = await app.state.auth_service.issue_key(team_id)
            key_id = issued.record.key_id
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1:8080",
            ) as client:
                ordinary = await client.post(
                    "/v1/chat/completions",
                    json=dataset.cases[0]
                    .request_copy()
                    .model_dump(mode="json", by_alias=True, exclude_unset=True),
                    headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                )
            assert ordinary.status_code == 200
            before = await service._read(team_id)
            runner = EvaluationRunner(
                EvaluationRunConfig(
                    RunId.new(),
                    AuthenticatedTeam(team_id, team.name, key_id),
                    dataset.dataset_id,
                    dataset.version,
                    dataset.digest,
                    requested_target=target,
                ),
                dataset,
                gateway_origin="http://127.0.0.1:8080",
                credential=SecretStr(issued.reveal_for_delivery()),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            )
            result = await runner.run()

        after = await service._read(team_id)
        receipt = result.cases[0].record.receipt
        assert result.cases[0].record.outcome == "executed"
        assert result.cases[0].scoring_input is not None
        assert receipt is not None
        assert receipt.evidence.cache_outcome == "hit"
        assert receipt.evidence.attempts == ()
        assert receipt.successful_attempt_id is None
        assert receipt.usage_provenance == "cache_response"
        assert receipt.financial.status == "complete"
        assert receipt.metrics.settled_expenditure_units == 0
        assert receipt.metrics.pending_liability_units == 0
        assert before == after
        assert adapter.calls == 1
    finally:
        await _cleanup(foundation, keys, (team_id,), key_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(("budget_inr", "expected_provider_calls"), [("1.00", 1), ("0.00", 0)])
async def test_real_gateway_denial_and_success_preserve_redis_financial_evidence(
    budget_inr: str, expected_provider_calls: int
) -> None:
    foundation, keys = _foundation()
    team_id = f"team_{uuid4().hex}"
    app, team, target, adapter, budget_policy = await _app_for_budget(
        foundation, team_id, budget_inr
    )
    service = BudgetReservationService(foundation)
    key_id = None
    try:
        await foundation.check_connectivity()
        await service.initialize_new(
            team_id,
            budget_policy.initial_budget_units,
            provisioning_authorized=True,
        )
        dataset = _dataset()
        async with app.router.lifespan_context(app):
            app.state.eval_policy_store.store(team_id, EvaluationPolicy(100, 0, ()))
            issued = await app.state.auth_service.issue_key(team_id)
            key_id = issued.record.key_id
            runner = EvaluationRunner(
                EvaluationRunConfig(
                    RunId.new(),
                    AuthenticatedTeam(team_id, team.name, key_id),
                    dataset.dataset_id,
                    dataset.version,
                    dataset.digest,
                    requested_target=target,
                ),
                dataset,
                gateway_origin="http://127.0.0.1:8080",
                credential=SecretStr(issued.reveal_for_delivery()),
                allow_insecure_local_origin=True,
                transport=httpx.ASGITransport(app=app),
            )
            result = await runner.run()

        state_and_records = await service._read(team_id)
        assert state_and_records is not None
        state, records = state_and_records
        assert adapter.calls == expected_provider_calls
        if expected_provider_calls:
            receipt = result.cases[0].record.receipt
            assert receipt is not None
            assert receipt.financial.status == "complete"
            assert receipt.metrics.settled_expenditure_units == state.settled_units
            assert receipt.metrics.pending_liability_units == state.held_units == 0
            assert state.settled_units > 0
            reservations = [
                json.loads(value) for name, value in records.items() if name.startswith("a:")
            ]
            assert len(reservations) == 1
            assert reservations[0]["status"] == "SETTLED"
        else:
            record = result.cases[0].record
            assert record.outcome == "infrastructure_error"
            assert record.failure_category == "accounting"
            assert record.receipt is not None
            assert record.receipt.evidence.attempts == ()
            assert state.reservation_count == 0
            assert state.held_units == state.settled_units == 0
            assert not any(name.startswith("a:") for name in records)
            assert not any(name.startswith("o:") for name in records)
    finally:
        await _cleanup(foundation, keys, (team_id,), key_id)


@pytest.mark.asyncio
async def test_real_redis_reconciliation_is_read_only_and_exact_for_large_units() -> None:
    foundation, keys = _foundation()
    team_id = f"team_{uuid4().hex}"
    service = BudgetReservationService(foundation)
    try:
        await foundation.check_connectivity()
        limit = 10**40 + 123
        await service.initialize_new(team_id, limit, provisioning_authorized=True)
        before = await service._read(team_id)
        identity = await service.reconcile_limit(team_id, limit)
        after = await service._read(team_id)
        assert before == after
        assert identity.limit_units == limit
        amount = 10**30 + 7
        target = ResolvedTarget("synthetic", "large-money")
        pricing = PricingSnapshot(target, Decimal("1"), Decimal("1"), "synthetic-test")
        reservation = ReservationRequest.new(team_id, AttemptCost(amount), pricing)
        reserved = await service.reserve(
            reservation,
            expected_limit_units=identity.limit_units,
            expected_generation=identity.generation,
        )
        assert reserved.status == "ADMITTED"
        assert reserved.record is not None
        assert reserved.record.request.amount.units == amount
        in_flight = await service.mark_in_flight(reserved.record, ReservationId.new())
        assert in_flight.status == "NEW"
        assert in_flight.record is not None
        uncertain = await service.uncertain(
            in_flight.record,
            UncertainEvidence(
                team_id,
                identity.generation,
                in_flight.record.request.attempt_id,
                in_flight.record.request.operation_id,
                ReservationId.new(),
                "cancellation",
                "synthetic-redis-test",
            ),
        )
        assert uncertain.status == "UNCERTAIN"
        assert uncertain.record is not None
        after_reserve = await service._read(team_id)
        assert after_reserve is not None
        assert after_reserve[0].held_units == amount
        assert uncertain.record.status == "UNCERTAIN"
        mismatch = await service.reserve(
            ReservationRequest.new(team_id, AttemptCost(1), pricing),
            expected_limit_units=limit - 1,
            expected_generation=identity.generation,
        )
        assert mismatch.status == "LIMIT_MISMATCH"
        assert await service._read(team_id) == after_reserve

        exhausted_team = f"team_{uuid4().hex}"
        await service.initialize_new(exhausted_team, 10, provisioning_authorized=True)
        exhausted_identity = await service.reconcile_limit(exhausted_team, 10)
        first = await service.reserve(
            ReservationRequest.new(exhausted_team, AttemptCost(10), pricing),
            expected_limit_units=10,
            expected_generation=exhausted_identity.generation,
        )
        assert first.status == "ADMITTED"
        before_denial = await service._read(exhausted_team)
        denied = await service.reserve(
            ReservationRequest.new(exhausted_team, AttemptCost(1), pricing),
            expected_limit_units=10,
            expected_generation=exhausted_identity.generation,
        )
        after_denial = await service._read(exhausted_team)
        assert denied.status == "INSUFFICIENT"
        assert before_denial == after_denial

        snapshot_repository = ControlPlaneRepository(
            ControlPlaneSnapshot.from_records(
                version="empty-v1",
                teams=[],
                providers=[],
            )
        )
        activation = snapshot_repository.activate_snapshot(
            ControlPlaneSnapshot.from_records(
                version="empty-v2",
                teams=[],
                providers=[],
            )
        )
        assert activation.status == "activated"
        assert await service._read(team_id) == after_reserve
        assert await service._read(exhausted_team) == after_denial
    finally:
        team_ids = [team_id]
        if "exhausted_team" in locals():
            team_ids.append(exhausted_team)
        await _cleanup(foundation, keys, tuple(team_ids), None)
