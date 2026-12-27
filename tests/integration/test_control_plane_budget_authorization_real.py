"""Opt-in Redis checks for captured control-plane budget identities."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator, Mapping
from decimal import Decimal

import pytest
from pydantic import SecretStr

from services.control_plane.contracts import ControlPlaneSnapshot, TeamConfigRecord
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.accounting.budget import (
    MAX_CUMULATIVE_UNITS,
    BudgetAttemptAccounting,
    BudgetLedgerIdentity,
    BudgetReservationService,
    ReservationRequest,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.estimator import TokenEstimate
from services.gateway.routing.executor import ResilienceExecutor
from services.gateway.routing.models import (
    ModelProfile,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
)
from services.gateway.routing.policies import RankedCandidate, RankedPlan
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.keys import RedisKeys

TARGET = ResolvedTarget("gemini", "synthetic-model")
PRICING = PricingSnapshot(TARGET, Decimal("1"), Decimal("2"), "synthetic-test")
CHAT_REQUEST = ChatCompletionRequest.model_validate(
    {"model": "auto", "messages": [{"role": "user", "content": "synthetic input"}]}
)
_STREAM_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=False,
    streamed_tool_calls=False,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)


class _SyntheticStreamAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.closed = 0

    @property
    def name(self) -> str:
        return TARGET.provider

    @property
    def model_capabilities(self) -> Mapping[str, ModelCapabilities]:
        return {TARGET.model: _STREAM_CAPABILITIES}

    async def complete(self, request, *, model):
        raise AssertionError("stream-only probe invoked completion")

    async def stream(self, request, *, model) -> AsyncIterator[ChatCompletionChunk]:
        try:
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "synthetic-budget-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": "synthetic"},
                            "finish_reason": None,
                        }
                    ],
                }
            )
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "synthetic-budget-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {},
                            "finish_reason": "stop",
                        }
                    ],
                }
            )
        finally:
            self.closed += 1


def _stream_executor(service: BudgetReservationService, adapter: _SyntheticStreamAdapter):
    registry = ProviderRegistry()
    registry.register(adapter)
    candidate = RoutingCandidate(
        ModelProfile(
            TARGET,
            Decimal("1"),
            Decimal("2"),
            metadata_provenance="synthetic-budget-stream",
        ),
        _STREAM_CAPABILITIES,
    )
    discovery = RoutingPlan(RoutingPolicy("cheapest"), (candidate,))
    ranked = RankedPlan(
        discovery,
        TokenEstimate(1, 1),
        (RankedCandidate(candidate, Decimal(0)),),
    )
    executor = ResilienceExecutor(
        registry,
        InMemoryCircuitBreaker(registry),
        accounting=BudgetAttemptAccounting(service),
        accounting_enforcement_active=True,
        accounting_eligibility=lambda _target: True,
    )
    return executor, ranked


def _configured() -> tuple[RedisFoundation, RedisKeys]:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("actual Redis integration requires RUN_REDIS_INTEGRATION=1")
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for actual Redis integration")
    namespace = f"tomato:test:v1:cp_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    foundation = RedisFoundation.create(options)
    return foundation, RedisKeys(namespace)


def _team_id() -> str:
    return f"team_{uuid.uuid4().hex}"


def _team(team_id: str) -> AuthenticatedTeam:
    return AuthenticatedTeam(team_id, "Synthetic team", "synthetic_key")


def _reservation(team_id: str, amount: int) -> ReservationRequest:
    return ReservationRequest.new(team_id, AttemptCost(amount), PRICING)


async def _authorize(
    service: BudgetReservationService,
    team_id: str,
    identity: BudgetLedgerIdentity,
):
    return await BudgetAttemptAccounting(service).authorize(
        _team(team_id),
        CHAT_REQUEST,
        TARGET,
        PRICING,
        expected_limit_units=identity.limit_units,
        expected_generation=identity.generation,
    )


@pytest.mark.asyncio
async def test_real_redis_matching_captured_limit_and_generation_authorizes() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        identity = await service.reconcile_limit(team_id, 10**30)

        decision = await _authorize(service, team_id, identity)

        found = await service._read(team_id)
        assert decision.status == "AUTHORIZED"
        assert found is not None
        assert found[0].reservation_count == 1
        assert found[0].held_units > 0
        assert found[0].generation == identity.generation
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("actual_limit_delta", "expected_limit_delta", "stale_generation"),
    ((1, 0, False), (-1, 0, False), (0, 0, True)),
)
async def test_real_redis_changed_limit_or_generation_fails_without_reservation(
    actual_limit_delta: int,
    expected_limit_delta: int,
    stale_generation: bool,
) -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    baseline = 10**30
    try:
        await foundation.check_connectivity()
        await service.initialize(
            team_id, baseline + actual_limit_delta, provisioning_authorized=True
        )
        found = await service._read(team_id)
        assert found is not None
        generation = "f" * 32 if stale_generation else found[0].generation
        expected = BudgetLedgerIdentity(
            team_id,
            baseline + expected_limit_delta,
            generation,
        )

        decision = await _authorize(service, team_id, expected)

        after = await service._read(team_id)
        assert decision.status == "DENIED"
        assert after is not None
        assert after[0].reservation_count == 0
        assert after[0].held_units == 0
        assert len(after[1]) == 7
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_replacement_between_reconciliation_and_reserve_fails_atomically(
    monkeypatch,
) -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    limit = 10**30
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, limit, provisioning_authorized=True)
        identity = await service.reconcile_limit(team_id, limit)
        original_execute = foundation.execute_script
        replaced = False
        replacement_generation = uuid.uuid4().hex

        async def replace_before_lua(script, script_keys, args):
            nonlocal replaced
            if script.name == "budget_reserve_v1" and not replaced:
                replaced = True
                await foundation._client.hset(
                    key.value,
                    mapping={
                        "limit": str(limit + 1),
                        "generation": replacement_generation,
                    },
                )
            return await original_execute(script, script_keys, args)

        monkeypatch.setattr(foundation, "execute_script", replace_before_lua)
        decision = await _authorize(service, team_id, identity)

        after = await service._read(team_id)
        assert replaced
        assert decision.status == "DENIED"
        assert after is not None
        assert after[0].limit_units == limit + 1
        assert after[0].generation == replacement_generation
        assert after[0].reservation_count == 0
        assert after[0].held_units == 0
        assert len(after[1]) == 7
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_missing_ledger_fails_closed() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    identity = BudgetLedgerIdentity(team_id, 10**30, "a" * 32)
    try:
        await foundation.check_connectivity()

        decision = await _authorize(service, team_id, identity)

        assert decision.status == "UNAVAILABLE"
        assert await foundation._client.exists(key.value) == 0
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_large_monetary_values_remain_exact() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    amount = 10**37 + 123_456_789
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, MAX_CUMULATIVE_UNITS, provisioning_authorized=True)

        decision = await service.reserve(_reservation(team_id, amount))

        found = await service._read(team_id)
        assert decision.status == "ADMITTED"
        assert decision.record is not None
        assert decision.record.request.amount.units == amount
        assert found is not None
        assert found[0].held_units == amount
        assert found[0].limit_units == MAX_CUMULATIVE_UNITS
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_reconciliation_is_read_only_and_failed_auth_preserves_liability() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        reservation = await service.reserve(_reservation(team_id, 7))
        assert reservation.status == "ADMITTED"

        before = await service._read(team_id)
        assert before is not None
        identity = await service.reconcile_limit(team_id, 10**30)
        after_reconcile = await service._read(team_id)
        assert after_reconcile == before
        assert identity.generation == before[0].generation

        stale = BudgetLedgerIdentity(team_id, identity.limit_units, "f" * 32)
        decision = await _authorize(service, team_id, stale)
        after_failure = await service._read(team_id)

        assert decision.status == "DENIED"
        assert after_failure == before
        assert after_failure is not None and after_failure[0].held_units == 7
        assert after_failure[1] == before[1]
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_exhausted_ledger_denies_without_changing_liability() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    limit = 1_000
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, limit, provisioning_authorized=True)
        reserved = await service.reserve(_reservation(team_id, limit))
        assert reserved.status == "ADMITTED"
        identity = await service.reconcile_limit(team_id, limit)
        before = await service._read(team_id)
        assert before is not None

        decision = await _authorize(service, team_id, identity)

        after = await service._read(team_id)
        assert decision.status == "INSUFFICIENT"
        assert after == before
        assert after is not None and after[0].held_units == limit
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_real_redis_stream_cancellation_preserves_captured_identity_liability() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    team = _team(team_id)
    key = keys.team_accounting(team_id)
    adapter = _SyntheticStreamAdapter()
    executor, plan = _stream_executor(service, adapter)
    stream_request = CHAT_REQUEST.model_copy(update={"stream": True})

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        identity = await service.reconcile_limit(team_id, 10**30)
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
            budget_identity=identity,
            budget_required=True,
        )

        first_chunk = await anext(output)
        await output.aclose()

        found = await service._read(team_id)
        assert first_chunk.choices[0].delta.content == "synthetic"
        assert found is not None
        assert found[0].generation == identity.generation
        assert found[0].held_units > 0
        attempt = next(
            json.loads(value) for name, value in found[1].items() if name.startswith("a:")
        )
        assert attempt["status"] == "UNCERTAIN"
        assert attempt["generation"] == identity.generation
        assert adapter.closed == 1
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_snapshot_activation_does_not_mutate_redis_ledger() -> None:
    foundation, keys = _configured()
    service = BudgetReservationService(foundation)
    team_id = _team_id()
    key = keys.team_accounting(team_id)
    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        before = await service._read(team_id)
        assert before is not None

        initial = ControlPlaneSnapshot.from_records(
            version="snapshot-v1",
            teams=[
                TeamConfigRecord(
                    team_id=team_id,
                    name="Synthetic team",
                    active=True,
                    version="team-v1",
                )
            ],
            providers=[],
        )
        replacement = ControlPlaneSnapshot.from_records(
            version="snapshot-v2",
            teams=[
                TeamConfigRecord(
                    team_id=team_id,
                    name="Synthetic team",
                    active=True,
                    version="team-v2",
                )
            ],
            providers=[],
        )
        repository = ControlPlaneRepository(initial)

        outcome = repository.activate_snapshot(replacement, expected_version="snapshot-v1")

        after = await service._read(team_id)
        assert outcome.status == "activated"
        assert repository.require_snapshot() is replacement
        assert after == before
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()
