"""Opt-in actual Redis execution of the standalone budget scripts."""

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator, Mapping
from decimal import Decimal

import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import (
    _INIT,
    _RESERVE,
    _TRANSITION,
    MAX_STATE_VERSION,
    BudgetAttemptAccounting,
    BudgetReservationService,
    NonInvocationProof,
    ReservationId,
    ReservationRequest,
    SettlementDecision,
    SettlementEvidence,
    UncertainEvidence,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.schemas import ChatCompletionChunk, ChatCompletionRequest, TokenUsage
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.circuit_breaker import InMemoryCircuitBreaker
from services.gateway.routing.estimator import TokenEstimate
from services.gateway.routing.executor import ExecutionAccountingError, ResilienceExecutor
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
from shared.redis.scripts import TrustedScript


def configured() -> tuple[RedisFoundation, RedisKeys]:
    url = os.getenv("REDIS_TEST_URL")
    if not url:
        pytest.fail("REDIS_TEST_URL must be set for real Redis integration")
    namespace = f"tomato:test:v1:run_{uuid.uuid4().hex}"
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr(url),
            redis_accounting_namespace=namespace,
        )
    )
    return RedisFoundation.create(options), RedisKeys(namespace)


def request(team: str, amount: int) -> ReservationRequest:
    prices = PricingSnapshot(ResolvedTarget("gemini", "synthetic"), Decimal(1), Decimal(2), "test")
    return ReservationRequest.new(team, AttemptCost(amount), prices)


class SyntheticStreamAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.chunks: list[ChatCompletionChunk] = []
        self.requests: list[ChatCompletionRequest] = []
        self.closed = 0

    @property
    def name(self) -> str:
        return "synthetic"

    @property
    def model_capabilities(self) -> Mapping[str, ModelCapabilities]:
        return {
            "synthetic-model": ModelCapabilities(
                text_chat=True,
                streaming=True,
                function_tools=True,
                streamed_tool_calls=True,
                json_object_output=True,
                json_schema_output=True,
                token_usage_reporting=True,
                streaming_usage_reporting=True,
            )
        }

    async def complete(self, request: ChatCompletionRequest, *, model: str):
        raise AssertionError("non-streaming provider operation was invoked")

    async def stream(
        self, request: ChatCompletionRequest, *, model: str
    ) -> AsyncIterator[ChatCompletionChunk]:
        self.requests.append(request)
        try:
            for item in self.chunks:
                yield item
        finally:
            self.closed += 1


def _stream_chunk(*, finish: str | None = None, usage: TokenUsage | None = None):
    choices = (
        []
        if usage is not None and finish is None
        else [{"index": 0, "delta": {"content": "synthetic"}, "finish_reason": finish}]
    )
    return ChatCompletionChunk(
        id="synthetic-stream",
        object="chat.completion.chunk",
        created=1,
        model="synthetic-model",
        choices=choices,
        usage=usage,
    )


def _stream_executor(
    service: BudgetReservationService,
    adapter: SyntheticStreamAdapter,
    accounting: BudgetAttemptAccounting | None = None,
):
    registry = ProviderRegistry()
    registry.register(adapter)
    target = ResolvedTarget("synthetic", "synthetic-model")
    capabilities = adapter.model_capabilities["synthetic-model"]
    candidate = RoutingCandidate(
        ModelProfile(target, Decimal(1), Decimal(2), metadata_provenance="synthetic-test"),
        capabilities,
    )
    discovered = RoutingPlan(RoutingPolicy("cheapest"), (candidate,))
    ranked = RankedPlan(
        discovered,
        TokenEstimate(1, 1),
        (RankedCandidate(candidate, Decimal(0)),),
    )
    return (
        ResilienceExecutor(
            registry,
            InMemoryCircuitBreaker(registry),
            accounting=accounting or BudgetAttemptAccounting(service),
        ),
        ranked,
    )


@pytest.mark.asyncio
async def test_actual_lua_concurrency_idempotency_isolation_and_large_amounts() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    a, b = keys.team_accounting("team_a"), keys.team_accounting("team_b")
    try:
        await foundation.check_connectivity()
        limit = 10**30
        await service.initialize("team_a", limit, provisioning_authorized=True)
        await service.initialize("team_b", limit, provisioning_authorized=True)
        first, second = request("team_a", limit), request("team_a", limit)
        results = await asyncio.gather(service.reserve(first), service.reserve(second))
        assert sorted(item.status for item in results) == ["ADMITTED", "INSUFFICIENT"]
        winner = first if results[0].admitted else second
        duplicate = await asyncio.gather(service.reserve(winner), service.reserve(winner))
        assert all(item.status == "EXISTING" for item in duplicate)
        assert (await service.reserve(request("team_b", limit))).status == "ADMITTED"
        state = await service._read("team_a")
        assert state is not None and state[0].held_units == limit and state[0].settled_units == 0
        assert await foundation._client.ttl(a.value) == -1
        assert await foundation._client.ttl(b.value) == -1
        assert await foundation._client.hlen(a.value) == 9
        stale = await foundation.execute_script(
            TrustedScript("budget_reserve_v1", _RESERVE, lambda raw: raw),
            (a,),
            (
                "team_a",
                state[0].generation,
                str(limit),
                "0",
                "0",
                "0",
                "0",
                "1",
                str(limit),
                "1",
                "a:" + uuid.uuid4().hex,
                "o:" + uuid.uuid4().hex,
                "stale",
            ),
        )
        assert stale == 0 and await foundation._client.hlen(a.value) == 9
    finally:
        await foundation._client.delete(a.value, b.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_missing_corrupt_and_wrong_type_fail_closed() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        assert (await service.reserve(request("team_a", 1))).status == "MISSING"
        invalid_init = await foundation.execute_script(
            TrustedScript("budget_init_v1", _INIT, lambda raw: raw),
            (key,),
            ("team_a", uuid.uuid4().hex, "01"),
        )
        assert invalid_init == 2 and await foundation._client.exists(key.value) == 0
        await foundation._client.set(key.value, "wrong-type")
        assert (await service.reserve(request("team_a", 1))).status == "CORRUPTED"
        await foundation._client.delete(key.value)
        await service.initialize("team_a", 10, provisioning_authorized=True)
        state = await service._read("team_a")
        assert state is not None
        field = "a:" + uuid.uuid4().hex
        rejected = await foundation.execute_script(
            TrustedScript("budget_reserve_v1", _RESERVE, lambda raw: raw),
            (key,),
            (
                "team_a",
                state[0].generation,
                "10",
                "0",
                "0",
                "0",
                "0",
                "1",
                "1",
                "1",
                field,
                field,
                "record",
            ),
        )
        assert rejected == 2 and await foundation._client.hlen(key.value) == 7
        await foundation._client.hset(key.value, "held", "01")
        assert (await service.reserve(request("team_a", 1))).status == "CORRUPTED"
        assert await foundation._client.hlen(key.value) == 7
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_settlement_uncertain_and_overdrawn_cost() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    overdrawn_key = keys.team_accounting("team_overdrawn")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10**21, provisioning_authorized=True)

        reserved = await service.reserve(request("team_a", 3))
        assert reserved.status == "ADMITTED" and reserved.record is not None
        marked = await service.mark_in_flight(reserved.record, ReservationId.new())
        assert marked.status == "NEW" and marked.record is not None
        usage = TokenUsage(prompt_tokens=100, completion_tokens=100, total_tokens=200)
        evidence = SettlementEvidence(
            "team_a",
            marked.record.generation,
            marked.record.request.attempt_id,
            marked.record.request.operation_id,
            "gemini",
            "synthetic",
            marked.record.request.pricing,
            usage,
            ReservationId.new(),
            "provider_adapter",
        )
        settled = await service.settle(marked.record, evidence)
        assert settled.status == "SETTLED"
        state = settled.state
        assert state is not None
        assert state.settled_units > 0
        assert state.held_units == 0
        assert await foundation._client.ttl(key.value) == -1

        reserved = await service.reserve(request("team_a", 2))
        assert reserved.status == "ADMITTED" and reserved.record is not None
        marked = await service.mark_in_flight(reserved.record, ReservationId.new())
        assert marked.status == "NEW" and marked.record is not None
        uncertain = await service.uncertain(
            marked.record,
            UncertainEvidence(
                "team_a",
                marked.record.generation,
                marked.record.request.attempt_id,
                marked.record.request.operation_id,
                ReservationId.new(),
                "provider_timeout",
                "provider_adapter",
            ),
        )
        assert uncertain.status == "UNCERTAIN"
        state = await service._read("team_a")
        assert state is not None
        assert state[0].held_units == 2

        await service.initialize("team_overdrawn", 10**20, provisioning_authorized=True)
        overdrawn = await service.reserve(request("team_overdrawn", 3))
        assert overdrawn.status == "ADMITTED" and overdrawn.record is not None
        in_flight = await service.mark_in_flight(overdrawn.record, ReservationId.new())
        assert in_flight.status == "NEW" and in_flight.record is not None
        overdrawn_evidence = SettlementEvidence(
            "team_overdrawn",
            in_flight.record.generation,
            in_flight.record.request.attempt_id,
            in_flight.record.request.operation_id,
            "gemini",
            "synthetic",
            in_flight.record.request.pricing,
            usage,
            ReservationId.new(),
            "provider_adapter",
        )
        overdrawn_settlement = await service.settle(in_flight.record, overdrawn_evidence)
        assert overdrawn_settlement.status == "SETTLED"
        assert overdrawn_settlement.state is not None
        assert overdrawn_settlement.state.available_units < 0
        denied = await service.reserve(request("team_overdrawn", 1))
        assert denied.status == "INSUFFICIENT"
    finally:
        await foundation._client.delete(key.value)
        await foundation._client.delete(overdrawn_key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_late_and_concurrent_settlement_is_exact_once() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10**21, provisioning_authorized=True)
        reserved = await service.reserve(request("team_a", 3))
        assert reserved.record is not None
        marked = await service.mark_in_flight(reserved.record, ReservationId.new())
        assert marked.record is not None
        uncertain_evidence = UncertainEvidence(
            "team_a",
            marked.record.generation,
            marked.record.request.attempt_id,
            marked.record.request.operation_id,
            ReservationId.new(),
            "provider_timeout",
            "provider_adapter",
        )
        uncertain = await service.uncertain(marked.record, uncertain_evidence)
        assert uncertain.status == "UNCERTAIN" and uncertain.record is not None
        assert uncertain.state is not None and uncertain.state.held_units == 3
        usage = TokenUsage(prompt_tokens=100, completion_tokens=100, total_tokens=200)
        evidence = SettlementEvidence(
            "team_a",
            marked.record.generation,
            marked.record.request.attempt_id,
            marked.record.request.operation_id,
            "gemini",
            "synthetic",
            marked.record.request.pricing,
            usage,
            ReservationId.new(),
            "provider_adapter",
        )
        late = await service.settle(uncertain.record, evidence)
        assert late.status == "SETTLED" and late.record is not None
        assert late.state is not None
        assert late.state.held_units == 0 and late.state.settled_units == 3 * 10**20
        assert (await service.settle(uncertain.record, evidence)).status == "EXISTING"
        assert (await service.uncertain(marked.record, uncertain_evidence)).status == "CONFLICT"
        payload = late.record.to_storage()
        assert '"prior_uncertain"' in payload and '"reconciliation_provenance"' in payload

        next_reservation = await service.reserve(request("team_a", 3))
        assert next_reservation.record is not None
        next_marked = await service.mark_in_flight(next_reservation.record, ReservationId.new())
        assert next_marked.record is not None
        next_evidence = SettlementEvidence(
            "team_a",
            next_marked.record.generation,
            next_marked.record.request.attempt_id,
            next_marked.record.request.operation_id,
            "gemini",
            "synthetic",
            next_marked.record.request.pricing,
            usage,
            ReservationId.new(),
            "provider_adapter",
        )
        outcomes = await asyncio.gather(
            service.settle(next_marked.record, next_evidence),
            service.settle(next_marked.record, next_evidence),
        )
        assert sorted(item.status for item in outcomes) == ["EXISTING", "SETTLED"]
        state = await service._read("team_a")
        assert state is not None
        assert state[0].held_units == 0 and state[0].settled_units == 6 * 10**20
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_settlement_and_uncertain_race_has_one_atomic_winner() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10**21, provisioning_authorized=True)
        reserved = await service.reserve(request("team_a", 3))
        assert reserved.record is not None
        marked = await service.mark_in_flight(reserved.record, ReservationId.new())
        assert marked.record is not None
        usage = TokenUsage(prompt_tokens=100, completion_tokens=100, total_tokens=200)
        settlement = SettlementEvidence(
            "team_a",
            marked.record.generation,
            marked.record.request.attempt_id,
            marked.record.request.operation_id,
            "gemini",
            "synthetic",
            marked.record.request.pricing,
            usage,
            ReservationId.new(),
            "provider_adapter",
        )
        uncertainty = UncertainEvidence(
            "team_a",
            marked.record.generation,
            marked.record.request.attempt_id,
            marked.record.request.operation_id,
            ReservationId.new(),
            "provider_timeout",
            "provider_adapter",
        )

        settled, uncertain = await asyncio.gather(
            service.settle(marked.record, settlement),
            service.uncertain(marked.record, uncertainty),
        )

        assert sorted((settled.status, uncertain.status)) in (
            ["CONFLICT", "SETTLED"],
            ["CONFLICT", "UNCERTAIN"],
        )
        state = await service._read("team_a")
        assert state is not None
        attempt = state[1]["a:" + marked.record.request.attempt_id.value]
        if '"status":"SETTLED"' in attempt:
            assert state[0].held_units == 0
            assert state[0].settled_units == 3 * 10**20
        else:
            assert '"status":"UNCERTAIN"' in attempt
            assert state[0].held_units == 3
            assert state[0].settled_units == 0
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_release_is_generation_identity_and_status_fenced() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10, provisioning_authorized=True)
        reserved = await service.reserve(request("team_a", 3))
        assert reserved.status == "ADMITTED" and reserved.record is not None
        state = await service._read("team_a")
        assert state is not None
        source = reserved.record
        transition_id = ReservationId.new()
        expected = source.to_storage()
        attempt_field = "a:" + source.request.attempt_id.value
        operation_field = "o:" + source.request.operation_id.value
        valid_payload = source.request.payload(
            state[0].generation,
            state[0].version + 1,
            status="RELEASED",
            transition_id=transition_id,
        )
        valid = await foundation.execute_script(
            TrustedScript("budget_transition_v1", _TRANSITION, lambda raw: raw),
            (key,),
            (
                "team_a",
                state[0].generation,
                str(state[0].limit_units),
                str(state[0].settled_units),
                "3",
                str(state[0].version),
                str(state[0].reservation_count),
                attempt_field,
                operation_field,
                expected,
                valid_payload,
                str(state[0].version + 1),
                "0",
                "RELEASED",
                "3",
            ),
        )
        assert valid == 1
        final = await service._read("team_a")
        assert final is not None and final[0].held_units == 0
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_version_boundary_uses_exact_decimal_strings() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10, provisioning_authorized=True)
        await foundation._client.hset(key.value, "version", str(MAX_STATE_VERSION - 1))
        item = request("team_a", 1)
        admitted = await service.reserve(item)
        assert admitted.status == "ADMITTED"
        assert admitted.state is not None and admitted.state.version == MAX_STATE_VERSION
        assert (await service.reserve(item)).status == "EXISTING"
        assert (await service.reserve(request("team_a", 1))).status == "VERSION_EXHAUSTED"
        assert await foundation._client.ttl(key.value) == -1
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_lifecycle_transitions_and_release_race() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    key = keys.team_accounting("team_a")
    try:
        await foundation.check_connectivity()
        await service.initialize("team_a", 10, provisioning_authorized=True)
        reserved = await service.reserve(request("team_a", 3))
        assert reserved.status == "ADMITTED" and reserved.record is not None

        transition_id = ReservationId.new()
        mark_one, mark_two = await asyncio.gather(
            service.mark_in_flight(reserved.record, transition_id),
            service.mark_in_flight(reserved.record, transition_id),
        )
        assert sorted(item.status for item in (mark_one, mark_two)) == [
            "EXISTING",
            "NEW",
        ]
        assert sum(item.newly_authorized for item in (mark_one, mark_two)) == 1

        state = await service._read("team_a")
        assert state is not None and state[0].held_units == 3
        assert await foundation._client.ttl(key.value) == -1

        proof = NonInvocationProof(
            reserved.record.request.attempt_id,
            reserved.record.request.operation_id,
        )
        released = await service.release_uninvoked(
            reserved.record,
            ReservationId.new(),
            proof=proof,
        )
        assert released.status == "CONFLICT"

        racing = await service.reserve(request("team_a", 2))
        assert racing.status == "ADMITTED" and racing.record is not None
        racing_proof = NonInvocationProof(
            racing.record.request.attempt_id,
            racing.record.request.operation_id,
        )
        mark_id = ReservationId.new()
        release_id = ReservationId.new()
        mark, release = await asyncio.gather(
            service.mark_in_flight(racing.record, mark_id),
            service.release_uninvoked(
                racing.record,
                release_id,
                proof=racing_proof,
            ),
        )
        assert sum(item.status == "NEW" for item in (mark, release)) == 1
        assert await foundation._client.ttl(key.value) == -1
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_settlement_and_cancellation_preserve_liability() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    team_id = "team_stream"
    key = keys.team_accounting(team_id)
    adapter = SyntheticStreamAdapter()
    executor, plan = _stream_executor(service, adapter)
    team = AuthenticatedTeam(team_id, "Stream Team", "key_stream")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        usage = TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3)
        adapter.chunks = [_stream_chunk(finish="stop"), _stream_chunk(usage=usage)]
        completed = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )

        received = [item async for item in completed]

        assert len(received) == 1 and received[0].choices[0].finish_reason == "stop"
        assert adapter.requests[0].stream_options.include_usage is True
        settled = await service._read(team_id)
        assert settled is not None
        assert settled[0].held_units == 0
        assert settled[0].settled_units == 4 * 10**18

        adapter.chunks = [
            _stream_chunk(),
            _stream_chunk(finish="stop"),
            _stream_chunk(usage=usage),
        ]
        interrupted = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        assert (await anext(interrupted)).choices[0].delta.content == "synthetic"
        await interrupted.aclose()

        final, records = await service._read(team_id)
        assert final.held_units > 0
        parsed = [json.loads(value) for field, value in records.items() if field.startswith("a:")]
        assert sorted(item["status"] for item in parsed) == ["SETTLED", "UNCERTAIN"]
        uncertain = next(item for item in parsed if item["status"] == "UNCERTAIN")
        assert uncertain["reason"] == "cancellation"
        assert final.settled_units == 4 * 10**18
        assert adapter.closed == 2
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_settlement_does_not_regress_when_cancellation_arrives_after_write() -> (
    None
):
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    team_id = "team_settle_cancel"
    key = keys.team_accounting(team_id)
    adapter = SyntheticStreamAdapter()
    settlement_written = asyncio.Event()
    release_settlement = asyncio.Event()

    class DelayedSettlement(BudgetAttemptAccounting):
        async def settle(self, authorization, usage):
            result = await super().settle(authorization, usage)
            settlement_written.set()
            await release_settlement.wait()
            return result

    executor, plan = _stream_executor(service, adapter, DelayedSettlement(service))
    team = AuthenticatedTeam(team_id, "Settlement Cancellation Team", "key_settle_cancel")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        adapter.chunks = [
            _stream_chunk(finish="stop"),
            _stream_chunk(usage=TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3)),
        ]
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        assert (await anext(output)).choices[0].finish_reason == "stop"
        consuming = asyncio.create_task(anext(output))
        await asyncio.wait_for(settlement_written.wait(), 2)
        consuming.cancel()
        release_settlement.set()
        with pytest.raises(asyncio.CancelledError):
            await consuming

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.settled_units == 4 * 10**18 and state.held_units == 0
        assert stored["status"] == "SETTLED"
    finally:
        release_settlement.set()
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_cancellation_after_reservation_keeps_hold(monkeypatch) -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    team_id = "team_stream_reserve_cancel"
    key = keys.team_accounting(team_id)
    adapter = SyntheticStreamAdapter()
    reservation_created = asyncio.Event()
    release_reservation = asyncio.Event()

    service = BudgetReservationService(foundation)
    original_reserve = service.reserve

    async def delayed_reservation(reservation_request):
        result = await original_reserve(reservation_request)
        if result.status == "ADMITTED":
            reservation_created.set()
            await release_reservation.wait()
        return result

    monkeypatch.setattr(service, "reserve", delayed_reservation)
    executor, plan = _stream_executor(service, adapter)
    team = AuthenticatedTeam(team_id, "Reservation Cancellation Team", "key_reserve_cancel")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        consuming = asyncio.create_task(anext(output))
        await asyncio.wait_for(reservation_created.wait(), 2)
        consuming.cancel()
        release_reservation.set()
        with pytest.raises(asyncio.CancelledError):
            await consuming

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.held_units > 0 and stored["status"] == "RESERVED"
        assert adapter.requests == []
        assert output.attempts == ()
    finally:
        release_reservation.set()
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_cancellation_after_authorization_keeps_in_flight_hold() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    service = BudgetReservationService(foundation)
    team_id = "team_stream_auth_cancel"
    key = keys.team_accounting(team_id)
    adapter = SyntheticStreamAdapter()
    authorization_created = asyncio.Event()
    release_authorization = asyncio.Event()

    class DelayedAuthorization(BudgetAttemptAccounting):
        async def authorize(self, *args, **kwargs):
            result = await super().authorize(*args, **kwargs)
            authorization_created.set()
            await release_authorization.wait()
            return result

    executor, plan = _stream_executor(service, adapter, DelayedAuthorization(service))
    team = AuthenticatedTeam(team_id, "Authorization Cancellation Team", "key_auth_cancel")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        consuming = asyncio.create_task(anext(output))
        await asyncio.wait_for(authorization_created.wait(), 2)
        consuming.cancel()
        release_authorization.set()
        with pytest.raises(asyncio.CancelledError):
            await consuming

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.held_units > 0 and stored["status"] == "IN_FLIGHT"
        assert adapter.requests == []
        assert output.attempts == ()
    finally:
        release_authorization.set()
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_generation_replacement_fences_settlement() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    team_id = "team_stream_generation"
    key = keys.team_accounting(team_id)
    service = BudgetReservationService(foundation)
    adapter = SyntheticStreamAdapter()
    replacement_generation = "f" * 32

    class ReplaceGenerationBeforeSettlement(BudgetAttemptAccounting):
        async def settle(self, authorization, usage):
            field = "a:" + authorization.record.request.attempt_id.value
            payload = await foundation._client.hget(key.value, field)
            parsed = json.loads(payload)
            parsed["generation"] = replacement_generation
            await foundation._client.hset(
                key.value,
                mapping={
                    "generation": replacement_generation,
                    field: json.dumps(
                        parsed, ensure_ascii=True, sort_keys=True, separators=(",", ":")
                    ),
                },
            )
            return await super().settle(authorization, usage)

    executor, plan = _stream_executor(service, adapter, ReplaceGenerationBeforeSettlement(service))
    team = AuthenticatedTeam(team_id, "Generation Replacement Team", "key_generation")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        initialized = await service.initialize(team_id, 10**30, provisioning_authorized=True)
        assert initialized.generation != replacement_generation
        adapter.chunks = [
            _stream_chunk(finish="stop"),
            _stream_chunk(usage=TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3)),
        ]
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        assert (await anext(output)).choices[0].finish_reason == "stop"
        with pytest.raises(ExecutionAccountingError):
            await anext(output)

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.generation == replacement_generation
        assert state.held_units > 0 and state.settled_units == 0
        assert stored["status"] == "IN_FLIGHT"
        assert len(adapter.requests) == 1
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_lost_settlement_reply_preserves_settled_record() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    team_id = "team_stream_lost_settle"
    key = keys.team_accounting(team_id)
    service = BudgetReservationService(foundation)
    adapter = SyntheticStreamAdapter()

    class LostSettlementReply(BudgetAttemptAccounting):
        async def settle(self, authorization, usage):
            result = await super().settle(authorization, usage)
            assert result.status == "SETTLED"
            return SettlementDecision("AMBIGUOUS")

    executor, plan = _stream_executor(service, adapter, LostSettlementReply(service))
    team = AuthenticatedTeam(team_id, "Lost Settlement Reply Team", "key_lost_settle")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        adapter.chunks = [
            _stream_chunk(finish="stop"),
            _stream_chunk(usage=TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3)),
        ]
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        assert (await anext(output)).choices[0].finish_reason == "stop"
        with pytest.raises(ExecutionAccountingError):
            await anext(output)

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.held_units == 0 and state.settled_units == 4 * 10**18
        assert stored["status"] == "SETTLED"
        assert len(adapter.requests) == 1
    finally:
        await foundation._client.delete(key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_redis_stream_cancellation_during_settlement_keeps_terminal_result() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = configured()
    team_id = "team_stream_settle_cancel"
    key = keys.team_accounting(team_id)
    service = BudgetReservationService(foundation)
    adapter = SyntheticStreamAdapter()
    settlement_started = asyncio.Event()
    release_settlement = asyncio.Event()

    class PausingSettlement(BudgetAttemptAccounting):
        async def settle(self, authorization, usage):
            settlement_started.set()
            await release_settlement.wait()
            return await super().settle(authorization, usage)

    executor, plan = _stream_executor(service, adapter, PausingSettlement(service))
    team = AuthenticatedTeam(team_id, "During Settlement Cancellation Team", "key_during_settle")
    stream_request = ChatCompletionRequest.model_validate(
        {
            "model": "auto",
            "messages": [{"role": "user", "content": "synthetic input"}],
            "stream": True,
        }
    )

    async def authorize(_target, _sequence):
        return True

    try:
        await foundation.check_connectivity()
        await service.initialize(team_id, 10**30, provisioning_authorized=True)
        adapter.chunks = [
            _stream_chunk(finish="stop"),
            _stream_chunk(usage=TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3)),
        ]
        output = executor.stream(
            stream_request,
            plan,
            authorize=authorize,
            committed=lambda: False,
            replay_permitted=True,
            team=team,
        )
        assert (await anext(output)).choices[0].finish_reason == "stop"
        consuming = asyncio.create_task(anext(output))
        await asyncio.wait_for(settlement_started.wait(), 2)
        consuming.cancel()
        release_settlement.set()
        with pytest.raises(asyncio.CancelledError):
            await consuming

        found = await service._read(team_id)
        assert found is not None
        state, records = found
        stored = next(json.loads(value) for name, value in records.items() if name.startswith("a:"))
        assert state.held_units == 0 and state.settled_units == 4 * 10**18
        assert stored["status"] == "SETTLED"
        assert len(adapter.requests) == 1
    finally:
        release_settlement.set()
        await foundation._client.delete(key.value)
        await foundation.aclose()
