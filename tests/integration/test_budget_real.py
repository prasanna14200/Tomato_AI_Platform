"""Opt-in actual Redis execution of the standalone budget scripts."""

import asyncio
import os
import uuid
from decimal import Decimal

import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import (
    _INIT,
    _RESERVE,
    _TRANSITION,
    MAX_STATE_VERSION,
    BudgetReservationService,
    NonInvocationProof,
    ReservationId,
    ReservationRequest,
    SettlementEvidence,
    UncertainEvidence,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.schemas import TokenUsage
from services.gateway.chat.resolver import ResolvedTarget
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
