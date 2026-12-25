"""Deterministic reservation contracts and scripted Redis command behavior."""

import asyncio
import json
from decimal import ROUND_DOWN, Decimal, Inexact, Rounded, localcontext

import pytest
from pydantic import SecretStr
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from services.gateway.accounting.budget import (
    _INIT,
    _READ,
    _RESERVE,
    _TRANSITION,
    MAX_CAS_ATTEMPTS,
    MAX_CUMULATIVE_UNITS,
    MAX_RESERVATIONS,
    MAX_STATE_VERSION,
    BudgetAttemptAccounting,
    BudgetContractError,
    BudgetReservationService,
    NonInvocationProof,
    ReservationDecision,
    ReservationId,
    ReservationRecord,
    ReservationRequest,
    TeamBudgetState,
)
from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS, AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.chat.resolver import ResolvedTarget
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.errors import RedisOperationTimeout
from shared.redis.scripts import TrustedScript


class ScriptedRedis:
    def __init__(self) -> None:
        self.data: dict[str, dict[bytes, bytes]] = {}
        self.calls: list[str] = []
        self.reserve_conflicts = 0
        self.reserve_failure: BaseException | None = None
        self._shas = {
            TrustedScript("read", _READ, lambda x: x).sha1: "read",
            TrustedScript("init", _INIT, lambda x: x).sha1: "init",
            TrustedScript("reserve", _RESERVE, lambda x: x).sha1: "reserve",
            TrustedScript("transition", _TRANSITION, lambda x: x).sha1: "transition",
        }

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        kind = self._shas[sha]
        self.calls.append(kind)
        key = values[0]
        assert isinstance(key, str) and numkeys == 1
        if kind == "read":
            state = self.data.get(key)
            if state is None:
                return [0]
            flat = [part for pair in state.items() for part in pair]
            return [1, flat]
        if kind == "init":
            if key in self.data:
                return 0
            team, generation, limit = values[1:]
            self.data[key] = {
                b"team": str(team).encode(),
                b"generation": str(generation).encode(),
                b"limit": str(limit).encode(),
                b"settled": b"0",
                b"held": b"0",
                b"version": b"0",
                b"count": b"0",
            }
            return 1
        if kind == "transition":
            args = values[1:]
            state = self.data.get(key)
            if state is None:
                return 2
            names = ("team", "generation", "limit", "settled", "held", "version", "count")
            if any(
                state.get(name.encode()) != str(value).encode()
                for name, value in zip(names, args[:7], strict=True)
            ):
                return 0
            attempt = str(args[7]).encode()
            operation = str(args[8]).encode()
            expected = str(args[9])
            new_payload = str(args[10])
            if state.get(attempt) != expected.encode() or state.get(operation) != attempt:
                return 0
            state[b"version"] = str(args[11]).encode()
            state[b"held"] = str(args[12]).encode()
            state[attempt] = new_payload.encode()
            state[operation] = attempt
            return 1
        if self.reserve_failure is not None:
            raise self.reserve_failure
        if self.reserve_conflicts:
            self.reserve_conflicts -= 1
            return 0
        state = self.data.get(key)
        if state is None:
            return 2
        args = values[1:]
        names = ("team", "generation", "limit", "settled", "held", "version", "count")
        if any(
            state.get(name.encode()) != str(value).encode()
            for name, value in zip(names, args[:7], strict=True)
        ):
            return 0
        attempt, operation = (str(value).encode() for value in args[10:12])
        if (
            attempt == operation
            or len(attempt) != 34
            or not attempt.startswith(b"a:")
            or len(operation) != 34
            or not operation.startswith(b"o:")
        ):
            return 2
        if len(state) != 7 + 2 * int(args[6]) or attempt in state or operation in state:
            return 0
        state.update(
            {
                b"version": str(args[7]).encode(),
                b"held": str(args[8]).encode(),
                b"count": str(args[9]).encode(),
                attempt: str(args[12]).encode(),
                operation: attempt,
            }
        )
        return 1


def service(fake: ScriptedRedis) -> BudgetReservationService:
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr("redis://127.0.0.1:6379/0"),
        )
    )
    return BudgetReservationService(RedisFoundation(options, fake, owns_client=False))


def request(team: str = "team_a", amount: int = 1, *, model: str = "model") -> ReservationRequest:
    pricing = PricingSnapshot(ResolvedTarget("gemini", model), Decimal("1.25"), Decimal(2), "test")
    return ReservationRequest.new(team, AttemptCost(amount), pricing)


def test_state_contract_and_negative_available_balance() -> None:
    state = TeamBudgetState("team_a", "a" * 32, 10, MAX_ATTEMPT_COST_UNITS + 1, 2, 0, 0)
    assert state.available_units < 0
    assert MAX_CUMULATIVE_UNITS > MAX_ATTEMPT_COST_UNITS
    for amount in (True, -1, MAX_CUMULATIVE_UNITS + 1):
        with pytest.raises(BudgetContractError):
            TeamBudgetState("team_a", "a" * 32, amount, 0, 0, 0, 0)
    with pytest.raises(BudgetContractError):
        TeamBudgetState("team_a", "a" * 32, 1, 0, 0, 0, 1)
    maximum = TeamBudgetState(
        "team_a",
        "a" * 32,
        MAX_CUMULATIVE_UNITS,
        MAX_CUMULATIVE_UNITS,
        MAX_CUMULATIVE_UNITS,
        MAX_STATE_VERSION,
        MAX_RESERVATIONS,
    )
    assert maximum.available_units == -MAX_CUMULATIVE_UNITS
    with pytest.raises(BudgetContractError):
        TeamBudgetState("team_a", "a" * 32, MAX_CUMULATIVE_UNITS + 1, 0, 0, 0, 0)


def test_identities_are_generated_and_strict() -> None:
    first, second = ReservationId.new(), ReservationId.new()
    assert first != second and len(first.value) == 32
    for value in ("a" * 31, "A" * 32, True):
        with pytest.raises(BudgetContractError):
            ReservationId(value)
    item = request()
    with pytest.raises(BudgetContractError):
        ReservationRequest(
            item.team_id, item.attempt_id, item.attempt_id, item.amount, item.pricing
        )
    with pytest.raises(BudgetContractError):
        ReservationRecord(item, "a" * 32, 0)
    for bad in (("ADMITTED", None, None), ("MISSING", None, "record"), ("unknown", None, None)):
        with pytest.raises(BudgetContractError):
            ReservationDecision(*bad)
    for generation, version in (("bad", 1), ("a" * 32, 0), ("a" * 32, MAX_STATE_VERSION + 1)):
        with pytest.raises(BudgetContractError):
            item.payload(generation, version)


def test_record_price_representation_is_exact_under_hostile_decimal_context() -> None:
    item = request()
    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        before = context.copy()
        record = json.loads(item.payload("a" * 32, 1))
        digits = tuple(int(character) for character in record["input_price"])
        restored = Decimal((0, digits, -18))
        assert restored == item.pricing.input_inr_per_million_tokens
        assert context.flags == before.flags and context.traps == before.traps


@pytest.mark.asyncio
async def test_initialize_is_explicit_idempotent_and_never_resets() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    with pytest.raises(BudgetContractError):
        await budget.initialize("team_a", 5, provisioning_authorized=False)
    for value in (1, "yes", None):
        with pytest.raises(BudgetContractError):
            await budget.initialize("team_a", 5, provisioning_authorized=value)
    initial = await budget.initialize("team_a", 5, provisioning_authorized=True)
    assert initial.available_units == 5
    admitted = await budget.reserve(request(amount=2))
    assert admitted.status == "ADMITTED"
    repeated = await budget.initialize("team_a", 5, provisioning_authorized=True)
    assert repeated.held_units == 2 and repeated.generation == initial.generation
    with pytest.raises(BudgetContractError):
        await budget.initialize("team_a", 6, provisioning_authorized=True)
    assert fake.calls.count("init") == 3


@pytest.mark.asyncio
async def test_concurrent_initialization_has_one_generation_and_ambiguous_reply_no_replay() -> None:
    class LostInitReply(ScriptedRedis):
        lost = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            result = await super().evalsha(sha, numkeys, *values)
            if self._shas[sha] == "init" and not self.lost:
                self.lost = True
                raise RedisTimeoutError()
            return result

    fake = LostInitReply()
    budget = service(fake)
    with pytest.raises(RedisOperationTimeout):
        await budget.initialize("team_a", 5, provisioning_authorized=True)
    assert fake.calls.count("init") == 1
    states = await asyncio.gather(
        *(budget.initialize("team_a", 5, provisioning_authorized=True) for _ in range(3))
    )
    assert len({state.generation for state in states}) == 1
    assert fake.calls.count("init") == 4


@pytest.mark.asyncio
async def test_exact_budget_boundary_zero_cost_and_negative_balance() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 3, provisioning_authorized=True)
    first = await budget.reserve(request(amount=3))
    assert first.status == "ADMITTED" and first.state.available_units == 0
    assert (await budget.reserve(request(amount=1))).status == "INSUFFICIENT"
    zero = await budget.reserve(request(amount=0))
    assert zero.status == "ADMITTED" and zero.state.held_units == 3
    key = next(iter(fake.data))
    fake.data[key][b"settled"] = b"4"
    assert (await budget.reserve(request(amount=0))).status == "INSUFFICIENT"


@pytest.mark.asyncio
async def test_cumulative_limit_exceeds_per_attempt_without_lua_money_math() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    limit = 10**50
    await budget.initialize("team_a", limit, provisioning_authorized=True)
    decision = await budget.reserve(request(amount=MAX_ATTEMPT_COST_UNITS))
    assert decision.status == "ADMITTED"
    assert decision.state is not None
    assert decision.state.available_units == limit - MAX_ATTEMPT_COST_UNITS


@pytest.mark.asyncio
async def test_duplicate_and_conflicting_identity_payloads() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 100, provisioning_authorized=True)
    item = request(amount=7)
    first = await budget.reserve(item)
    assert first.status == "ADMITTED"
    assert first.record is not None
    assert first.record.request == item
    assert first.record.status == "RESERVED" and first.record.state_version == 1
    assert (
        first.record.to_storage()
        == fake.data[next(iter(fake.data))][("a:" + item.attempt_id.value).encode()].decode()
    )
    assert (await budget.reserve(item)).status == "EXISTING"
    changed_amount = ReservationRequest(
        item.team_id, item.attempt_id, item.operation_id, AttemptCost(8), item.pricing
    )
    changed_model = ReservationRequest(
        item.team_id,
        item.attempt_id,
        item.operation_id,
        item.amount,
        request(model="other").pricing,
    )
    changed_price = ReservationRequest(
        item.team_id,
        item.attempt_id,
        item.operation_id,
        item.amount,
        PricingSnapshot(item.pricing.target, Decimal(9), Decimal(2), "test"),
    )
    changed_attempt = ReservationRequest(
        item.team_id, ReservationId.new(), item.operation_id, item.amount, item.pricing
    )
    changed_operation = ReservationRequest(
        item.team_id, item.attempt_id, ReservationId.new(), item.amount, item.pricing
    )
    for changed in (
        changed_amount,
        changed_model,
        changed_price,
        changed_attempt,
        changed_operation,
    ):
        assert (await budget.reserve(changed)).status == "CONFLICT"
    assert (
        await budget.reserve(
            ReservationRequest(
                "team_b", item.attempt_id, item.operation_id, item.amount, item.pricing
            )
        )
    ).status == "MISSING"


@pytest.mark.asyncio
async def test_cas_conflicts_are_bounded_and_do_not_mutate() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 3, provisioning_authorized=True)
    fake.reserve_conflicts = MAX_CAS_ATTEMPTS
    assert (await budget.reserve(request())).status == "CONTENTION"
    assert fake.calls.count("reserve") == MAX_CAS_ATTEMPTS
    assert (await budget.reserve(request())).status == "ADMITTED"


@pytest.mark.asyncio
async def test_concurrent_duplicate_submission_and_team_isolation() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 2, provisioning_authorized=True)
    await budget.initialize("team_b", 2, provisioning_authorized=True)
    item = request(amount=2)
    results = await asyncio.gather(*(budget.reserve(item) for _ in range(4)))
    assert sorted(result.status for result in results) == [
        "ADMITTED",
        "EXISTING",
        "EXISTING",
        "EXISTING",
    ]
    state = await budget._read("team_a")
    assert state is not None and state[0].held_units == 2 and state[0].reservation_count == 1
    other = ReservationRequest(
        "team_b", item.attempt_id, item.operation_id, item.amount, item.pricing
    )
    assert (await budget.reserve(other)).status == "ADMITTED"


@pytest.mark.asyncio
async def test_corrupt_generation_and_record_sum_fail_closed() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    initial = await budget.initialize("team_a", 10, provisioning_authorized=True)
    assert (await budget.reserve(request(amount=2))).status == "ADMITTED"
    key = next(iter(fake.data))
    fake.data[key][b"generation"] = b"b" * 32
    assert (await budget.reserve(request())).status == "CORRUPTED"
    fake.data[key][b"generation"] = initial.generation.encode()
    fake.data[key][b"held"] = b"3"
    assert (await budget.reserve(request())).status == "CORRUPTED"


@pytest.mark.asyncio
async def test_missing_or_conflicting_record_mappings_fail_closed() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    item = request(amount=2)
    assert (await budget.reserve(item)).status == "ADMITTED"
    key = next(iter(fake.data))
    original = dict(fake.data[key])
    attempt_field = ("a:" + item.attempt_id.value).encode()
    operation_field = ("o:" + item.operation_id.value).encode()
    for missing in (attempt_field, operation_field):
        fake.data[key] = dict(original)
        del fake.data[key][missing]
        assert (await budget.reserve(item)).status == "CORRUPTED"
    fake.data[key] = dict(original)
    fake.data[key][operation_field] = b"a:" + b"f" * 32
    assert (await budget.reserve(item)).status == "CORRUPTED"
    fake.data[key] = dict(original)
    fake.data[key][b"team"] = b"team_b"
    assert (await budget.reserve(item)).status == "CORRUPTED"


@pytest.mark.asyncio
async def test_version_exhaustion_is_distinct_from_contention() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    key = next(iter(fake.data))
    fake.data[key][b"version"] = str(MAX_STATE_VERSION).encode()
    assert (await budget.reserve(request())).status == "VERSION_EXHAUSTED"
    assert fake.calls.count("reserve") == 0


@pytest.mark.asyncio
async def test_missing_corruption_timeout_connection_and_cancellation() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    assert (await budget.reserve(request())).status == "MISSING"
    await budget.initialize("team_a", 3, provisioning_authorized=True)
    key = next(iter(fake.data))
    fake.data[key][b"held"] = b"01"
    assert (await budget.reserve(request())).status == "CORRUPTED"
    fake.data[key][b"held"] = b"0"
    for error in (RedisTimeoutError(), RedisConnectionError()):
        fake.reserve_failure = error
        before = fake.calls.count("reserve")
        assert (await budget.reserve(request())).status == "AMBIGUOUS"
        assert fake.calls.count("reserve") == before + 1
    fake.reserve_failure = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await budget.reserve(request())


@pytest.mark.asyncio
async def test_malformed_redis_replies_fail_closed() -> None:
    class MalformedRedis(ScriptedRedis):
        bad_kind: str | None = None

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            if self._shas[sha] == self.bad_kind:
                return b"malformed"
            return await super().evalsha(sha, numkeys, *values)

    fake = MalformedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 3, provisioning_authorized=True)
    fake.bad_kind = "read"
    assert (await budget.reserve(request())).status == "UNAVAILABLE"
    fake.bad_kind = "reserve"
    assert (await budget.reserve(request())).status == "AMBIGUOUS"


@pytest.mark.asyncio
async def test_cas_retry_never_crosses_accounting_generation() -> None:
    class ReplacedRedis(ScriptedRedis):
        replaced = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            if self._shas[sha] == "reserve" and not self.replaced:
                self.replaced = True
                state = self.data[values[0]]
                state[b"generation"] = (b"b" if state[b"generation"] != b"b" * 32 else b"c") * 32
                return 0
            return await super().evalsha(sha, numkeys, *values)

    fake = ReplacedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    assert (await budget.reserve(request())).status == "CONFLICT"
    state = await budget._read("team_a")
    assert state is not None and state[0].held_units == 0


@pytest.mark.asyncio
async def test_successful_mutation_with_lost_reply_is_ambiguous_and_idempotent() -> None:
    class LostReplyRedis(ScriptedRedis):
        lost = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            result = await super().evalsha(sha, numkeys, *values)
            if self._shas[sha] == "reserve" and not self.lost:
                self.lost = True
                raise RedisTimeoutError()
            return result

    fake = LostReplyRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    item = request(amount=2)
    assert (await budget.reserve(item)).status == "AMBIGUOUS"
    assert (await budget.reserve(item)).status == "EXISTING"
    state = await budget._read("team_a")
    assert state is not None and state[0].held_units == 2 and state[0].reservation_count == 1


@pytest.mark.asyncio
async def test_cancellation_during_reservation_propagates_without_mutation() -> None:
    class CancelReservationRedis(ScriptedRedis):
        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            if self._shas[sha] == "reserve":
                raise asyncio.CancelledError()
            return await super().evalsha(sha, numkeys, *values)

    fake = CancelReservationRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    with pytest.raises(asyncio.CancelledError):
        await budget.reserve(request(amount=2))
    state = await budget._read("team_a")
    assert state is not None and state[0].held_units == 0


@pytest.mark.asyncio
async def test_lost_in_flight_mutation_reply_is_ambiguous_then_existing() -> None:
    class LostTransitionRedis(ScriptedRedis):
        lost = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            result = await super().evalsha(sha, numkeys, *values)
            if self._shas[sha] == "transition" and not self.lost:
                self.lost = True
                raise RedisTimeoutError()
            return result

    fake = LostTransitionRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    reserved = await budget.reserve(request(amount=2))
    assert reserved.status == "ADMITTED" and reserved.record is not None
    transition_id = ReservationId.new()
    first = await budget.mark_in_flight(reserved.record, transition_id)
    assert first.status == "AMBIGUOUS"
    second = await budget.mark_in_flight(reserved.record, transition_id)
    assert second.status == "EXISTING"
    assert not second.newly_authorized


@pytest.mark.asyncio
async def test_generation_replacement_during_transition_confirmation_is_rejected() -> None:
    class ReplacedTransitionRedis(ScriptedRedis):
        replaced = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            if self._shas[sha] == "transition" and not self.replaced:
                self.replaced = True
                state = self.data[values[0]]
                state[b"generation"] = b"b" * 32
                return 0
            return await super().evalsha(sha, numkeys, *values)

    fake = ReplacedTransitionRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    reserved = await budget.reserve(request(amount=2))
    assert reserved.status == "ADMITTED" and reserved.record is not None
    decision = await budget.mark_in_flight(reserved.record, ReservationId.new())
    assert decision.status in {"CONFLICT", "CORRUPTED"}


@pytest.mark.asyncio
async def test_cancellation_after_mutation_preserves_hold_and_propagates() -> None:
    class CancelAfterWriteRedis(ScriptedRedis):
        cancelled = False

        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            result = await super().evalsha(sha, numkeys, *values)
            if self._shas[sha] == "reserve" and not self.cancelled:
                self.cancelled = True
                raise asyncio.CancelledError()
            return result

    fake = CancelAfterWriteRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    item = request(amount=2)
    with pytest.raises(asyncio.CancelledError):
        await budget.reserve(item)
    state = await budget._read("team_a")
    assert state is not None and state[0].held_units == 2 and state[0].reservation_count == 1
    assert (await budget.reserve(item)).status == "EXISTING"


@pytest.mark.asyncio
async def test_mutated_nested_financial_values_are_rejected_before_mutation() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    item = request(amount=1)
    object.__setattr__(item.amount, "units", -1)
    with pytest.raises(BudgetContractError):
        await budget.reserve(item)
    second = request(amount=1)
    object.__setattr__(second.pricing, "input_inr_per_million_tokens", "synthetic-secret")
    with pytest.raises(BudgetContractError) as caught:
        await budget.reserve(second)
    assert "synthetic-secret" not in repr(caught.value)
    assert fake.calls.count("reserve") == 0


@pytest.mark.asyncio
async def test_script_rejects_duplicate_record_field_before_financial_write() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    state = await budget.initialize("team_a", 10, provisioning_authorized=True)
    key = next(iter(fake.data))
    field = "a:" + "a" * 32
    raw = await budget._foundation.execute_script(
        TrustedScript("budget_reserve_v1", _RESERVE, lambda value: value),
        (budget._keys.team_accounting("team_a"),),
        (
            "team_a",
            state.generation,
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
    assert raw == 2
    assert len(fake.data[key]) == 7 and fake.data[key][b"held"] == b"0"


@pytest.mark.asyncio
async def test_capacity_boundary_and_existing_evidence_at_capacity() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    initial = await budget.initialize("team_a", 0, provisioning_authorized=True)
    key = next(iter(fake.data))
    pricing = request(amount=0).pricing
    for number in range(1, MAX_RESERVATIONS):
        item = ReservationRequest(
            "team_a",
            ReservationId(f"{number:032x}"),
            ReservationId(f"{number + MAX_RESERVATIONS:032x}"),
            AttemptCost(0),
            pricing,
        )
        fake.data[key][("a:" + item.attempt_id.value).encode()] = item.payload(
            initial.generation, number
        ).encode()
        fake.data[key][("o:" + item.operation_id.value).encode()] = (
            "a:" + item.attempt_id.value
        ).encode()
    fake.data[key][b"count"] = str(MAX_RESERVATIONS - 1).encode()
    fake.data[key][b"version"] = str(MAX_RESERVATIONS - 1).encode()
    final = request(amount=0)
    admitted = await budget.reserve(final)
    assert admitted.status == "ADMITTED"
    assert admitted.state is not None and admitted.state.reservation_count == MAX_RESERVATIONS
    assert (await budget.reserve(request(amount=0))).status == "CAPACITY"
    assert (await budget.reserve(final)).status == "EXISTING"
    assert fake.data[key][b"held"] == b"0" and fake.data[key][b"settled"] == b"0"


def test_transition_lua_contains_no_monetary_arithmetic() -> None:
    assert "tonumber(ARGV[5])" not in _TRANSITION
    assert "tonumber(ARGV[3])" not in _TRANSITION
    assert "tonumber(ARGV[4])" not in _TRANSITION
    assert "subtract(" not in _TRANSITION


@pytest.mark.asyncio
async def test_released_and_in_flight_records_still_count_toward_capacity() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", MAX_RESERVATIONS, provisioning_authorized=True)
    key = next(iter(fake.data))
    pricing = request(amount=0).pricing
    for number in range(1, MAX_RESERVATIONS + 1):
        item = ReservationRequest(
            "team_a",
            ReservationId(f"{number:032x}"),
            ReservationId(f"{number + MAX_RESERVATIONS:032x}"),
            AttemptCost(0),
            pricing,
        )
        payload_status = "IN_FLIGHT" if number == 1 else "RESERVED"
        transition_id = ReservationId.new() if payload_status == "IN_FLIGHT" else None
        payload = item.payload(
            fake.data[key][b"generation"].decode(),
            number,
            status=payload_status,
            transition_id=transition_id,
        )
        fake.data[key][("a:" + item.attempt_id.value).encode()] = payload.encode()
        fake.data[key][("o:" + item.operation_id.value).encode()] = (
            "a:" + item.attempt_id.value
        ).encode()
    fake.data[key][b"count"] = str(MAX_RESERVATIONS).encode()
    fake.data[key][b"version"] = str(MAX_RESERVATIONS).encode()
    assert (await budget.reserve(request(amount=0))).status == "CAPACITY"


@pytest.mark.asyncio
async def test_in_flight_transition_duplicate_and_concurrent_authorization() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)
    item = request(amount=3)
    reserved = await budget.reserve(item)
    assert reserved.status == "ADMITTED" and reserved.record is not None

    transition_id = ReservationId.new()
    first, second = await asyncio.gather(
        budget.mark_in_flight(reserved.record, transition_id),
        budget.mark_in_flight(reserved.record, transition_id),
    )
    assert sorted(decision.status for decision in (first, second)) == ["EXISTING", "NEW"]
    assert sum(decision.newly_authorized for decision in (first, second)) == 1
    authorized = next(decision for decision in (first, second) if decision.newly_authorized)
    assert authorized.record is not None and authorized.record.status == "IN_FLIGHT"
    assert authorized.record.transition_id == transition_id
    assert (await budget._read("team_a"))[0].held_units == 3


@pytest.mark.asyncio
async def test_safe_release_duplicate_and_release_in_flight_race() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10, provisioning_authorized=True)

    reserved = await budget.reserve(request(amount=4))
    assert reserved.status == "ADMITTED" and reserved.record is not None
    proof = NonInvocationProof(
        reserved.record.request.attempt_id,
        reserved.record.request.operation_id,
    )
    release_id = ReservationId.new()
    first = await budget.release_uninvoked(
        reserved.record,
        release_id,
        proof=proof,
    )
    assert first.status == "NEW" and first.record is not None
    assert first.record.status == "RELEASED"
    wrong_proof = NonInvocationProof(
        ReservationId.new(),
        reserved.record.request.operation_id,
    )
    with pytest.raises(BudgetContractError):
        await budget.release_uninvoked(
            reserved.record,
            ReservationId.new(),
            proof=wrong_proof,
        )
    duplicate = await budget.release_uninvoked(
        reserved.record,
        release_id,
        proof=proof,
    )
    assert duplicate.status == "EXISTING"
    assert (await budget._read("team_a"))[0].held_units == 0

    racing = await budget.reserve(request(amount=2))
    assert racing.status == "ADMITTED" and racing.record is not None
    racing_proof = NonInvocationProof(
        racing.record.request.attempt_id,
        racing.record.request.operation_id,
    )
    mark_id = ReservationId.new()
    race_release_id = ReservationId.new()
    mark, release = await asyncio.gather(
        budget.mark_in_flight(racing.record, mark_id),
        budget.release_uninvoked(
            racing.record,
            race_release_id,
            proof=racing_proof,
        ),
    )
    assert sum(decision.status == "NEW" for decision in (mark, release)) == 1
    assert mark.status == "NEW" or release.status == "NEW"


@pytest.mark.asyncio
async def test_budget_attempt_accounting_authorizes_only_new_in_flight() -> None:
    fake = ScriptedRedis()
    budget = service(fake)
    await budget.initialize("team_a", 10**30, provisioning_authorized=True)
    accounting = BudgetAttemptAccounting(budget)
    chat_request = ChatCompletionRequest.model_validate(
        {
            "model": "model",
            "messages": [{"role": "user", "content": "hello"}],
        }
    )
    team = type("Team", (), {"team_id": "team_a"})()
    from services.gateway.auth.models import AuthenticatedTeam

    team = AuthenticatedTeam("team_a", "Team A", "key_a")
    target = ResolvedTarget("gemini", "model")
    prices = PricingSnapshot(
        target,
        Decimal("1.25"),
        Decimal("2"),
        "test",
    )
    first = await accounting.authorize(team, chat_request, target, prices)
    second_attempt = await accounting.authorize(team, chat_request, target, prices)
    assert first.status == "AUTHORIZED" and first.newly_authorized
    assert second_attempt.status == "AUTHORIZED" and second_attempt.newly_authorized

    mismatched = await accounting.authorize(
        team,
        chat_request,
        ResolvedTarget("gemini", "model"),
        PricingSnapshot(
            ResolvedTarget("groq", "model"),
            Decimal("1"),
            Decimal("1"),
            "test",
        ),
    )
    assert mismatched.status == "DENIED"
