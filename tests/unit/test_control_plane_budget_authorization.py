"""Fail-closed expected-limit authorization regressions."""

from decimal import Decimal

import pytest
from pydantic import SecretStr

from services.gateway.accounting.budget import (
    _READ,
    _RESERVE,
    BudgetAttemptAccounting,
    BudgetContractError,
    BudgetReservationService,
    ReservationDecision,
    ReservationRequest,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.scripts import TrustedScript


class ScriptedRedis:
    """Bounded deterministic Redis-script harness for one isolated ledger."""

    def __init__(self) -> None:
        self.state: dict[bytes, bytes] = {}
        self.on_reserve = None
        self.calls: list[str] = []
        self._scripts = {
            TrustedScript("read", _READ, lambda value: value).sha1: "read",
            TrustedScript("reserve", _RESERVE, lambda value: value).sha1: "reserve",
        }

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        kind = self._scripts[sha]
        self.calls.append(kind)
        assert numkeys == 1
        if kind == "read":
            if not self.state:
                return [0]
            flat = [part for pair in self.state.items() for part in pair]
            return [1, flat]

        if self.on_reserve is not None:
            self.on_reserve()
        args = values[1:]
        expected_limit, expected_generation = args[13:15] if len(args) >= 15 else ("", "")
        if expected_limit and (
            self.state.get(b"limit") != str(expected_limit).encode()
            or self.state.get(b"generation") != str(expected_generation).encode()
        ):
            return 3
        names = (b"team", b"generation", b"limit", b"settled", b"held", b"version", b"count")
        if any(
            self.state.get(name) != str(value).encode()
            for name, value in zip(names, args[:7], strict=True)
        ):
            return 0
        attempt, operation = (str(value).encode() for value in args[10:12])
        if attempt in self.state or operation in self.state:
            return 0
        self.state.update(
            {
                b"version": str(args[7]).encode(),
                b"held": str(args[8]).encode(),
                b"count": str(args[9]).encode(),
                attempt: str(args[12]).encode(),
                operation: attempt,
            }
        )
        return 1


def _service(fake: ScriptedRedis) -> tuple[BudgetReservationService, str]:
    options = RedisOptions.from_settings(
        Settings(
            _env_file=None,
            enable_redis_foundation=True,
            redis_url=SecretStr("redis://127.0.0.1:6379/0"),
        )
    )
    service = BudgetReservationService(RedisFoundation(options, fake, owns_client=False))
    key = service._keys.team_accounting("team_a").value
    return service, key


def _seed(fake: ScriptedRedis, *, limit: int, generation: str) -> None:
    fake.state = {
        b"team": b"team_a",
        b"generation": generation.encode(),
        b"limit": str(limit).encode(),
        b"settled": b"0",
        b"held": b"0",
        b"version": b"0",
        b"count": b"0",
    }


def _reservation(amount: int = 1) -> ReservationRequest:
    pricing = PricingSnapshot(
        ResolvedTarget("gemini", "synthetic"),
        Decimal("1"),
        Decimal("1"),
        "test",
    )
    return ReservationRequest.new("team_a", AttemptCost(amount), pricing)


@pytest.mark.asyncio
async def test_reservation_rejects_limit_changed_after_readonly_reconciliation() -> None:
    fake = ScriptedRedis()
    declared_limit = 10**30 + 7
    _seed(fake, limit=declared_limit, generation="a" * 32)
    service, _ = _service(fake)

    captured = await service._read("team_a")
    assert captured is not None
    assert captured[0].limit_units == declared_limit

    _seed(fake, limit=declared_limit + 1, generation="b" * 32)
    decision = await service.reserve(
        _reservation(),
        expected_limit_units=captured[0].limit_units,
        expected_generation=captured[0].generation,
    )

    assert decision.status == "LIMIT_MISMATCH"
    assert fake.state[b"count"] == b"0"
    assert len(fake.state) == 7


@pytest.mark.asyncio
async def test_readonly_reconciliation_pins_exact_limit_and_generation() -> None:
    fake = ScriptedRedis()
    declared_limit = 10**30 + 7
    _seed(fake, limit=declared_limit, generation="a" * 32)
    reserved = await _service(fake)[0].reserve(_reservation(declared_limit))
    assert reserved.status == "ADMITTED"
    before = dict(fake.state)
    service, _ = _service(fake)
    calls_before = list(fake.calls)

    identity = await service.reconcile_limit("team_a", declared_limit)

    assert identity.team_id == "team_a"
    assert identity.limit_units == declared_limit
    assert identity.generation == "a" * 32
    current = await service._read("team_a")
    assert current is not None and current[0].available_units == 0
    assert fake.state == before
    assert fake.calls[len(calls_before) :] == ["read", "read"]


@pytest.mark.asyncio
async def test_readonly_reconciliation_rejects_invalid_ledger() -> None:
    fake = ScriptedRedis()
    service, _ = _service(fake)
    with pytest.raises(BudgetContractError):
        await service.reconcile_limit("team_a", 10)

    _seed(fake, limit=11, generation="a" * 32)
    for expected in (10, 12):
        with pytest.raises(BudgetContractError):
            await service.reconcile_limit("team_a", expected)

    fake.state[b"limit"] = b"011"
    with pytest.raises(BudgetContractError):
        await service.reconcile_limit("team_a", 11)


@pytest.mark.asyncio
async def test_atomic_reservation_rejects_limit_or_generation_change_after_reconciliation() -> None:
    for changed_limit, changed_generation in (
        (10**30 + 8, "b" * 32),
        (10**30 + 7, "b" * 32),
    ):
        fake = ScriptedRedis()
        _seed(fake, limit=10**30 + 7, generation="a" * 32)
        service, _ = _service(fake)
        identity = await service.reconcile_limit("team_a", 10**30 + 7)

        def reprovision_after_read(
            fake=fake,
            changed_limit=changed_limit,
            changed_generation=changed_generation,
        ) -> None:
            fake.state[b"limit"] = str(changed_limit).encode()
            fake.state[b"generation"] = changed_generation.encode()

        fake.on_reserve = reprovision_after_read
        decision = await service.reserve(
            _reservation(),
            expected_limit_units=identity.limit_units,
            expected_generation=identity.generation,
        )

        assert decision.status == "LIMIT_MISMATCH"
        assert fake.state[b"count"] == b"0"
        assert len(fake.state) == 7


@pytest.mark.asyncio
async def test_legacy_reservation_without_expected_limit_keeps_existing_contract() -> None:
    fake = ScriptedRedis()
    _seed(fake, limit=10**30 + 7, generation="a" * 32)
    service, _ = _service(fake)

    decision = await service.reserve(_reservation())

    assert decision.status == "ADMITTED"
    assert fake.state[b"count"] == b"1"


@pytest.mark.asyncio
async def test_legacy_accounting_authorization_calls_reserve_without_new_keywords() -> None:
    fake = ScriptedRedis()
    service, _ = _service(fake)
    calls = []

    async def legacy_reserve(request):
        calls.append(request)
        return ReservationDecision("MISSING")

    service.reserve = legacy_reserve
    accounting = BudgetAttemptAccounting(service)
    target = ResolvedTarget("gemini", "synthetic")
    pricing = PricingSnapshot(target, Decimal("1"), Decimal("1"), "test")
    request = ChatCompletionRequest.model_validate(
        {"model": "auto", "messages": [{"role": "user", "content": "synthetic"}]}
    )

    result = await accounting.authorize(
        AuthenticatedTeam("team_a", "Synthetic team", "key_a"),
        request,
        target,
        pricing,
    )

    assert result.status == "UNAVAILABLE"
    assert len(calls) == 1
