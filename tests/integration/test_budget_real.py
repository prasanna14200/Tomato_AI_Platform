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
    MAX_STATE_VERSION,
    BudgetReservationService,
    ReservationRequest,
)
from services.gateway.accounting.money import AttemptCost
from services.gateway.accounting.pricing import PricingSnapshot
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
