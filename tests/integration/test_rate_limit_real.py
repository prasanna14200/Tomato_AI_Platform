"""Opt-in execution of the actual RPM Lua script against isolated Redis keys."""

import asyncio
import os
import uuid

import pytest
from pydantic import SecretStr

from services.gateway.accounting.rate_limit import (
    _ADMIT_LUA,
    RateLimitService,
    RatePolicy,
    RateRequestId,
)
from services.gateway.auth.models import AuthenticatedTeam
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.errors import RedisConnectivityError, RedisInvalidResponse
from shared.redis.keys import RedisKeys


def _configured_foundation() -> tuple[RedisFoundation, RedisKeys]:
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


@pytest.mark.asyncio
async def test_actual_lua_sequential_duplicate_isolation_and_ttl() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = _configured_foundation()
    service = RateLimitService(foundation)
    alice = AuthenticatedTeam("team", "Team", "key_alice")
    bob = AuthenticatedTeam("team", "Team", "key_bob")
    first_id, second_id, third_id = (RateRequestId.new() for _ in range(3))
    first_key = keys.rate_history(alice.key_id)
    second_key = keys.rate_history(bob.key_id)
    try:
        await foundation.check_connectivity()
        first = await service.admit(alice, RatePolicy(2), first_id)
        second = await service.admit(alice, RatePolicy(2), second_id)
        denied = await service.admit(alice, RatePolicy(2), third_id)
        score_before = await foundation._client.zscore(first_key.value, first_id.value)
        ttl_before = await foundation._client.ttl(first_key.value)
        duplicate = await service.admit(alice, RatePolicy(1), first_id)
        score_after = await foundation._client.zscore(first_key.value, first_id.value)
        ttl_after = await foundation._client.ttl(first_key.value)
        raised = await service.admit(alice, RatePolicy(3), third_id)
        other = await service.admit(bob, RatePolicy(1), RateRequestId.new())
        assert (first.admitted, second.admitted, denied.admitted) == (True, True, False)
        assert denied.retry_after_seconds is not None and 1 <= denied.retry_after_seconds <= 60
        assert duplicate.admitted and duplicate.duplicate and duplicate.active_count == 2
        assert duplicate.remaining == 0 and score_before == score_after
        assert 1 <= ttl_after <= ttl_before <= 65
        assert raised.admitted and raised.active_count == 3
        assert other.admitted and other.active_count == 1
        assert await foundation._client.zcard(first_key.value) == 3
    finally:
        await foundation._client.delete(first_key.value, second_key.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_concurrency_boundary_and_reduced_policy_order_statistic() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = _configured_foundation()
    service = RateLimitService(foundation)
    team = AuthenticatedTeam("team", "Team", "key_concurrent")
    key = keys.rate_history(team.key_id)
    ordered_key = keys.rate_history("key_ordered")
    try:
        await foundation.check_connectivity()
        results = await asyncio.gather(
            *(service.admit(team, RatePolicy(3), RateRequestId.new()) for _ in range(10))
        )
        assert sum(result.admitted for result in results) == 3
        assert await foundation._client.zcard(key.value) == 3
        clock = await foundation._client.time()
        now_ms = clock[0] * 1000 + clock[1] // 1000
        members = {RateRequestId.new().value: now_ms - age for age in (45_000, 30_000, 15_000, 0)}
        await foundation._client.zadd(ordered_key.value, members)
        await foundation._client.expire(ordered_key.value, 65)
        ordered_team = AuthenticatedTeam("team", "Team", "key_ordered")
        denied = await service.admit(ordered_team, RatePolicy(2), RateRequestId.new())
        assert not denied.admitted and denied.active_count == 4
        assert denied.retry_after_seconds is not None
        assert 40 <= denied.retry_after_seconds <= 46
        assert await foundation._client.zcard(ordered_key.value) == 4
        expired_key = keys.rate_history("key_expired")
        old_id = RateRequestId.new()
        await foundation._client.zadd(expired_key.value, {old_id.value: now_ms - 60_000})
        expired_team = AuthenticatedTeam("team", "Team", "key_expired")
        replacement = await service.admit(expired_team, RatePolicy(1), RateRequestId.new())
        assert replacement.admitted and replacement.active_count == 1
        assert await foundation._client.zcard(expired_key.value) == 1
        same_key = keys.rate_history("key_same_time")
        same_members = {RateRequestId.new().value: now_ms for _ in range(2)}
        await foundation._client.zadd(same_key.value, same_members)
        await foundation._client.expire(same_key.value, 65)
        same_team = AuthenticatedTeam("team", "Team", "key_same_time")
        same_result = await service.admit(same_team, RatePolicy(2), RateRequestId.new())
        assert not same_result.admitted and same_result.active_count == 2
        assert await foundation._client.zcard(same_key.value) == 2
    finally:
        await foundation._client.delete(
            key.value,
            ordered_key.value,
            keys.rate_history("key_expired").value,
            keys.rate_history("key_same_time").value,
        )
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_rejects_wrong_arguments_and_corrupt_history_before_mutation() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = _configured_foundation()
    service = RateLimitService(foundation)
    key = keys.rate_history("key_corrupt")
    wrong_type = keys.rate_history("key_wrong_type")
    request = RateRequestId.new()
    team = AuthenticatedTeam("team", "Team", "key_corrupt")
    try:
        await foundation.check_connectivity()
        assert await foundation._client.eval(
            _ADMIT_LUA, 1, key.value, 1, request.value, "extra"
        ) == [2, 0, 0, 0, 0]
        assert await foundation._client.eval(_ADMIT_LUA, 0, 1, request.value) == [2, 0, 0, 0, 0]
        assert await foundation._client.exists(key.value) == 0

        await foundation._client.set(wrong_type.value, "synthetic-value", ex=65)
        with pytest.raises(RedisConnectivityError):
            await service.admit(
                AuthenticatedTeam("team", "Team", "key_wrong_type"), RatePolicy(1), request
            )

        clock = await foundation._client.time()
        now_ms = clock[0] * 1000 + clock[1] // 1000
        old_id, future_id = RateRequestId.new(), RateRequestId.new()
        await foundation._client.zadd(
            key.value, {old_id.value: now_ms - 60_001, future_id.value: now_ms + 100_000}
        )
        with pytest.raises(RedisInvalidResponse):
            await service.admit(team, RatePolicy(1), request)
        assert await foundation._client.zcard(key.value) == 2

        await foundation._client.delete(key.value)
        members = {RateRequestId.new().value: now_ms for _ in range(10_001)}
        await foundation._client.zadd(key.value, members)
        await foundation._client.expire(key.value, 65)
        with pytest.raises(RedisInvalidResponse):
            await service.admit(team, RatePolicy(10_000), request)
        assert await foundation._client.zcard(key.value) == 10_001
    finally:
        await foundation._client.delete(key.value, wrong_type.value)
        await foundation.aclose()


@pytest.mark.asyncio
async def test_actual_lua_exact_window_and_fractional_retry_with_fixed_time() -> None:
    if os.getenv("RUN_REDIS_INTEGRATION") != "1":
        pytest.skip("real Redis test requires RUN_REDIS_INTEGRATION=1")
    foundation, keys = _configured_foundation()
    now_ms = 1_700_000_000_000
    source = _ADMIT_LUA.replace(
        "local clock = redis.call('TIME')", "local clock = {'1700000000', '0'}"
    )
    assert source != _ADMIT_LUA
    boundary = keys.rate_history("key_boundary")
    inside = keys.rate_history("key_inside")
    fractional = keys.rate_history("key_fractional")
    try:
        await foundation.check_connectivity()
        await foundation._client.zadd(boundary.value, {RateRequestId.new().value: now_ms - 60_000})
        admitted = await foundation._client.eval(
            source, 1, boundary.value, 1, RateRequestId.new().value
        )
        assert admitted == [1, 0, 1, 0, 0]
        assert await foundation._client.zcard(boundary.value) == 1

        await foundation._client.zadd(inside.value, {RateRequestId.new().value: now_ms - 59_999})
        denied = await foundation._client.eval(
            source, 1, inside.value, 1, RateRequestId.new().value
        )
        assert denied == [0, 0, 1, 0, 1]
        assert await foundation._client.zcard(inside.value) == 1

        await foundation._client.zadd(
            fractional.value, {RateRequestId.new().value: now_ms - 59_000 + 0.5}
        )
        fractional_reply = await foundation._client.eval(
            source, 1, fractional.value, 1, RateRequestId.new().value
        )
        assert fractional_reply == [0, 0, 1, 0, 1001]
    finally:
        await foundation._client.delete(boundary.value, inside.value, fractional.value)
        await foundation.aclose()
