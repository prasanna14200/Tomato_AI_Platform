"""Rate admission contracts with scripted replies; these do not execute Lua."""

import asyncio
from dataclasses import FrozenInstanceError

import pytest
from pydantic import SecretStr
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from services.gateway.accounting.rate_limit import (
    IDLE_TTL_SECONDS,
    WINDOW_MS,
    RateAdmission,
    RateLimitService,
    RatePolicy,
    RateRequestId,
    RedisRateRepository,
)
from services.gateway.auth.models import AuthenticatedTeam
from shared.config import Settings
from shared.redis.client import RedisFoundation, RedisOptions
from shared.redis.errors import (
    RedisConfigurationError,
    RedisConnectivityError,
    RedisInvalidResponse,
    RedisOperationTimeout,
)
from shared.redis.keys import RedisKeys


class ReplyRedis:
    def __init__(self, *replies: object) -> None:
        self.replies = list(replies)
        self.calls: list[tuple[object, ...]] = []

    async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
        self.calls.append((sha, numkeys, *values))
        result = self.replies.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


def foundation(fake: ReplyRedis) -> RedisFoundation:
    settings = Settings(
        _env_file=None,
        enable_redis_foundation=True,
        redis_url=SecretStr("redis://127.0.0.1:6379/0"),
    )
    return RedisFoundation(RedisOptions.from_settings(settings), fake, owns_client=False)


def team(key_id: str = "key_a", team_id: str = "team_a") -> AuthenticatedTeam:
    return AuthenticatedTeam(team_id, "Team", key_id)


def request_id(value: str = "a" * 32) -> RateRequestId:
    return RateRequestId(value)


@pytest.mark.parametrize("rpm", [False, True, 0, 10001, 1.0, "1", -1])
def test_policy_rejects_invalid_values(rpm: object) -> None:
    with pytest.raises(ValueError, match="invalid trusted RPM policy"):
        RatePolicy(rpm)  # type: ignore[arg-type]


def test_policy_bounds_and_immutability() -> None:
    assert RatePolicy(1).rpm == 1
    assert RatePolicy(10_000).rpm == 10_000
    with pytest.raises(FrozenInstanceError):
        RatePolicy(1).rpm = 2  # type: ignore[misc]
    assert (WINDOW_MS, IDLE_TTL_SECONDS) == (60_000, 65)


def test_numeric_subclasses_cannot_bypass_policy_or_result_validation() -> None:
    class Number(int):
        pass

    with pytest.raises(ValueError):
        RatePolicy(Number(1))
    with pytest.raises(ValueError):
        RateAdmission(True, 1, Number(1), 0, None, False)


@pytest.mark.parametrize("value", ["", "a" * 31, "a" * 33, "A" * 32, "a" * 31 + ":", "é" * 32])
def test_request_identity_rejects_untrusted_values(value: str) -> None:
    with pytest.raises(ValueError, match="invalid trusted request identity"):
        RateRequestId(value)


def test_server_generated_request_ids_are_bounded_and_unique() -> None:
    first, second = RateRequestId.new(), RateRequestId.new()
    assert first != second
    assert len(first.value.encode("utf-8")) == 32
    assert first.value not in repr(first)


@pytest.mark.parametrize(
    "reply,expected",
    [
        ([1, 0, 1, 2, 0], (True, 1, 2, None, False)),
        ([1, 0, 3, 0, 0], (True, 3, 0, None, False)),
        ([0, 0, 3, 0, 1], (False, 3, 0, 1, False)),
        ([0, 0, 3, 0, 1000], (False, 3, 0, 1, False)),
        ([0, 0, 3, 0, 1001], (False, 3, 0, 2, False)),
        ([0, 0, 3, 0, 60000], (False, 3, 0, 60, False)),
        ([1, 1, 4, 0, 0], (True, 4, 0, None, True)),
    ],
)
@pytest.mark.asyncio
async def test_contract_decodes_valid_replies(
    reply: list[int], expected: tuple[object, ...]
) -> None:
    fake = ReplyRedis(reply)
    result = await RateLimitService(foundation(fake)).admit(team(), RatePolicy(3), request_id())
    assert (
        result.admitted,
        result.active_count,
        result.remaining,
        result.retry_after_seconds,
        result.duplicate,
    ) == expected
    assert fake.calls[0][1:] == (1, "tomato:m3:v1:rpm:{key:key_a}:history", 3, "a" * 32)


@pytest.mark.parametrize(
    "reply",
    [
        None,
        b"synthetic-secret",
        [1, 0, 1, 2],
        [True, 0, 1, 2, 0],
        [2, 0, 1, 2, 0],
        [1, 2, 1, 2, 0],
        [1, 0, 1, 2, 1],
        [1, 0, 4, 0, 0],
        [0, 0, 2, 1, 1],
        [0, 1, 3, 0, 1],
        [0, 0, 3, 0, 0],
        [0, 0, 3, 0, 60001],
        [1, 0, 1, -1, 0],
        [1, 0, 10001, 0, 0],
    ],
)
@pytest.mark.asyncio
async def test_malformed_replies_fail_safely(reply: object) -> None:
    with pytest.raises(RedisInvalidResponse) as caught:
        await RateLimitService(foundation(ReplyRedis(reply))).admit(
            team(), RatePolicy(3), request_id()
        )
    assert "synthetic-secret" not in repr(caught.value)


def test_result_direct_invariants_and_immutability() -> None:
    valid = RateAdmission(True, 2, 3, 0, None, True)
    with pytest.raises(FrozenInstanceError):
        valid.remaining = 1  # type: ignore[misc]
    for values in (
        (True, 2, 3, 0, None, False),
        (False, 2, 1, 1, 1, False),
        (False, 2, 2, 0, 1, True),
        (True, 2, 1, 1, 1, False),
        (True, 2, True, 1, None, False),
        (1, 2, 1, 1, None, False),
        (True, 2, 1, 1, None, 0),
        (False, 2, 2, 0, True, False),
        (False, 2, 2, 0, 0, False),
        (True, 2, 0, 2, None, False),
    ):
        with pytest.raises(ValueError):
            RateAdmission(*values)


@pytest.mark.asyncio
async def test_key_histories_are_independent_and_team_membership_does_not_merge_them() -> None:
    fake = ReplyRedis([1, 0, 1, 0, 0], [1, 0, 1, 0, 0], [1, 0, 1, 0, 0])
    service = RateLimitService(foundation(fake))
    for identity in (team("key_a", "same"), team("key_b", "same"), team("key_a", "other")):
        await service.admit(identity, RatePolicy(1), request_id())
    assert fake.calls[0][2] == fake.calls[2][2]
    assert fake.calls[0][2] != fake.calls[1][2]


@pytest.mark.asyncio
async def test_repository_rejects_budget_key_and_wrong_namespace() -> None:
    repo = RedisRateRepository(foundation(ReplyRedis()))
    with pytest.raises(RedisConfigurationError):
        await repo.admit(
            RedisKeys("tomato:m3:v1").team_accounting("t"), RatePolicy(1), request_id()
        )
    with pytest.raises(RedisConfigurationError):
        await repo.admit(RedisKeys("other:m3:v1").rate_history("k"), RatePolicy(1), request_id())
    for key in (
        RedisKeys("tomato:m3:v1").attempt_reservation("t", "a"),
        RedisKeys("tomato:m3:v1").outstanding_liability("t", "a"),
        RedisKeys("tomato:m3:v1").operation_idempotency("t", "a"),
    ):
        with pytest.raises(RedisConfigurationError):
            await repo.admit(key, RatePolicy(1), request_id())


@pytest.mark.asyncio
async def test_repository_rejects_result_with_another_policy_rpm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis_foundation = foundation(ReplyRedis())

    async def inconsistent(*_args: object) -> RateAdmission:
        return RateAdmission(True, 2, 1, 1, None, False)

    monkeypatch.setattr(redis_foundation, "execute_script", inconsistent)
    repository = RedisRateRepository(redis_foundation)
    with pytest.raises(RedisInvalidResponse):
        await repository.admit(
            RedisKeys("tomato:m3:v1").rate_history("k"), RatePolicy(1), request_id()
        )


@pytest.mark.parametrize(
    "failure,error",
    [
        (RedisTimeoutError("synthetic-secret"), RedisOperationTimeout),
        (RedisConnectionError("synthetic-secret"), RedisConnectivityError),
    ],
)
@pytest.mark.asyncio
async def test_ambiguous_storage_failure_does_not_replay(
    failure: Exception, error: type[Exception]
) -> None:
    fake = ReplyRedis(failure)
    with pytest.raises(error) as caught:
        await RateLimitService(foundation(fake)).admit(team(), RatePolicy(1), request_id())
    assert len(fake.calls) == 1
    assert "synthetic-secret" not in repr(caught.value)


@pytest.mark.asyncio
async def test_cancellation_propagates_without_replay() -> None:
    entered = asyncio.Event()
    blocker = asyncio.Event()

    class BlockingRedis(ReplyRedis):
        async def evalsha(self, sha: str, numkeys: int, *values: object) -> object:
            self.calls.append((sha, numkeys, *values))
            entered.set()
            await blocker.wait()
            return [1, 0, 1, 0, 0]

    fake = BlockingRedis()
    task = asyncio.create_task(
        RateLimitService(foundation(fake)).admit(team(), RatePolicy(1), request_id())
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(fake.calls) == 1
