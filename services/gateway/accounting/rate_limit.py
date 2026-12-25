"""Atomic, per-authenticated-key rolling RPM admission."""

import re
import secrets
from dataclasses import dataclass, field

from services.gateway.auth.models import AuthenticatedTeam
from shared.redis.client import RedisFoundation
from shared.redis.errors import RedisConfigurationError, RedisInvalidResponse
from shared.redis.keys import RedisKey, RedisKeys
from shared.redis.scripts import TrustedScript

WINDOW_MS = 60_000
IDLE_TTL_SECONDS = 65
_REQUEST_ID = re.compile(r"[0-9a-f]{32}\Z")


class RateLimitDeniedError(RuntimeError):
    def __init__(self, retry_after_seconds: int) -> None:
        if type(retry_after_seconds) is not int or not 1 <= retry_after_seconds <= 60:
            raise RedisConfigurationError from None
        self.retry_after_seconds = retry_after_seconds
        super().__init__("Per-key RPM limit exceeded.")


class RateLimitUnavailableError(RuntimeError):
    def __init__(self) -> None:
        super().__init__("Per-key RPM admission unavailable.")


# All argument checks and the future-clock check precede the first write. The
# script prunes expired entries, then either returns an existing admission,
# admits one new member, or denies without adding a member or refreshing TTL.
_ADMIT_LUA = """
if #KEYS ~= 1 or #ARGV ~= 2 then
  return {2, 0, 0, 0, 0}
end
local rpm = tonumber(ARGV[1])
local request_id = ARGV[2]
if not rpm or rpm < 1 or rpm > 10000 or rpm ~= math.floor(rpm)
   or not request_id or #request_id ~= 32
   or not string.match(request_id, '^[0-9a-f]+$') then
  return {2, 0, 0, 0, 0}
end
local clock = redis.call('TIME')
local seconds = tonumber(clock[1])
local micros = tonumber(clock[2])
if not seconds or not micros or seconds < 0 or seconds > 9007199254739
   or seconds ~= math.floor(seconds) or micros < 0 or micros >= 1000000
   or micros ~= math.floor(micros) then
  return {2, 0, 0, 0, 0}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if redis.call('ZCARD', KEYS[1]) > 10000 then
  return {2, 0, 0, 0, 0}
end
local newest = redis.call('ZREVRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if newest[2] and tonumber(newest[2]) > now then
  return {2, 0, 0, 0, 0}
end
local cutoff = now - 60000
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', cutoff)
local existing = redis.call('ZSCORE', KEYS[1], request_id)
local count = redis.call('ZCARD', KEYS[1])
if existing then
  return {1, 1, count, math.max(0, rpm - count), 0}
end
if count < rpm then
  redis.call('ZADD', KEYS[1], now, request_id)
  if redis.call('EXPIRE', KEYS[1], 65) ~= 1 then
    return {2, 0, 0, 0, 0}
  end
  return {1, 0, count + 1, rpm - count - 1, 0}
end
local offset = count - rpm
local boundary = redis.call('ZRANGE', KEYS[1], offset, offset, 'WITHSCORES')
if not boundary[2] then
  return {2, 0, 0, 0, 0}
end
local retry_ms = math.max(1, math.ceil(tonumber(boundary[2]) + 60000 - now))
return {0, 0, count, 0, retry_ms}
""".strip()


@dataclass(frozen=True, slots=True)
class RatePolicy:
    rpm: int

    def __post_init__(self) -> None:
        if type(self.rpm) is not int or not 1 <= self.rpm <= 10_000:
            raise ValueError("invalid trusted RPM policy")


@dataclass(frozen=True, slots=True)
class RateRequestId:
    value: str = field(repr=False)

    def __post_init__(self) -> None:
        if type(self.value) is not str or not _REQUEST_ID.fullmatch(self.value):
            raise ValueError("invalid trusted request identity")

    @classmethod
    def new(cls) -> "RateRequestId":
        return cls(secrets.token_hex(16))


@dataclass(frozen=True, slots=True)
class RateAdmission:
    admitted: bool
    rpm: int
    active_count: int
    remaining: int
    retry_after_seconds: int | None
    duplicate: bool

    def __post_init__(self) -> None:
        RatePolicy(self.rpm)
        if (
            type(self.admitted) is not bool
            or type(self.duplicate) is not bool
            or type(self.active_count) is not int
            or not 1 <= self.active_count <= 10_000
            or type(self.remaining) is not int
            or self.remaining != max(0, self.rpm - self.active_count)
        ):
            raise ValueError("invalid rate admission result")
        if self.admitted:
            if self.retry_after_seconds is not None or (
                not self.duplicate and self.active_count > self.rpm
            ):
                raise ValueError("invalid rate admission result")
        elif (
            self.duplicate
            or self.active_count < self.rpm
            or type(self.retry_after_seconds) is not int
            or not 1 <= self.retry_after_seconds <= 60
        ):
            raise ValueError("invalid rate admission result")


def _validate_reply(raw: object, rpm: int) -> RateAdmission:
    if (
        type(raw) not in {list, tuple}
        or len(raw) != 5
        or any(type(item) is not int for item in raw)
    ):
        raise ValueError("invalid rate admission result")
    flag, duplicate, count, remaining, retry_ms = raw
    if flag not in (0, 1) or duplicate not in (0, 1) or type(retry_ms) is not int:
        raise ValueError("invalid rate admission result")
    if flag == 1 and retry_ms != 0:
        raise ValueError("invalid rate admission result")
    if flag == 0 and not 1 <= retry_ms <= WINDOW_MS:
        raise ValueError("invalid rate admission result")
    result = RateAdmission(
        admitted=bool(flag),
        rpm=rpm,
        active_count=count,
        remaining=remaining,
        retry_after_seconds=(retry_ms + 999) // 1000 if flag == 0 else None,
        duplicate=bool(duplicate),
    )
    return result


class RedisRateRepository:
    """Execute one trusted atomic admission against the shared Redis client."""

    def __init__(self, foundation: RedisFoundation) -> None:
        if type(foundation) is not RedisFoundation:
            raise RedisConfigurationError from None
        self._foundation = foundation

    async def admit(
        self, key: RedisKey, policy: RatePolicy, request_id: RateRequestId
    ) -> RateAdmission:
        if (
            type(key) is not RedisKey
            or key.namespace != self._foundation.options.namespace
            or not key.value.startswith(key.namespace + ":rpm:{key:")
            or type(policy) is not RatePolicy
            or type(request_id) is not RateRequestId
        ):
            raise RedisConfigurationError from None
        script = TrustedScript(
            "rate_admit_v1",
            _ADMIT_LUA,
            lambda raw: _validate_reply(raw, policy.rpm),
        )
        result = await self._foundation.execute_script(
            script, (key,), (policy.rpm, request_id.value)
        )
        if type(result) is not RateAdmission or result.rpm != policy.rpm:
            raise RedisInvalidResponse from None
        return result


class RateLimitService:
    """Bind admission to a trusted authenticated key identity."""

    def __init__(self, foundation: RedisFoundation) -> None:
        self._repository = RedisRateRepository(foundation)
        self._keys = RedisKeys(foundation.options.namespace)

    def new_request_id(self) -> RateRequestId:
        return RateRequestId.new()

    async def admit(
        self, team: AuthenticatedTeam, policy: RatePolicy, request_id: RateRequestId
    ) -> RateAdmission:
        if type(team) is not AuthenticatedTeam or type(policy) is not RatePolicy:
            raise RedisConfigurationError from None
        return await self._repository.admit(
            self._keys.rate_history(team.key_id), policy, request_id
        )
