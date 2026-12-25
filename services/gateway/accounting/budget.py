"""Standalone exact team budget reservation; no provider lifecycle integration."""

from __future__ import annotations

import json
import re
import secrets
from dataclasses import dataclass, field
from typing import Literal, Protocol, runtime_checkable

from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS, AttemptCost
from services.gateway.accounting.pricing import (
    PricingSnapshot,
    _per_token_units,
    estimate_request_cost,
)
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget
from shared.redis.client import RedisFoundation
from shared.redis.errors import (
    RedisConfigurationError,
    RedisConnectivityError,
    RedisInvalidResponse,
    RedisOperationTimeout,
)
from shared.redis.keys import RedisKeys
from shared.redis.scripts import TrustedScript

MAX_CUMULATIVE_UNITS = 10**60 - 1
MAX_STATE_VERSION = 10**18 - 1
MAX_RESERVATIONS = 1_024
MAX_CAS_ATTEMPTS = 3
_ID = re.compile(r"[0-9a-f]{32}\Z")
_NATURAL = re.compile(r"(?:0|[1-9][0-9]*)\Z")
_BASE = frozenset(("team", "generation", "limit", "settled", "held", "version", "count"))

_READ = """
if #KEYS ~= 1 or #ARGV ~= 0 then return {3} end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then return {0} end
if kind ~= 'hash' then return {2} end
if redis.call('HLEN', KEYS[1]) > 2055 then return {2} end
return {1, redis.call('HGETALL', KEYS[1])}
""".strip()

_INIT = """
if #KEYS ~= 1 or #ARGV ~= 3 then return 2 end
if #ARGV[1] < 1 or #ARGV[1] > 64
   or not string.match(ARGV[1], '^[A-Za-z0-9][A-Za-z0-9_-]*$')
   or #ARGV[2] ~= 32 or not string.match(ARGV[2], '^[0-9a-f]+$')
   or #ARGV[3] < 1 or #ARGV[3] > 60
   or not string.match(ARGV[3], '^%d+$')
   or (#ARGV[3] > 1 and string.sub(ARGV[3], 1, 1) == '0') then return 2 end
if redis.call('EXISTS', KEYS[1]) ~= 0 then return 0 end
redis.call('HSET', KEYS[1], 'team', ARGV[1], 'generation', ARGV[2],
  'limit', ARGV[3], 'settled', '0', 'held', '0', 'version', '0', 'count', '0')
return 1
""".strip()

_RESERVE = """
if #KEYS ~= 1 or #ARGV ~= 13 then return 2 end
local function natural(s, maximum)
  return s and #s >= 1 and #s <= maximum and string.match(s, '^%d+$')
    and (#s == 1 or string.sub(s, 1, 1) ~= '0')
end
local function increment(s)
  local digits = {}
  local carry = 1
  for i = #s, 1, -1 do
    local digit = string.byte(s, i) - 48 + carry
    if digit == 10 then digit = 0 else carry = 0 end
    digits[i] = string.char(48 + digit)
  end
  return (carry == 1 and '1' or '') .. table.concat(digits)
end
if #ARGV[1] < 1 or #ARGV[1] > 64
   or not string.match(ARGV[1], '^[A-Za-z0-9][A-Za-z0-9_-]*$')
   or #ARGV[2] ~= 32 or not string.match(ARGV[2], '^[0-9a-f]+$')
   or not natural(ARGV[3], 60) or not natural(ARGV[4], 60)
   or not natural(ARGV[5], 60) or not natural(ARGV[6], 18)
   or not natural(ARGV[7], 4) or not natural(ARGV[8], 18)
   or not natural(ARGV[9], 60) or not natural(ARGV[10], 4)
   or tonumber(ARGV[7]) >= 1024 or ARGV[8] ~= increment(ARGV[6])
   or tonumber(ARGV[10]) ~= tonumber(ARGV[7]) + 1
   or #ARGV[11] ~= 34 or not string.match(ARGV[11], '^a:[0-9a-f]+$')
   or #ARGV[12] ~= 34 or not string.match(ARGV[12], '^o:[0-9a-f]+$')
   or ARGV[11] == ARGV[12]
   or #ARGV[13] < 1 or #ARGV[13] > 4096 then return 2 end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then return 2 end
local names = {'team','generation','limit','settled','held','version','count'}
for i = 1, 7 do
  if redis.call('HGET', KEYS[1], names[i]) ~= ARGV[i] then return 0 end
end
if redis.call('HLEN', KEYS[1]) ~= 7 + 2 * tonumber(ARGV[7]) then return 0 end
if redis.call('HEXISTS', KEYS[1], ARGV[11]) ~= 0
   or redis.call('HEXISTS', KEYS[1], ARGV[12]) ~= 0 then return 0 end
redis.call('HSET', KEYS[1], 'version', ARGV[8], 'held', ARGV[9],
  'count', ARGV[10], ARGV[11], ARGV[13], ARGV[12], ARGV[11])
return 1
""".strip()

_TRANSITION = """
if #KEYS ~= 1 or #ARGV ~= 15 then return 2 end
local function natural(s, maximum)
  return s and #s >= 1 and #s <= maximum and string.match(s, '^%d+$')
    and (#s == 1 or string.sub(s, 1, 1) ~= '0')
end
local function increment(s)
  local digits = {}
  local carry = 1
  for i = #s, 1, -1 do
    local digit = string.byte(s, i) - 48 + carry
    if digit == 10 then digit = 0 else carry = 0 end
    digits[i] = string.char(48 + digit)
  end
  return (carry == 1 and '1' or '') .. table.concat(digits)
end
if #ARGV[1] < 1 or #ARGV[1] > 64
   or not string.match(ARGV[1], '^[A-Za-z0-9][A-Za-z0-9_-]*$')
   or #ARGV[2] ~= 32 or not string.match(ARGV[2], '^[0-9a-f]+$')
   or not natural(ARGV[3], 60) or not natural(ARGV[4], 60)
   or not natural(ARGV[5], 60) or not natural(ARGV[6], 18)
   or not natural(ARGV[7], 4) or tonumber(ARGV[7]) > 1024
   or #ARGV[8] ~= 34 or not string.match(ARGV[8], '^a:[0-9a-f]+$')
   or #ARGV[9] ~= 34 or not string.match(ARGV[9], '^o:[0-9a-f]+$')
   or #ARGV[10] < 1 or #ARGV[10] > 4096
   or #ARGV[11] < 1 or #ARGV[11] > 4096
   or not natural(ARGV[12], 18) or ARGV[12] ~= increment(ARGV[6])
   or not natural(ARGV[13], 60)
   or (ARGV[14] ~= 'IN_FLIGHT' and ARGV[14] ~= 'RELEASED')
   or not natural(ARGV[15], 38) then return 2 end
if ARGV[14] == 'IN_FLIGHT' then
  if ARGV[13] ~= ARGV[5] then return 2 end
end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then return 2 end
local names = {'team','generation','limit','settled','held','version','count'}
for i = 1, 7 do
  if redis.call('HGET', KEYS[1], names[i]) ~= ARGV[i] then return 0 end
end
if redis.call('HLEN', KEYS[1]) ~= 7 + 2 * tonumber(ARGV[7])
   or redis.call('HGET', KEYS[1], ARGV[8]) ~= ARGV[10]
   or redis.call('HGET', KEYS[1], ARGV[9]) ~= ARGV[8] then return 0 end
redis.call('HSET', KEYS[1], 'version', ARGV[12], 'held', ARGV[13], ARGV[8], ARGV[11])
return 1
""".strip()


class BudgetContractError(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid trusted budget contract.")


def _identity(value: str) -> None:
    if type(value) is not str or not _ID.fullmatch(value):
        raise BudgetContractError from None


def _number(value: int, maximum: int) -> None:
    if type(value) is not int or not 0 <= value <= maximum:
        raise BudgetContractError from None


def _parse_number(raw: str, maximum: int) -> int:
    if type(raw) is not str or len(raw) > len(str(maximum)) or not _NATURAL.fullmatch(raw):
        raise BudgetContractError from None
    value = int(raw)
    _number(value, maximum)
    return value


@dataclass(frozen=True, slots=True)
class TeamBudgetState:
    team_id: str
    generation: str = field(repr=False)
    limit_units: int
    settled_units: int
    held_units: int
    version: int
    reservation_count: int

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise BudgetContractError from None
        if type(self.team_id) is not str:
            raise BudgetContractError from None
        _identity(self.generation)
        for value in (self.limit_units, self.settled_units, self.held_units):
            _number(value, MAX_CUMULATIVE_UNITS)
        _number(self.version, MAX_STATE_VERSION)
        _number(self.reservation_count, MAX_RESERVATIONS)
        if self.reservation_count > self.version:
            raise BudgetContractError from None

    @property
    def available_units(self) -> int:
        return self.limit_units - self.settled_units - self.held_units


@dataclass(frozen=True, slots=True)
class ReservationId:
    value: str = field(repr=False)

    def __post_init__(self) -> None:
        _identity(self.value)

    @classmethod
    def new(cls) -> ReservationId:
        return cls(secrets.token_hex(16))


@dataclass(frozen=True, slots=True)
class ReservationRequest:
    team_id: str
    attempt_id: ReservationId
    operation_id: ReservationId
    amount: AttemptCost
    pricing: PricingSnapshot = field(repr=False)

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise BudgetContractError from None
        if (
            type(self.team_id) is not str
            or type(self.attempt_id) is not ReservationId
            or type(self.operation_id) is not ReservationId
            or self.attempt_id == self.operation_id
            or type(self.amount) is not AttemptCost
            or type(self.pricing) is not PricingSnapshot
        ):
            raise BudgetContractError from None
        for value in (self.pricing.target.provider, self.pricing.target.model):
            try:
                size = len(value.encode("utf-8"))
            except UnicodeEncodeError:
                raise BudgetContractError from None
            if not 1 <= size <= 256:
                raise BudgetContractError from None

    @classmethod
    def new(cls, team_id: str, amount: AttemptCost, pricing: PricingSnapshot) -> ReservationRequest:
        return cls(team_id, ReservationId.new(), ReservationId.new(), amount, pricing)

    def payload(
        self,
        generation: str,
        version: int,
        *,
        status: Literal["RESERVED", "IN_FLIGHT", "RELEASED"] = "RESERVED",
        transition_id: ReservationId | None = None,
    ) -> str:
        """Canonical bounded record; numeric price units preserve exact tariff values."""
        _identity(generation)
        _number(version, MAX_STATE_VERSION)
        if version == 0:
            raise BudgetContractError from None
        if type(status) is not str or status not in {"RESERVED", "IN_FLIGHT", "RELEASED"}:
            raise BudgetContractError from None
        if (status == "RESERVED") != (transition_id is None):
            raise BudgetContractError from None
        if transition_id is not None:
            if type(transition_id) is not ReservationId:
                raise BudgetContractError from None
            _identity(transition_id.value)
        snapshot = _snapshot_request(self)
        fields = {
            "team": snapshot.team_id,
            "attempt": snapshot.attempt_id.value,
            "operation": snapshot.operation_id.value,
            "amount": snapshot.amount.to_storage(),
            "provider": snapshot.pricing.target.provider,
            "model": snapshot.pricing.target.model,
            "input_price": str(_per_token_units(snapshot.pricing.input_inr_per_million_tokens)),
            "output_price": str(_per_token_units(snapshot.pricing.output_inr_per_million_tokens)),
            "provenance": snapshot.pricing.metadata_provenance,
            "generation": generation,
            "version": str(version),
            "status": status,
        }
        if transition_id is not None:
            fields["transition"] = transition_id.value
        result = json.dumps(
            fields,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        if len(result.encode("utf-8")) > 4096:
            raise BudgetContractError from None
        return result


@dataclass(frozen=True, slots=True)
class ReservationRecord:
    request: ReservationRequest
    generation: str = field(repr=False)
    state_version: int
    status: Literal["RESERVED", "IN_FLIGHT", "RELEASED"] = "RESERVED"
    transition_id: ReservationId | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if (
            type(self.request) is not ReservationRequest
            or type(self.status) is not str
            or self.status not in {"RESERVED", "IN_FLIGHT", "RELEASED"}
        ):
            raise BudgetContractError from None
        if (self.status == "RESERVED") != (self.transition_id is None):
            raise BudgetContractError from None
        if self.transition_id is not None and type(self.transition_id) is not ReservationId:
            raise BudgetContractError from None
        _identity(self.generation)
        _number(self.state_version, MAX_STATE_VERSION)
        if self.state_version == 0:
            raise BudgetContractError from None

    def to_storage(self) -> str:
        return self.request.payload(
            self.generation,
            self.state_version,
            status=self.status,
            transition_id=self.transition_id,
        )


def _snapshot_request(request: ReservationRequest) -> ReservationRequest:
    """Copy and validate nested financial values before the first network suspension."""
    try:
        if (
            type(request) is not ReservationRequest
            or type(request.attempt_id) is not ReservationId
            or type(request.operation_id) is not ReservationId
            or type(request.amount) is not AttemptCost
            or type(request.pricing) is not PricingSnapshot
            or type(request.pricing.target) is not ResolvedTarget
            or type(request.pricing.target.provider) is not str
            or type(request.pricing.target.model) is not str
        ):
            raise BudgetContractError from None
        target = ResolvedTarget(request.pricing.target.provider, request.pricing.target.model)
        pricing = PricingSnapshot(
            target,
            request.pricing.input_inr_per_million_tokens,
            request.pricing.output_inr_per_million_tokens,
            request.pricing.metadata_provenance,
        )
        return ReservationRequest(
            request.team_id,
            ReservationId(request.attempt_id.value),
            ReservationId(request.operation_id.value),
            AttemptCost(request.amount.units),
            pricing,
        )
    except (ValueError, TypeError, AttributeError):
        raise BudgetContractError from None


Status = Literal[
    "ADMITTED",
    "EXISTING",
    "INSUFFICIENT",
    "MISSING",
    "CONFLICT",
    "CORRUPTED",
    "CONTENTION",
    "CAPACITY",
    "VERSION_EXHAUSTED",
    "BOUNDS",
    "UNAVAILABLE",
    "AMBIGUOUS",
]


@dataclass(frozen=True, slots=True)
class ReservationDecision:
    status: Status
    state: TeamBudgetState | None = None
    record: ReservationRecord | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in Status.__args__:
            raise BudgetContractError from None
        if self.state is not None and type(self.state) is not TeamBudgetState:
            raise BudgetContractError from None
        if self.record is not None and type(self.record) is not ReservationRecord:
            raise BudgetContractError from None
        if (
            self.status in {"ADMITTED", "EXISTING"} and (self.record is None or self.state is None)
        ) or (self.status not in {"ADMITTED", "EXISTING"} and self.record is not None):
            raise BudgetContractError from None
        if (
            self.record is not None
            and self.state is not None
            and (
                self.record.request.team_id != self.state.team_id
                or self.record.generation != self.state.generation
                or self.record.state_version > self.state.version
            )
        ):
            raise BudgetContractError from None

    @property
    def admitted(self) -> bool:
        return self.status in {"ADMITTED", "EXISTING"}


TransitionStatus = Literal[
    "NEW",
    "EXISTING",
    "CONFLICT",
    "MISSING",
    "CORRUPTED",
    "CONTENTION",
    "VERSION_EXHAUSTED",
    "UNAVAILABLE",
    "AMBIGUOUS",
]


@dataclass(frozen=True, slots=True)
class TransitionDecision:
    status: TransitionStatus
    state: TeamBudgetState | None = None
    record: ReservationRecord | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in TransitionStatus.__args__:
            raise BudgetContractError from None
        if self.state is not None and type(self.state) is not TeamBudgetState:
            raise BudgetContractError from None
        if (self.status in {"NEW", "EXISTING"}) != (type(self.record) is ReservationRecord):
            raise BudgetContractError from None
        if (
            self.record is not None
            and self.state is not None
            and (
                self.record.request.team_id != self.state.team_id
                or self.record.generation != self.state.generation
                or self.record.state_version > self.state.version
                or self.record.status == "RESERVED"
            )
        ):
            raise BudgetContractError from None

    @property
    def newly_authorized(self) -> bool:
        return (
            self.status == "NEW" and self.record is not None and self.record.status == "IN_FLIGHT"
        )


AttemptAccountingStatus = Literal[
    "AUTHORIZED",
    "DENIED",
    "AMBIGUOUS",
    "UNAVAILABLE",
]


@dataclass(frozen=True, slots=True)
class AttemptAccountingAuthorization:
    """A one-use proof that a newly confirmed IN_FLIGHT transition owns this attempt."""

    record: ReservationRecord = field(repr=False)
    transition_id: ReservationId = field(repr=False)
    _used: bool = field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if (
            type(self.record) is not ReservationRecord
            or self.record.status != "IN_FLIGHT"
            or type(self.transition_id) is not ReservationId
        ):
            raise BudgetContractError from None

    def is_owned_by(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
        pricing: PricingSnapshot,
    ) -> bool:
        if self._used:
            return False
        if (
            type(team) is not AuthenticatedTeam
            or type(request) is not ChatCompletionRequest
            or type(target) is not ResolvedTarget
            or type(pricing) is not PricingSnapshot
        ):
            return False
        snapshot = self.record.request
        if (
            snapshot.team_id != team.team_id
            or snapshot.pricing.target != target
            or snapshot.pricing != pricing
            or snapshot.attempt_id == snapshot.operation_id
        ):
            return False
        try:
            estimated = estimate_request_cost(request, pricing)
        except (TypeError, ValueError):
            return False
        owned = (
            snapshot.amount == estimated.cost
            and snapshot.pricing.target.provider == target.provider
            and snapshot.pricing.target.model == target.model
        )
        if owned:
            object.__setattr__(self, "_used", True)
        return owned


@dataclass(frozen=True, slots=True)
class AttemptAccountingDecision:
    status: AttemptAccountingStatus
    authorization: AttemptAccountingAuthorization | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in AttemptAccountingStatus.__args__:
            raise BudgetContractError from None
        if (self.status == "AUTHORIZED") != (
            type(self.authorization) is AttemptAccountingAuthorization
        ):
            raise BudgetContractError from None

    @property
    def newly_authorized(self) -> bool:
        return self.status == "AUTHORIZED" and self.authorization is not None


@dataclass(frozen=True, slots=True)
class NonInvocationProof:
    """Internal proof that a trusted caller established provider non-invocation."""

    attempt_id: ReservationId = field(repr=False)
    operation_id: ReservationId = field(repr=False)

    def __post_init__(self) -> None:
        if (
            type(self.attempt_id) is not ReservationId
            or type(self.operation_id) is not ReservationId
            or self.attempt_id == self.operation_id
        ):
            raise BudgetContractError from None


@runtime_checkable
class ProviderAttemptAccounting(Protocol):
    async def authorize(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
        pricing: PricingSnapshot,
    ) -> AttemptAccountingDecision: ...


class BudgetAttemptAccounting:
    """Standalone provider-attempt accounting without public gateway wiring."""

    def __init__(self, service: BudgetReservationService) -> None:
        if type(service) is not BudgetReservationService:
            raise BudgetContractError from None
        self._service = service

    async def authorize(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
        pricing: PricingSnapshot,
    ) -> AttemptAccountingDecision:
        if (
            type(team) is not AuthenticatedTeam
            or type(request) is not ChatCompletionRequest
            or type(target) is not ResolvedTarget
            or type(pricing) is not PricingSnapshot
            or pricing.target != target
        ):
            return AttemptAccountingDecision("DENIED")
        try:
            estimated = estimate_request_cost(request, pricing)
        except (ValueError, TypeError):
            return AttemptAccountingDecision("DENIED")
        reservation = ReservationRequest.new(
            team.team_id,
            estimated.cost,
            pricing,
        )
        try:
            reserved = await self._service.reserve(reservation)
        except (
            BudgetContractError,
            RedisConnectivityError,
            RedisOperationTimeout,
            RedisInvalidResponse,
        ):
            return AttemptAccountingDecision("UNAVAILABLE")
        if reserved.status == "AMBIGUOUS":
            return AttemptAccountingDecision("AMBIGUOUS")
        if reserved.status != "ADMITTED" or reserved.record is None:
            if reserved.status in {"UNAVAILABLE", "MISSING"}:
                return AttemptAccountingDecision("UNAVAILABLE")
            return AttemptAccountingDecision("DENIED")
        transition_id = ReservationId.new()
        transitioned = await self._service.mark_in_flight(reserved.record, transition_id)
        if transitioned.status == "NEW" and transitioned.record is not None:
            authorization = AttemptAccountingAuthorization(
                transitioned.record,
                transition_id,
            )
            return AttemptAccountingDecision("AUTHORIZED", authorization)
        if transitioned.status == "AMBIGUOUS":
            return AttemptAccountingDecision("AMBIGUOUS")
        if transitioned.status == "UNAVAILABLE":
            return AttemptAccountingDecision("UNAVAILABLE")
        if transitioned.status == "CONTENTION":
            proof = NonInvocationProof(
                reserved.record.request.attempt_id,
                reserved.record.request.operation_id,
            )
            release_id = ReservationId.new()
            released = await self._service.release_uninvoked(
                reserved.record,
                release_id,
                proof=proof,
            )
            if released.status in {"NEW", "EXISTING"}:
                return AttemptAccountingDecision("DENIED")
        return AttemptAccountingDecision("DENIED")


def _reply(raw: object) -> object:
    if type(raw) is not int or raw not in (0, 1, 2):
        raise ValueError("invalid budget script reply")
    return raw


def _read_reply(raw: object) -> object:
    if type(raw) not in (list, tuple) or not raw or type(raw[0]) is not int:
        raise ValueError("invalid budget read reply")
    if raw[0] in (0, 2) and len(raw) == 1:
        return raw
    if raw[0] == 1 and len(raw) == 2 and type(raw[1]) in (list, tuple):
        return raw
    raise ValueError("invalid budget read reply")


def _decode(raw: object) -> str:
    if type(raw) is not bytes or len(raw) > 4096:
        raise BudgetContractError from None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise BudgetContractError from None


def _state(raw: object, team_id: str) -> tuple[TeamBudgetState, dict[str, str]]:
    if type(raw) not in (list, tuple) or len(raw) % 2 or len(raw) > 2 * (7 + 2 * MAX_RESERVATIONS):
        raise BudgetContractError from None
    data: dict[str, str] = {}
    for key, value in zip(raw[::2], raw[1::2], strict=True):
        name = _decode(key)
        if name in data:
            raise BudgetContractError from None
        data[name] = _decode(value)
    if not _BASE.issubset(data):
        raise BudgetContractError from None
    state = TeamBudgetState(
        data["team"],
        data["generation"],
        _parse_number(data["limit"], MAX_CUMULATIVE_UNITS),
        _parse_number(data["settled"], MAX_CUMULATIVE_UNITS),
        _parse_number(data["held"], MAX_CUMULATIVE_UNITS),
        _parse_number(data["version"], MAX_STATE_VERSION),
        _parse_number(data["count"], MAX_RESERVATIONS),
    )
    if state.team_id != team_id or len(data) != 7 + 2 * state.reservation_count:
        raise BudgetContractError from None
    attempts = {name[2:]: value for name, value in data.items() if name.startswith("a:")}
    operations = {name[2:]: value for name, value in data.items() if name.startswith("o:")}
    if len(attempts) != state.reservation_count or len(operations) != state.reservation_count:
        raise BudgetContractError from None
    reserved_total = 0
    record_fields = {
        "team",
        "attempt",
        "operation",
        "amount",
        "provider",
        "model",
        "input_price",
        "output_price",
        "provenance",
        "generation",
        "version",
        "status",
    }
    for attempt, record in attempts.items():
        _identity(attempt)
        try:
            parsed = json.loads(record)
        except (ValueError, TypeError):
            raise BudgetContractError from None
        if (
            type(parsed) is not dict
            or type(parsed.get("status")) is not str
            or parsed["status"] not in {"RESERVED", "IN_FLIGHT", "RELEASED"}
            or set(parsed)
            != (record_fields if parsed["status"] == "RESERVED" else record_fields | {"transition"})
            or parsed["team"] != team_id
            or parsed["generation"] != state.generation
            or parsed["attempt"] != attempt
            or json.dumps(parsed, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
            != record
        ):
            raise BudgetContractError from None
        _identity(parsed["operation"])
        if parsed["status"] != "RESERVED":
            _identity(parsed["transition"])
        if operations.get(parsed["operation"]) != "a:" + attempt:
            raise BudgetContractError from None
        amount = _parse_number(parsed["amount"], MAX_ATTEMPT_COST_UNITS)
        if parsed["status"] != "RELEASED":
            reserved_total += amount
        _parse_number(parsed["input_price"], 10**27)
        _parse_number(parsed["output_price"], 10**27)
        record_version = _parse_number(parsed["version"], MAX_STATE_VERSION)
        if (
            record_version == 0
            or record_version > state.version
            or type(parsed["provider"]) is not str
            or not parsed["provider"].strip()
            or type(parsed["model"]) is not str
            or not parsed["model"].strip()
            or type(parsed["provenance"]) is not str
            or not parsed["provenance"].strip()
            or len(parsed["provenance"]) > 200
        ):
            raise BudgetContractError from None
    if reserved_total != state.held_units:
        raise BudgetContractError from None
    return state, data


class BudgetReservationService:
    """Trusted initialization and bounded CAS against one team hash."""

    def __init__(self, foundation: RedisFoundation) -> None:
        if type(foundation) is not RedisFoundation:
            raise RedisConfigurationError from None
        self._foundation = foundation
        self._keys = RedisKeys(foundation.options.namespace)

    async def _read(self, team_id: str) -> tuple[TeamBudgetState, dict[str, str]] | None:
        key = self._keys.team_accounting(team_id)
        raw = await self._foundation.execute_script(
            TrustedScript("budget_read_v1", _READ, _read_reply), (key,), ()
        )
        if raw[0] == 0:
            return None
        if raw[0] == 2:
            raise BudgetContractError from None
        return _state(raw[1], team_id)

    async def initialize(
        self, team_id: str, limit_units: int, *, provisioning_authorized: bool
    ) -> TeamBudgetState:
        if type(provisioning_authorized) is not bool or not provisioning_authorized:
            raise BudgetContractError from None
        try:
            validate_identifier(team_id)
            _number(limit_units, MAX_CUMULATIVE_UNITS)
        except ValueError:
            raise BudgetContractError from None
        if type(team_id) is not str:
            raise BudgetContractError from None
        generation = ReservationId.new().value
        key = self._keys.team_accounting(team_id)
        result = await self._foundation.execute_script(
            TrustedScript("budget_init_v1", _INIT, _reply),
            (key,),
            (team_id, generation, str(limit_units)),
        )
        if result == 2:
            raise RedisInvalidResponse from None
        found = await self._read(team_id)
        if found is None:
            raise RedisInvalidResponse from None
        state, _ = found
        if state.limit_units != limit_units:
            raise BudgetContractError from None
        return state

    async def reserve(self, request: ReservationRequest) -> ReservationDecision:
        request = _snapshot_request(request)
        key = self._keys.team_accounting(request.team_id)
        pinned_generation: str | None = None
        for _ in range(MAX_CAS_ATTEMPTS):
            try:
                found = await self._read(request.team_id)
            except BudgetContractError:
                return ReservationDecision("CORRUPTED")
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return ReservationDecision("UNAVAILABLE")
            if found is None:
                return ReservationDecision("MISSING")
            state, data = found
            if pinned_generation is None:
                pinned_generation = state.generation
            elif state.generation != pinned_generation:
                return ReservationDecision("CONFLICT", state)
            attempt_field = "a:" + request.attempt_id.value
            operation_field = "o:" + request.operation_id.value
            prior = data.get(attempt_field)
            operation = data.get(operation_field)
            if prior is not None or operation is not None:
                if prior is not None and operation == attempt_field:
                    parsed = json.loads(prior)
                    prior_version = _parse_number(parsed["version"], MAX_STATE_VERSION)
                    if prior == request.payload(state.generation, prior_version):
                        return ReservationDecision(
                            "EXISTING",
                            state,
                            ReservationRecord(request, state.generation, prior_version),
                        )
                return ReservationDecision("CONFLICT", state)
            if state.version == MAX_STATE_VERSION:
                return ReservationDecision("VERSION_EXHAUSTED", state)
            if state.reservation_count == MAX_RESERVATIONS:
                return ReservationDecision("CAPACITY", state)
            if request.amount.units > state.available_units:
                return ReservationDecision("INSUFFICIENT", state)
            next_held = state.held_units + request.amount.units
            if next_held > MAX_CUMULATIVE_UNITS:
                return ReservationDecision("BOUNDS", state)
            record = request.payload(state.generation, state.version + 1)
            if len(record.encode("utf-8")) > 4096:
                raise BudgetContractError from None
            args = (
                request.team_id,
                state.generation,
                str(state.limit_units),
                str(state.settled_units),
                str(state.held_units),
                str(state.version),
                str(state.reservation_count),
                str(state.version + 1),
                str(next_held),
                str(state.reservation_count + 1),
                attempt_field,
                operation_field,
                record,
            )
            try:
                result = await self._foundation.execute_script(
                    TrustedScript("budget_reserve_v1", _RESERVE, _reply), (key,), args
                )
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return ReservationDecision("AMBIGUOUS")
            if result == 2:
                return ReservationDecision("CORRUPTED")
            if result == 0:
                continue
            try:
                confirmed = await self._read(request.team_id)
            except (
                BudgetContractError,
                RedisConnectivityError,
                RedisOperationTimeout,
                RedisInvalidResponse,
            ):
                return ReservationDecision("AMBIGUOUS")
            if (
                confirmed is None
                or confirmed[1].get(attempt_field) != record
                or confirmed[1].get(operation_field) != attempt_field
            ):
                return ReservationDecision("AMBIGUOUS")
            return ReservationDecision(
                "ADMITTED",
                confirmed[0],
                ReservationRecord(request, state.generation, state.version + 1),
            )
        return ReservationDecision("CONTENTION")

    async def mark_in_flight(
        self, record: ReservationRecord, transition_id: ReservationId
    ) -> TransitionDecision:
        return await self._transition(record, transition_id, "IN_FLIGHT")

    async def release_uninvoked(
        self,
        record: ReservationRecord,
        transition_id: ReservationId,
        *,
        proof: NonInvocationProof,
    ) -> TransitionDecision:
        if (
            type(proof) is not NonInvocationProof
            or proof.attempt_id != record.request.attempt_id
            or proof.operation_id != record.request.operation_id
        ):
            raise BudgetContractError from None
        return await self._transition(record, transition_id, "RELEASED")

    async def _transition(
        self,
        record: ReservationRecord,
        transition_id: ReservationId,
        status: Literal["IN_FLIGHT", "RELEASED"],
    ) -> TransitionDecision:
        if (
            type(record) is not ReservationRecord
            or record.status != "RESERVED"
            or type(transition_id) is not ReservationId
        ):
            raise BudgetContractError from None
        source = ReservationRecord(
            _snapshot_request(record.request), record.generation, record.state_version
        )
        transition_id = ReservationId(transition_id.value)
        if transition_id in {source.request.attempt_id, source.request.operation_id}:
            raise BudgetContractError from None
        expected = source.to_storage()
        key = self._keys.team_accounting(source.request.team_id)
        attempt_field = "a:" + source.request.attempt_id.value
        operation_field = "o:" + source.request.operation_id.value
        for _ in range(MAX_CAS_ATTEMPTS):
            try:
                found = await self._read(source.request.team_id)
            except BudgetContractError:
                return TransitionDecision("CORRUPTED")
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return TransitionDecision("UNAVAILABLE")
            if found is None:
                return TransitionDecision("MISSING")
            state, data = found
            if state.generation != source.generation:
                return TransitionDecision("CONFLICT", state)
            current = data.get(attempt_field)
            if current is None or data.get(operation_field) != attempt_field:
                return TransitionDecision("CORRUPTED", state)
            parsed = json.loads(current)
            if parsed["status"] != "RESERVED":
                version = _parse_number(parsed["version"], MAX_STATE_VERSION)
                matching = source.request.payload(
                    state.generation, version, status=status, transition_id=transition_id
                )
                if current == matching:
                    return TransitionDecision(
                        "EXISTING",
                        state,
                        ReservationRecord(
                            source.request, state.generation, version, status, transition_id
                        ),
                    )
                return TransitionDecision("CONFLICT", state)
            if current != expected:
                return TransitionDecision("CONFLICT", state)
            if state.version == MAX_STATE_VERSION:
                return TransitionDecision("VERSION_EXHAUSTED", state)
            held = (
                state.held_units - source.request.amount.units
                if status == "RELEASED"
                else state.held_units
            )
            if held < 0:
                return TransitionDecision("CORRUPTED", state)
            if status == "IN_FLIGHT" and held != state.held_units:
                return TransitionDecision("CORRUPTED", state)
            next_record = ReservationRecord(
                source.request, state.generation, state.version + 1, status, transition_id
            )
            new_payload = next_record.to_storage()
            args = (
                source.request.team_id,
                state.generation,
                str(state.limit_units),
                str(state.settled_units),
                str(state.held_units),
                str(state.version),
                str(state.reservation_count),
                attempt_field,
                operation_field,
                expected,
                new_payload,
                str(state.version + 1),
                str(held),
                status,
                str(source.request.amount.units),
            )
            try:
                result = await self._foundation.execute_script(
                    TrustedScript("budget_transition_v1", _TRANSITION, _reply), (key,), args
                )
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return TransitionDecision("AMBIGUOUS")
            if result == 2:
                return TransitionDecision("CORRUPTED")
            if result == 0:
                continue
            try:
                confirmed = await self._read(source.request.team_id)
            except (
                BudgetContractError,
                RedisConnectivityError,
                RedisOperationTimeout,
                RedisInvalidResponse,
            ):
                return TransitionDecision("AMBIGUOUS")
            if confirmed is None or confirmed[1].get(attempt_field) != new_payload:
                return TransitionDecision("AMBIGUOUS")
            return TransitionDecision("NEW", confirmed[0], next_record)
        return TransitionDecision("CONTENTION")
