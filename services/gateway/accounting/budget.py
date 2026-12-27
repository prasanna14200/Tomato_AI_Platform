"""Standalone exact team budget reservation; no provider lifecycle integration."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from dataclasses import dataclass, field
from threading import Lock
from typing import Literal, Protocol, runtime_checkable
from weakref import WeakValueDictionary

from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS, AttemptCost
from services.gateway.accounting.pricing import (
    PricingSnapshot,
    _per_token_units,
    actual_cost,
    estimate_request_cost,
)
from services.gateway.api.schemas import ChatCompletionRequest, TokenUsage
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


def _stable_operation_id(namespace: str, *parts: str) -> ReservationId:
    digest = hashlib.sha256("\0".join((namespace, *parts)).encode("utf-8")).hexdigest()
    return ReservationId(digest[:32])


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
if #KEYS ~= 1 or (#ARGV ~= 13 and #ARGV ~= 15) then return 2 end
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
if #ARGV == 15 then
  if (ARGV[14] == '') ~= (ARGV[15] == '') then return 2 end
  if ARGV[14] ~= '' and (not natural(ARGV[14], 60)
     or #ARGV[15] ~= 32 or not string.match(ARGV[15], '^[0-9a-f]+$')) then return 2 end
end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then return 2 end
if #ARGV == 15 and ARGV[14] ~= ''
   and (redis.call('HGET', KEYS[1], 'limit') ~= ARGV[14]
     or redis.call('HGET', KEYS[1], 'generation') ~= ARGV[15]) then return 3 end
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

_RECONCILE = """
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
   or not natural(ARGV[14], 60)
   or (ARGV[15] ~= 'SETTLED' and ARGV[15] ~= 'UNCERTAIN') then return 2 end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then return 2 end
local names = {'team','generation','limit','settled','held','version','count'}
for i = 1, 7 do
  if redis.call('HGET', KEYS[1], names[i]) ~= ARGV[i] then return 0 end
end
if redis.call('HLEN', KEYS[1]) ~= 7 + 2 * tonumber(ARGV[7])
   or redis.call('HGET', KEYS[1], ARGV[8]) ~= ARGV[10]
   or redis.call('HGET', KEYS[1], ARGV[9]) ~= ARGV[8] then return 0 end
redis.call('HSET', KEYS[1], 'version', ARGV[12], 'held', ARGV[13],
  'settled', ARGV[14], ARGV[8], ARGV[11])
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
class ProviderBudgetUsage:
    provider: str
    model: str
    attempt_count: int
    settled_attempts: int
    uncertain_attempts: int
    settled_units: int
    prompt_tokens: int | None
    completion_tokens: int | None
    total_tokens: int | None
    usage_complete: bool


@dataclass(frozen=True, slots=True)
class TeamBudgetUsage:
    state: TeamBudgetState
    reservation_count: int
    status_counts: tuple[tuple[str, int], ...]
    settled_prompt_tokens: int | None
    settled_completion_tokens: int | None
    settled_total_tokens: int | None
    usage_complete: bool
    providers: tuple[ProviderBudgetUsage, ...]


@dataclass(frozen=True, slots=True)
class BudgetLedgerIdentity:
    """Captured immutable identity of one provisioned team ledger."""

    team_id: str
    limit_units: int
    generation: str = field(repr=False)

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except (TypeError, ValueError):
            raise BudgetContractError from None
        if type(self.team_id) is not str:
            raise BudgetContractError from None
        _number(self.limit_units, MAX_CUMULATIVE_UNITS)
        _identity(self.generation)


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
        status: Literal[
            "RESERVED",
            "IN_FLIGHT",
            "RELEASED",
            "SETTLED",
            "UNCERTAIN",
        ] = "RESERVED",
        transition_id: ReservationId | None = None,
        evidence_id: ReservationId | None = None,
        actual_cost_units: int | None = None,
        usage: TokenUsage | None = None,
        reason: str | None = None,
        provenance: str | None = None,
        prior_uncertain_id: ReservationId | None = None,
        prior_uncertain_reason: str | None = None,
        prior_uncertain_provenance: str | None = None,
    ) -> str:
        """Canonical bounded record; numeric price units preserve exact tariff values."""
        _identity(generation)
        _number(version, MAX_STATE_VERSION)
        if version == 0:
            raise BudgetContractError from None
        if type(status) is not str or status not in {
            "RESERVED",
            "IN_FLIGHT",
            "RELEASED",
            "SETTLED",
            "UNCERTAIN",
        }:
            raise BudgetContractError from None
        if status == "RESERVED":
            if transition_id is not None or evidence_id is not None:
                raise BudgetContractError from None
        else:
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
        if status == "SETTLED":
            if (
                type(evidence_id) is not ReservationId
                or type(actual_cost_units) is not int
                or type(usage) is not TokenUsage
                or type(provenance) is not str
                or not provenance.strip()
                or len(provenance) > 200
            ):
                raise BudgetContractError from None
            _number(actual_cost_units, MAX_ATTEMPT_COST_UNITS)
            fields["settlement"] = evidence_id.value
            fields["actual_cost"] = str(actual_cost_units)
            fields["prompt_tokens"] = str(usage.prompt_tokens)
            fields["completion_tokens"] = str(usage.completion_tokens)
            fields["total_tokens"] = str(usage.total_tokens)
            fields["reconciliation_provenance"] = provenance
            if prior_uncertain_id is not None:
                if (
                    type(prior_uncertain_id) is not ReservationId
                    or type(prior_uncertain_reason) is not str
                    or prior_uncertain_reason not in UncertainReason.__args__
                    or type(prior_uncertain_provenance) is not str
                    or not prior_uncertain_provenance.strip()
                    or len(prior_uncertain_provenance) > 200
                ):
                    raise BudgetContractError from None
                fields["prior_uncertain"] = prior_uncertain_id.value
                fields["prior_reason"] = prior_uncertain_reason
                fields["prior_provenance"] = prior_uncertain_provenance
            elif prior_uncertain_reason is not None or prior_uncertain_provenance is not None:
                raise BudgetContractError from None
        elif status == "UNCERTAIN":
            if (
                type(evidence_id) is not ReservationId
                or type(reason) is not str
                or reason
                not in {
                    "provider_timeout",
                    "network_disconnection",
                    "cancellation",
                    "missing_usage",
                    "malformed_usage",
                    "provider_error",
                    "accounting_failure",
                }
                or type(provenance) is not str
                or not provenance.strip()
                or len(provenance) > 200
            ):
                raise BudgetContractError from None
            fields["uncertain"] = evidence_id.value
            fields["reason"] = reason
            fields["reconciliation_provenance"] = provenance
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
    status: Literal["RESERVED", "IN_FLIGHT", "RELEASED", "SETTLED", "UNCERTAIN"] = "RESERVED"
    transition_id: ReservationId | None = field(default=None, repr=False)
    evidence_id: ReservationId | None = field(default=None, repr=False)
    actual_cost_units: int | None = field(default=None, repr=False)
    usage: TokenUsage | None = field(default=None, repr=False)
    reason: str | None = field(default=None, repr=False)
    reconciliation_provenance: str | None = field(default=None, repr=False)
    prior_uncertain_id: ReservationId | None = field(default=None, repr=False)
    prior_uncertain_reason: str | None = field(default=None, repr=False)
    prior_uncertain_provenance: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if (
            type(self.request) is not ReservationRequest
            or type(self.status) is not str
            or self.status not in {"RESERVED", "IN_FLIGHT", "RELEASED", "SETTLED", "UNCERTAIN"}
        ):
            raise BudgetContractError from None
        if self.status == "RESERVED":
            if self.transition_id is not None or self.evidence_id is not None:
                raise BudgetContractError from None
        elif type(self.transition_id) is not ReservationId:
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
            evidence_id=self.evidence_id,
            actual_cost_units=self.actual_cost_units,
            usage=self.usage,
            reason=self.reason,
            provenance=self.reconciliation_provenance,
            prior_uncertain_id=self.prior_uncertain_id,
            prior_uncertain_reason=self.prior_uncertain_reason,
            prior_uncertain_provenance=self.prior_uncertain_provenance,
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
    "LIMIT_MISMATCH",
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
    "INSUFFICIENT",
    "AMBIGUOUS",
    "UNAVAILABLE",
]

_ISSUED_AUTHORIZATIONS: WeakValueDictionary[int, AttemptAccountingAuthorization] = (
    WeakValueDictionary()
)
_ISSUANCE_LOCK = Lock()


@dataclass(frozen=True, slots=True, weakref_slot=True)
class AttemptAccountingAuthorization:
    """An identity-bound one-use receipt issued after a confirmed NEW transition."""

    record: ReservationRecord = field(repr=False)
    transition_id: ReservationId = field(repr=False)
    _used: bool = field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if (
            type(self.record) is not ReservationRecord
            or self.record.status != "IN_FLIGHT"
            or type(self.transition_id) is not ReservationId
            or self.record.transition_id != self.transition_id
        ):
            raise BudgetContractError from None

    @classmethod
    def _issue_from_new_transition(
        cls, decision: TransitionDecision, transition_id: ReservationId
    ) -> AttemptAccountingAuthorization:
        """Only trusted accounting code may issue a receipt from authoritative NEW evidence."""
        if (
            type(decision) is not TransitionDecision
            or not decision.newly_authorized
            or decision.record is None
            or decision.record.transition_id != transition_id
        ):
            raise BudgetContractError from None
        issued = cls(decision.record, transition_id)
        with _ISSUANCE_LOCK:
            _ISSUED_AUTHORIZATIONS[id(issued)] = issued
        return issued

    def is_owned_by(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        target: ResolvedTarget,
        pricing: PricingSnapshot,
    ) -> bool:
        with _ISSUANCE_LOCK:
            if self._used or _ISSUED_AUTHORIZATIONS.get(id(self)) is not self:
                return False
            _ISSUED_AUTHORIZATIONS.pop(id(self), None)
            object.__setattr__(self, "_used", True)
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


@dataclass(frozen=True, slots=True)
class SettlementEvidence:
    team_id: str
    generation: str = field(repr=False)
    attempt_id: ReservationId
    operation_id: ReservationId
    provider: str
    model: str
    pricing: PricingSnapshot = field(repr=False)
    usage: TokenUsage
    settlement_id: ReservationId
    provenance: str = field(repr=False)
    _usage_values: tuple[int, int, int] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise BudgetContractError from None
        _identity(self.generation)
        if (
            type(self.attempt_id) is not ReservationId
            or type(self.operation_id) is not ReservationId
            or type(self.provider) is not str
            or type(self.model) is not str
            or type(self.pricing) is not PricingSnapshot
            or type(self.usage) is not TokenUsage
            or type(self.settlement_id) is not ReservationId
            or type(self.provenance) is not str
            or not self.provenance.strip()
            or len(self.provenance) > 200
            or self.attempt_id == self.operation_id
            or self.settlement_id in {self.attempt_id, self.operation_id}
            or self.pricing.target.provider != self.provider
            or self.pricing.target.model != self.model
        ):
            raise BudgetContractError from None
        try:
            actual_cost(self.usage, self.pricing)
        except (ValueError, TypeError):
            raise BudgetContractError from None
        object.__setattr__(
            self,
            "_usage_values",
            (self.usage.prompt_tokens, self.usage.completion_tokens, self.usage.total_tokens),
        )

    def validated_usage(self) -> TokenUsage:
        prompt, completion, total = self._usage_values
        return TokenUsage(prompt_tokens=prompt, completion_tokens=completion, total_tokens=total)

    def actual_cost(self) -> AttemptCost:
        try:
            return actual_cost(self.validated_usage(), self.pricing)
        except (ValueError, TypeError):
            raise BudgetContractError from None


UncertainReason = Literal[
    "provider_timeout",
    "network_disconnection",
    "cancellation",
    "missing_usage",
    "malformed_usage",
    "provider_error",
    "accounting_failure",
]


@dataclass(frozen=True, slots=True)
class UncertainEvidence:
    team_id: str
    generation: str = field(repr=False)
    attempt_id: ReservationId
    operation_id: ReservationId
    uncertain_id: ReservationId
    reason: UncertainReason
    provenance: str = field(repr=False)

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise BudgetContractError from None
        _identity(self.generation)
        if (
            type(self.attempt_id) is not ReservationId
            or type(self.operation_id) is not ReservationId
            or type(self.uncertain_id) is not ReservationId
            or type(self.reason) is not str
            or self.reason
            not in {
                "provider_timeout",
                "network_disconnection",
                "cancellation",
                "missing_usage",
                "malformed_usage",
                "provider_error",
                "accounting_failure",
            }
            or type(self.provenance) is not str
            or not self.provenance.strip()
            or len(self.provenance) > 200
            or self.attempt_id == self.operation_id
            or self.uncertain_id in {self.attempt_id, self.operation_id}
        ):
            raise BudgetContractError from None


SettlementStatus = Literal[
    "SETTLED",
    "UNCERTAIN",
    "EXISTING",
    "CONFLICT",
    "MISSING",
    "CORRUPTED",
    "CONTENTION",
    "VERSION_EXHAUSTED",
    "BOUNDS",
    "UNAVAILABLE",
    "AMBIGUOUS",
]


@dataclass(frozen=True, slots=True)
class SettlementDecision:
    status: SettlementStatus
    state: TeamBudgetState | None = None
    record: ReservationRecord | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in SettlementStatus.__args__:
            raise BudgetContractError from None
        if (self.status in {"SETTLED", "EXISTING"}) != (type(self.record) is ReservationRecord):
            raise BudgetContractError from None
        if self.status == "SETTLED" and (self.record is None or self.record.status != "SETTLED"):
            raise BudgetContractError from None


@dataclass(frozen=True, slots=True)
class UncertainDecision:
    status: SettlementStatus
    state: TeamBudgetState | None = None
    record: ReservationRecord | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in SettlementStatus.__args__:
            raise BudgetContractError from None
        if (self.status in {"UNCERTAIN", "EXISTING"}) != (type(self.record) is ReservationRecord):
            raise BudgetContractError from None
        if self.status == "UNCERTAIN" and (
            self.record is None or self.record.status != "UNCERTAIN"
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
        *,
        expected_limit_units: int | None = None,
        expected_generation: str | None = None,
    ) -> AttemptAccountingDecision: ...

    async def settle(
        self,
        authorization: AttemptAccountingAuthorization,
        usage: TokenUsage | None,
    ) -> SettlementDecision: ...

    async def uncertain(
        self,
        authorization: AttemptAccountingAuthorization,
        reason: UncertainReason,
    ) -> UncertainDecision: ...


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
        *,
        expected_limit_units: int | None = None,
        expected_generation: str | None = None,
    ) -> AttemptAccountingDecision:
        if (expected_limit_units is None) != (expected_generation is None):
            return AttemptAccountingDecision("DENIED")
        if expected_limit_units is not None:
            try:
                _number(expected_limit_units, MAX_CUMULATIVE_UNITS)
                _identity(expected_generation)
            except (BudgetContractError, TypeError, ValueError):
                return AttemptAccountingDecision("DENIED")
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
            if expected_limit_units is None:
                reserved = await self._service.reserve(reservation)
            else:
                reserved = await self._service.reserve(
                    reservation,
                    expected_limit_units=expected_limit_units,
                    expected_generation=expected_generation,
                )
        except (
            BudgetContractError,
            RedisConnectivityError,
            RedisOperationTimeout,
            RedisInvalidResponse,
        ):
            return AttemptAccountingDecision("UNAVAILABLE")
        if reserved.status == "AMBIGUOUS":
            return AttemptAccountingDecision("AMBIGUOUS")
        if reserved.status == "LIMIT_MISMATCH":
            return AttemptAccountingDecision("DENIED")
        if reserved.status != "ADMITTED" or reserved.record is None:
            if reserved.status in {"UNAVAILABLE", "MISSING"}:
                return AttemptAccountingDecision("UNAVAILABLE")
            if reserved.status == "INSUFFICIENT":
                return AttemptAccountingDecision("INSUFFICIENT")
            return AttemptAccountingDecision("DENIED")
        transition_id = ReservationId.new()
        transitioned = await self._service.mark_in_flight(reserved.record, transition_id)
        if transitioned.status == "NEW" and transitioned.record is not None:
            authorization = AttemptAccountingAuthorization._issue_from_new_transition(
                transitioned, transition_id
            )
            return AttemptAccountingDecision("AUTHORIZED", authorization)
        if transitioned.status == "AMBIGUOUS":
            return AttemptAccountingDecision("AMBIGUOUS")
        if transitioned.status == "UNAVAILABLE":
            return AttemptAccountingDecision("UNAVAILABLE")
        if transitioned.status in {
            "CONFLICT",
            "CORRUPTED",
            "CONTENTION",
            "VERSION_EXHAUSTED",
        }:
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

    async def settle(
        self,
        authorization: AttemptAccountingAuthorization,
        usage: TokenUsage | None,
    ) -> SettlementDecision:
        if type(authorization) is not AttemptAccountingAuthorization:
            raise BudgetContractError from None
        if not authorization._used:
            return SettlementDecision("CORRUPTED")
        if type(usage) is not TokenUsage:
            return SettlementDecision("CORRUPTED")
        record = authorization.record
        evidence = SettlementEvidence(
            record.request.team_id,
            record.generation,
            record.request.attempt_id,
            record.request.operation_id,
            record.request.pricing.target.provider,
            record.request.pricing.target.model,
            record.request.pricing,
            usage,
            _stable_operation_id(
                "settlement",
                record.request.team_id,
                record.generation,
                record.request.attempt_id.value,
                record.request.operation_id.value,
                record.request.pricing.target.provider,
                record.request.pricing.target.model,
            ),
            "provider_adapter",
        )
        return await self._service.settle(record, evidence)

    async def uncertain(
        self,
        authorization: AttemptAccountingAuthorization,
        reason: UncertainReason,
    ) -> UncertainDecision:
        if type(authorization) is not AttemptAccountingAuthorization:
            raise BudgetContractError from None
        if not authorization._used:
            return UncertainDecision("CORRUPTED")
        record = authorization.record
        evidence = UncertainEvidence(
            record.request.team_id,
            record.generation,
            record.request.attempt_id,
            record.request.operation_id,
            _stable_operation_id(
                "uncertain",
                record.request.team_id,
                record.generation,
                record.request.attempt_id.value,
                record.request.operation_id.value,
                reason,
                "provider_adapter",
            ),
            reason,
            "provider_adapter",
        )
        return await self._service.uncertain(record, evidence)


def _reply(raw: object) -> object:
    if type(raw) is not int or raw not in (0, 1, 2):
        raise ValueError("invalid budget script reply")
    return raw


def _reserve_reply(raw: object) -> object:
    if type(raw) is not int or raw not in (0, 1, 2, 3):
        raise ValueError("invalid budget reservation script reply")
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
    settled_total = 0
    reserved_fields = {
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
            or parsed["status"] not in {"RESERVED", "IN_FLIGHT", "RELEASED", "SETTLED", "UNCERTAIN"}
            or parsed["team"] != team_id
            or parsed["generation"] != state.generation
            or parsed["attempt"] != attempt
            or json.dumps(parsed, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
            != record
        ):
            raise BudgetContractError from None
        _identity(parsed["operation"])
        status = parsed["status"]
        if status in {"IN_FLIGHT", "RELEASED"}:
            _identity(parsed["transition"])
            if parsed["transition"] in {attempt, parsed["operation"]}:
                raise BudgetContractError from None
            if set(parsed) != reserved_fields | {"transition"}:
                raise BudgetContractError from None
        elif status == "SETTLED":
            expected_fields = reserved_fields | {
                "transition",
                "settlement",
                "actual_cost",
                "prompt_tokens",
                "completion_tokens",
                "total_tokens",
                "reconciliation_provenance",
            }
            if "prior_uncertain" in parsed:
                expected_fields |= {"prior_uncertain", "prior_reason", "prior_provenance"}
            if set(parsed) != expected_fields:
                raise BudgetContractError from None
            _identity(parsed["transition"])
            _identity(parsed["settlement"])
            if parsed["transition"] in {attempt, parsed["operation"]} or parsed["settlement"] in {
                attempt,
                parsed["operation"],
            }:
                raise BudgetContractError from None
            if "prior_uncertain" in parsed:
                _identity(parsed["prior_uncertain"])
                if parsed["prior_uncertain"] in {
                    attempt,
                    parsed["operation"],
                    parsed["settlement"],
                }:
                    raise BudgetContractError from None
                if parsed["prior_reason"] not in UncertainReason.__args__:
                    raise BudgetContractError from None
                if (
                    type(parsed["prior_provenance"]) is not str
                    or not parsed["prior_provenance"].strip()
                    or len(parsed["prior_provenance"]) > 200
                ):
                    raise BudgetContractError from None
            actual_cost_units = _parse_number(parsed["actual_cost"], MAX_ATTEMPT_COST_UNITS)
            settled_total += actual_cost_units
            for token_field in ("prompt_tokens", "completion_tokens", "total_tokens"):
                maximum = 2 * 10**10 if token_field == "total_tokens" else 10**10
                _parse_number(parsed[token_field], maximum)
            if int(parsed["total_tokens"]) != (
                int(parsed["prompt_tokens"]) + int(parsed["completion_tokens"])
            ):
                raise BudgetContractError from None
            if (
                type(parsed["reconciliation_provenance"]) is not str
                or not parsed["reconciliation_provenance"].strip()
                or len(parsed["reconciliation_provenance"]) > 200
            ):
                raise BudgetContractError from None
            input_units = _parse_number(parsed["input_price"], 10**27)
            output_units = _parse_number(parsed["output_price"], 10**27)
            try:
                recalculated_units = (
                    int(parsed["prompt_tokens"]) * input_units
                    + int(parsed["completion_tokens"]) * output_units
                )
            except (ValueError, TypeError):
                raise BudgetContractError from None
            if recalculated_units != actual_cost_units:
                raise BudgetContractError from None
        elif status == "UNCERTAIN":
            expected_fields = reserved_fields | {
                "transition",
                "uncertain",
                "reason",
                "reconciliation_provenance",
            }
            if set(parsed) != expected_fields:
                raise BudgetContractError from None
            _identity(parsed["transition"])
            _identity(parsed["uncertain"])
            if parsed["transition"] in {attempt, parsed["operation"]} or parsed["uncertain"] in {
                attempt,
                parsed["operation"],
            }:
                raise BudgetContractError from None
            if parsed["reason"] not in UncertainReason.__args__:
                raise BudgetContractError from None
            if (
                type(parsed["reconciliation_provenance"]) is not str
                or not parsed["reconciliation_provenance"].strip()
                or len(parsed["reconciliation_provenance"]) > 200
            ):
                raise BudgetContractError from None
        else:
            if set(parsed) != reserved_fields:
                raise BudgetContractError from None
        if operations.get(parsed["operation"]) != "a:" + attempt:
            raise BudgetContractError from None
        amount = _parse_number(parsed["amount"], MAX_ATTEMPT_COST_UNITS)
        if parsed["status"] in {"RESERVED", "IN_FLIGHT", "UNCERTAIN"}:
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
    if settled_total != state.settled_units:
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

    async def usage_summary(self, team_id: str) -> TeamBudgetUsage | None:
        """Return sanitized exact aggregates for one authenticated team's ledger."""
        found = await self._read(team_id)
        if found is None:
            return None
        state, data = found
        records = [json.loads(value) for name, value in data.items() if name.startswith("a:")]
        statuses = {
            name: 0 for name in ("RESERVED", "IN_FLIGHT", "RELEASED", "SETTLED", "UNCERTAIN")
        }
        prompt_tokens = 0
        completion_tokens = 0
        total_tokens = 0
        usage_complete = True
        providers: dict[str, dict[str, object]] = {}
        for record in records:
            status = record["status"]
            statuses[status] += 1
            if status not in {"SETTLED", "RELEASED"}:
                usage_complete = False
            provider_key = json.dumps(
                [record["provider"], record["model"]],
                ensure_ascii=True,
                separators=(",", ":"),
            )
            provider = providers.setdefault(
                provider_key,
                {
                    "provider": record["provider"],
                    "model": record["model"],
                    "attempt_count": 0,
                    "settled_attempts": 0,
                    "uncertain_attempts": 0,
                    "settled_units": 0,
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "total_tokens": 0,
                    "usage_complete": True,
                },
            )
            if status in {"IN_FLIGHT", "SETTLED", "UNCERTAIN"}:
                provider["attempt_count"] += 1
            if status == "SETTLED":
                provider["settled_attempts"] += 1
                provider["settled_units"] += int(record["actual_cost"])
                record_prompt = int(record["prompt_tokens"])
                record_completion = int(record["completion_tokens"])
                record_total = int(record["total_tokens"])
                prompt_tokens += record_prompt
                completion_tokens += record_completion
                total_tokens += record_total
                provider["prompt_tokens"] += record_prompt
                provider["completion_tokens"] += record_completion
                provider["total_tokens"] += record_total
            elif status == "UNCERTAIN":
                provider["uncertain_attempts"] += 1
            if status not in {"SETTLED", "RELEASED"}:
                provider["usage_complete"] = False
        provider_rows = tuple(
            ProviderBudgetUsage(
                provider=item["provider"],
                model=item["model"],
                attempt_count=item["attempt_count"],
                settled_attempts=item["settled_attempts"],
                uncertain_attempts=item["uncertain_attempts"],
                settled_units=item["settled_units"],
                prompt_tokens=item["prompt_tokens"] if item["usage_complete"] else None,
                completion_tokens=(item["completion_tokens"] if item["usage_complete"] else None),
                total_tokens=item["total_tokens"] if item["usage_complete"] else None,
                usage_complete=item["usage_complete"],
            )
            for _, item in sorted(providers.items())
        )
        return TeamBudgetUsage(
            state=state,
            reservation_count=state.reservation_count,
            status_counts=tuple(sorted(statuses.items())),
            settled_prompt_tokens=prompt_tokens if usage_complete else None,
            settled_completion_tokens=completion_tokens if usage_complete else None,
            settled_total_tokens=total_tokens if usage_complete else None,
            usage_complete=usage_complete,
            providers=provider_rows,
        )

    async def reconcile_limit(
        self, team_id: str, expected_limit_units: int
    ) -> BudgetLedgerIdentity:
        """Read and pin the provisioned ledger limit and generation without mutation."""
        try:
            validate_identifier(team_id)
            if type(team_id) is not str:
                raise BudgetContractError
            _number(expected_limit_units, MAX_CUMULATIVE_UNITS)
        except (BudgetContractError, TypeError, ValueError):
            raise BudgetContractError from None
        found = await self._read(team_id)
        if found is None:
            raise BudgetContractError from None
        state, _ = found
        if state.team_id != team_id or state.limit_units != expected_limit_units:
            raise BudgetContractError from None
        return BudgetLedgerIdentity(state.team_id, state.limit_units, state.generation)

    async def initialize(
        self, team_id: str, limit_units: int, *, provisioning_authorized: bool
    ) -> TeamBudgetState:
        return await self._initialize(
            team_id,
            limit_units,
            provisioning_authorized=provisioning_authorized,
            allow_existing=True,
        )

    async def initialize_new(
        self, team_id: str, limit_units: int, *, provisioning_authorized: bool
    ) -> TeamBudgetState:
        """Create state only when absent; do not adopt an orphaned team's ledger."""
        return await self._initialize(
            team_id,
            limit_units,
            provisioning_authorized=provisioning_authorized,
            allow_existing=False,
        )

    async def _initialize(
        self,
        team_id: str,
        limit_units: int,
        *,
        provisioning_authorized: bool,
        allow_existing: bool,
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
        if result == 2 or result not in (0, 1):
            raise RedisInvalidResponse from None
        if result == 0 and not allow_existing:
            raise BudgetContractError from None
        found = await self._read(team_id)
        if found is None:
            raise RedisInvalidResponse from None
        state, _ = found
        if state.limit_units != limit_units:
            raise BudgetContractError from None
        return state

    async def reserve(
        self,
        request: ReservationRequest,
        *,
        expected_limit_units: int | None = None,
        expected_generation: str | None = None,
    ) -> ReservationDecision:
        request = _snapshot_request(request)
        if (expected_limit_units is None) != (expected_generation is None):
            raise BudgetContractError from None
        if expected_limit_units is not None:
            try:
                _number(expected_limit_units, MAX_CUMULATIVE_UNITS)
                _identity(expected_generation)
            except (BudgetContractError, TypeError, ValueError):
                raise BudgetContractError from None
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
            if expected_limit_units is not None and (
                state.limit_units != expected_limit_units or state.generation != expected_generation
            ):
                return ReservationDecision("LIMIT_MISMATCH", state)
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
            if expected_limit_units is not None:
                args += (str(expected_limit_units), expected_generation)
            try:
                result = await self._foundation.execute_script(
                    TrustedScript("budget_reserve_v1", _RESERVE, _reserve_reply), (key,), args
                )
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return ReservationDecision("AMBIGUOUS")
            if result == 2:
                return ReservationDecision("CORRUPTED")
            if result == 3:
                return ReservationDecision("LIMIT_MISMATCH")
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

    async def settle(
        self,
        record: ReservationRecord,
        evidence: SettlementEvidence,
    ) -> SettlementDecision:
        if (
            type(record) is not ReservationRecord
            or record.status not in {"IN_FLIGHT", "UNCERTAIN"}
            or type(evidence) is not SettlementEvidence
        ):
            raise BudgetContractError from None
        source = ReservationRecord(
            _snapshot_request(record.request),
            record.generation,
            record.state_version,
            record.status,
            record.transition_id,
            record.evidence_id,
            reason=record.reason,
            reconciliation_provenance=record.reconciliation_provenance,
        )
        if (
            evidence.team_id != source.request.team_id
            or evidence.generation != source.generation
            or evidence.attempt_id != source.request.attempt_id
            or evidence.operation_id != source.request.operation_id
            or evidence.provider != source.request.pricing.target.provider
            or evidence.model != source.request.pricing.target.model
            or evidence.pricing != source.request.pricing
        ):
            raise BudgetContractError from None
        try:
            actual = evidence.actual_cost()
        except BudgetContractError:
            return SettlementDecision("CORRUPTED")
        usage = evidence.validated_usage()
        key = self._keys.team_accounting(source.request.team_id)
        attempt_field = "a:" + source.request.attempt_id.value
        operation_field = "o:" + source.request.operation_id.value
        for _ in range(MAX_CAS_ATTEMPTS):
            try:
                found = await self._read(source.request.team_id)
            except BudgetContractError:
                return SettlementDecision("CORRUPTED")
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return SettlementDecision("UNAVAILABLE")
            if found is None:
                return SettlementDecision("MISSING")
            state, data = found
            if state.generation != source.generation:
                return SettlementDecision("CONFLICT", state)
            current = data.get(attempt_field)
            if current is None or data.get(operation_field) != attempt_field:
                return SettlementDecision("CORRUPTED", state)
            parsed = json.loads(current)
            if parsed.get("status") != source.status:
                if parsed.get("status") == "SETTLED":
                    version = _parse_number(parsed["version"], MAX_STATE_VERSION)
                    matching = source.request.payload(
                        state.generation,
                        version,
                        status="SETTLED",
                        transition_id=source.transition_id,
                        evidence_id=evidence.settlement_id,
                        actual_cost_units=actual.units,
                        usage=usage,
                        provenance=evidence.provenance,
                        prior_uncertain_id=source.evidence_id
                        if source.status == "UNCERTAIN"
                        else None,
                        prior_uncertain_reason=source.reason
                        if source.status == "UNCERTAIN"
                        else None,
                        prior_uncertain_provenance=(
                            source.reconciliation_provenance
                            if source.status == "UNCERTAIN"
                            else None
                        ),
                    )
                    if current == matching:
                        return SettlementDecision(
                            "EXISTING",
                            state,
                            ReservationRecord(
                                source.request,
                                state.generation,
                                version,
                                "SETTLED",
                                source.transition_id,
                                evidence_id=evidence.settlement_id,
                                actual_cost_units=actual.units,
                                usage=usage,
                                reconciliation_provenance=evidence.provenance,
                                prior_uncertain_id=source.evidence_id
                                if source.status == "UNCERTAIN"
                                else None,
                                prior_uncertain_reason=source.reason
                                if source.status == "UNCERTAIN"
                                else None,
                                prior_uncertain_provenance=(
                                    source.reconciliation_provenance
                                    if source.status == "UNCERTAIN"
                                    else None
                                ),
                            ),
                        )
                return SettlementDecision("CONFLICT", state)
            if current != source.to_storage():
                return SettlementDecision("CONFLICT", state)
            if state.version == MAX_STATE_VERSION:
                return SettlementDecision("VERSION_EXHAUSTED", state)
            held = state.held_units - source.request.amount.units
            if held < 0:
                return SettlementDecision("CORRUPTED", state)
            settled = state.settled_units + actual.units
            if settled > MAX_CUMULATIVE_UNITS:
                return SettlementDecision("BOUNDS", state)
            next_record = ReservationRecord(
                source.request,
                state.generation,
                state.version + 1,
                "SETTLED",
                source.transition_id,
                evidence_id=evidence.settlement_id,
                actual_cost_units=actual.units,
                usage=usage,
                reconciliation_provenance=evidence.provenance,
                prior_uncertain_id=source.evidence_id if source.status == "UNCERTAIN" else None,
                prior_uncertain_reason=source.reason if source.status == "UNCERTAIN" else None,
                prior_uncertain_provenance=(
                    source.reconciliation_provenance if source.status == "UNCERTAIN" else None
                ),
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
                current,
                new_payload,
                str(state.version + 1),
                str(held),
                str(settled),
                "SETTLED",
            )
            try:
                result = await self._foundation.execute_script(
                    TrustedScript("budget_reconcile_v1", _RECONCILE, _reply),
                    (key,),
                    args,
                )
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return SettlementDecision("AMBIGUOUS")
            if result == 2:
                return SettlementDecision("CORRUPTED")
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
                return SettlementDecision("AMBIGUOUS")
            if confirmed is None or confirmed[1].get(attempt_field) != new_payload:
                return SettlementDecision("AMBIGUOUS")
            return SettlementDecision("SETTLED", confirmed[0], next_record)
        return SettlementDecision("CONTENTION")

    async def uncertain(
        self,
        record: ReservationRecord,
        evidence: UncertainEvidence,
    ) -> UncertainDecision:
        if (
            type(record) is not ReservationRecord
            or record.status != "IN_FLIGHT"
            or type(evidence) is not UncertainEvidence
        ):
            raise BudgetContractError from None
        source = ReservationRecord(
            _snapshot_request(record.request),
            record.generation,
            record.state_version,
            "IN_FLIGHT",
            record.transition_id,
        )
        if (
            evidence.team_id != source.request.team_id
            or evidence.generation != source.generation
            or evidence.attempt_id != source.request.attempt_id
            or evidence.operation_id != source.request.operation_id
        ):
            raise BudgetContractError from None
        key = self._keys.team_accounting(source.request.team_id)
        attempt_field = "a:" + source.request.attempt_id.value
        operation_field = "o:" + source.request.operation_id.value
        for _ in range(MAX_CAS_ATTEMPTS):
            try:
                found = await self._read(source.request.team_id)
            except BudgetContractError:
                return UncertainDecision("CORRUPTED")
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return UncertainDecision("UNAVAILABLE")
            if found is None:
                return UncertainDecision("MISSING")
            state, data = found
            if state.generation != source.generation:
                return UncertainDecision("CONFLICT", state)
            current = data.get(attempt_field)
            if current is None or data.get(operation_field) != attempt_field:
                return UncertainDecision("CORRUPTED", state)
            parsed = json.loads(current)
            if parsed.get("status") != "IN_FLIGHT":
                if parsed.get("status") == "UNCERTAIN":
                    version = _parse_number(parsed["version"], MAX_STATE_VERSION)
                    matching = source.request.payload(
                        state.generation,
                        version,
                        status="UNCERTAIN",
                        transition_id=source.transition_id,
                        evidence_id=evidence.uncertain_id,
                        reason=evidence.reason,
                        provenance=evidence.provenance,
                    )
                    if current == matching:
                        return UncertainDecision(
                            "EXISTING",
                            state,
                            ReservationRecord(
                                source.request,
                                state.generation,
                                version,
                                "UNCERTAIN",
                                source.transition_id,
                                evidence_id=evidence.uncertain_id,
                                reason=evidence.reason,
                                reconciliation_provenance=evidence.provenance,
                            ),
                        )
                return UncertainDecision("CONFLICT", state)
            if current != source.to_storage():
                return UncertainDecision("CONFLICT", state)
            if state.version == MAX_STATE_VERSION:
                return UncertainDecision("VERSION_EXHAUSTED", state)
            next_record = ReservationRecord(
                source.request,
                state.generation,
                state.version + 1,
                "UNCERTAIN",
                source.transition_id,
                evidence_id=evidence.uncertain_id,
                reason=evidence.reason,
                reconciliation_provenance=evidence.provenance,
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
                current,
                new_payload,
                str(state.version + 1),
                str(state.held_units),
                str(state.settled_units),
                "UNCERTAIN",
            )
            try:
                result = await self._foundation.execute_script(
                    TrustedScript("budget_reconcile_v1", _RECONCILE, _reply),
                    (key,),
                    args,
                )
            except (RedisConnectivityError, RedisOperationTimeout, RedisInvalidResponse):
                return UncertainDecision("AMBIGUOUS")
            if result == 2:
                return UncertainDecision("CORRUPTED")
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
                return UncertainDecision("AMBIGUOUS")
            if confirmed is None or confirmed[1].get(attempt_field) != new_payload:
                return UncertainDecision("AMBIGUOUS")
            return UncertainDecision("UNCERTAIN", confirmed[0], next_record)
        return UncertainDecision("CONTENTION")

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
