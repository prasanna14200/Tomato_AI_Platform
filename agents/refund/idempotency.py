"""Bounded immutable idempotency snapshots for synthetic refund transactions.

Authorized deterministic outcomes, including eligibility denials, are retained
for replay. Invalid and unauthorized requests and infrastructure failures are
not stored. This state is process-local and is not a distributed lock or ledger.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType

from agents.refund.contracts import (
    CustomerId,
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    OrderId,
    RefundDecision,
    RefundId,
    RefundRecord,
    RefundRequest,
    RefundState,
    TenantId,
    TrustedContext,
)
from agents.refund.money import Money, RefundContractError

MAX_IDEMPOTENCY_RECORDS = 1_024


class IdempotencyLookupStatus(StrEnum):
    NEW = "new"
    REPLAY = "replay"
    CONFLICT = "conflict"
    HIDDEN = "hidden"


class IdempotencyCapacityError(ValueError):
    """Raised when a new key cannot be retained without evicting outcomes."""

    def __init__(self) -> None:
        super().__init__("Refund idempotency capacity exceeded.")


@dataclass(frozen=True, slots=True)
class IdempotencyOutcome:
    decision: RefundDecision
    record: RefundRecord | None

    def __post_init__(self) -> None:
        if type(self.decision) is not RefundDecision:
            raise RefundContractError("invalid_decision")
        self.decision.__post_init__()
        if self.decision.outcome is DecisionOutcome.ALLOWED:
            if (
                self.decision.reason is not DecisionReason.APPROVED
                or type(self.record) is not RefundRecord
            ):
                raise RefundContractError("invalid_record")
            self.record.__post_init__()
            if (
                self.record.state is not RefundState.EXECUTED
                or self.record.request != self.decision.request
            ):
                raise RefundContractError("invalid_record")
        elif self.decision.reason is not DecisionReason.DENIED or self.record is not None:
            raise RefundContractError("invalid_decision")


@dataclass(frozen=True, slots=True)
class _IdempotencyEntry:
    customer_id: str
    request: RefundRequest
    outcome: IdempotencyOutcome


def _copy_request(request: RefundRequest) -> RefundRequest:
    request.__post_init__()
    return RefundRequest(
        TenantId(request.tenant_id.value),
        CustomerId(request.customer_id.value),
        OrderId(request.order_id.value),
        Money(request.amount.paise, request.amount.currency),
        IdempotencyKey(request.idempotency_key.value),
    )


def _copy_decision(decision: RefundDecision) -> RefundDecision:
    decision.__post_init__()
    request = _copy_request(decision.request)
    return RefundDecision(
        request,
        decision.outcome,
        decision.reason,
        TenantId(decision.tenant_id.value),
        CustomerId(decision.customer_id.value),
        OrderId(decision.order_id.value),
        Money(decision.amount.paise, decision.amount.currency),
        IdempotencyKey(decision.idempotency_key.value),
    )


def _copy_record(record: RefundRecord) -> RefundRecord:
    record.__post_init__()
    request = _copy_request(record.request)
    return RefundRecord(
        RefundId(record.refund_id.value),
        request,
        record.state,
        TenantId(record.tenant_id.value),
        CustomerId(record.customer_id.value),
        OrderId(record.order_id.value),
        Money(record.amount.paise, record.amount.currency),
        IdempotencyKey(record.idempotency_key.value),
    )


def _copy_outcome(outcome: IdempotencyOutcome) -> IdempotencyOutcome:
    outcome.__post_init__()
    return IdempotencyOutcome(
        _copy_decision(outcome.decision),
        None if outcome.record is None else _copy_record(outcome.record),
    )


def _request_identity(request: RefundRequest) -> tuple[str, str, str]:
    return (
        request.tenant_id.value,
        request.customer_id.value,
        request.idempotency_key.value,
    )


def _request_equivalence(request: RefundRequest) -> tuple[str, str, str, int, str]:
    return (
        request.tenant_id.value,
        request.customer_id.value,
        request.order_id.value,
        request.amount.paise,
        request.amount.currency,
    )


class RefundIdempotencyStore:
    """Immutable copy-on-write key snapshot, scoped by tenant/customer and bounded.

    Customer scoping within each trusted tenant keeps another customer's key
    collisions indistinguishable from a fresh key to unauthorized callers.
    """

    __slots__ = ("_capacity", "_entries")

    def __init__(self, capacity: int = MAX_IDEMPOTENCY_RECORDS) -> None:
        if type(capacity) is not int or not 1 <= capacity <= MAX_IDEMPOTENCY_RECORDS:
            raise ValueError("Invalid refund idempotency capacity.")
        object.__setattr__(self, "_capacity", capacity)
        object.__setattr__(self, "_entries", MappingProxyType({}))

    @classmethod
    def _from_entries(
        cls,
        capacity: int,
        entries: Mapping[tuple[str, str, str], _IdempotencyEntry],
    ) -> RefundIdempotencyStore:
        instance = object.__new__(cls)
        object.__setattr__(instance, "_capacity", capacity)
        object.__setattr__(instance, "_entries", MappingProxyType(dict(entries)))
        return instance

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("RefundIdempotencyStore is immutable.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("RefundIdempotencyStore is immutable.")

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def size(self) -> int:
        return len(self._entries)

    def _lookup(
        self,
        context: TrustedContext,
        request: RefundRequest,
    ) -> tuple[IdempotencyLookupStatus, IdempotencyOutcome | None]:
        if type(context) is not TrustedContext or type(request) is not RefundRequest:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        request.__post_init__()
        if context.tenant_id != request.tenant_id or context.customer_id != request.customer_id:
            raise RefundContractError("identity_mismatch")

        entry = self._entries.get(_request_identity(request))
        if entry is None:
            return IdempotencyLookupStatus.NEW, None
        if entry.customer_id != context.customer_id.value:
            return IdempotencyLookupStatus.HIDDEN, None
        if _request_equivalence(entry.request) != _request_equivalence(request):
            return IdempotencyLookupStatus.CONFLICT, None
        return IdempotencyLookupStatus.REPLAY, _copy_outcome(entry.outcome)

    def _with_outcome(
        self,
        context: TrustedContext,
        request: RefundRequest,
        outcome: IdempotencyOutcome,
    ) -> RefundIdempotencyStore:
        status, _ = self._lookup(context, request)
        if status is not IdempotencyLookupStatus.NEW:
            raise RefundContractError("identity_mismatch")
        if self.size >= self._capacity:
            raise IdempotencyCapacityError()

        saved_request = _copy_request(request)
        saved_outcome = _copy_outcome(outcome)
        entries = dict(self._entries)
        entries[_request_identity(saved_request)] = _IdempotencyEntry(
            context.customer_id.value,
            saved_request,
            saved_outcome,
        )
        return self._from_entries(self._capacity, entries)
