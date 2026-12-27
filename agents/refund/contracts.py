"""Immutable synthetic refund contracts.

A validated identity is a structural label. Constructing ``TenantId`` or
``CustomerId`` does not authenticate a caller, and model output is not an
identity authority. Ownership checks in this module compare values already
present on contracts. They do not query a repository or authorize a refund.

Order and refund states are closed labels. This module does not execute a
transition, apply an eligibility rule, or treat an allowed decision as proof
that a simulated refund was executed.
"""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from enum import StrEnum

from agents.refund.money import Money, RefundContractError, _RedactedRepr

PARTY_IDENTITY_MAX_LENGTH = 64
IDEMPOTENCY_KEY_MAX_LENGTH = 128
PARTY_IDENTITY_MAX_UTF8_BYTES = 256
IDEMPOTENCY_KEY_MAX_UTF8_BYTES = 512

_REJECTED_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Co", "Cn"})


def _require_identity(value: object, *, max_length: int, max_bytes: int) -> str:
    if type(value) is not str or not value or len(value) > max_length:
        raise RefundContractError("invalid_identity")
    for character in value:
        if (
            character.isspace()
            or ord(character) == 127
            or unicodedata.category(character) in _REJECTED_CATEGORIES
        ):
            raise RefundContractError("invalid_identity")
    try:
        encoded = value.encode("utf-8")
    except UnicodeError:
        raise RefundContractError("invalid_identity") from None
    if len(encoded) > max_bytes:
        raise RefundContractError("invalid_identity")
    return value


def _party(value: object) -> str:
    return _require_identity(
        value,
        max_length=PARTY_IDENTITY_MAX_LENGTH,
        max_bytes=PARTY_IDENTITY_MAX_UTF8_BYTES,
    )


def _idempotency(value: object) -> str:
    return _require_identity(
        value,
        max_length=IDEMPOTENCY_KEY_MAX_LENGTH,
        max_bytes=IDEMPOTENCY_KEY_MAX_UTF8_BYTES,
    )


@dataclass(frozen=True, slots=True, repr=False)
class TenantId(_RedactedRepr):
    """Tenant label supplied by application code. Not an authentication result."""

    value: str

    def __post_init__(self) -> None:
        _party(self.value)


@dataclass(frozen=True, slots=True, repr=False)
class CustomerId(_RedactedRepr):
    """Customer label supplied by application code. Not an authentication result."""

    value: str

    def __post_init__(self) -> None:
        _party(self.value)


@dataclass(frozen=True, slots=True, repr=False)
class OrderId(_RedactedRepr):
    """Synthetic order label. Equality is exact and does not imply ownership."""

    value: str

    def __post_init__(self) -> None:
        _party(self.value)


@dataclass(frozen=True, slots=True, repr=False)
class RefundId(_RedactedRepr):
    """Synthetic refund-record label. Distinct from an order or idempotency key."""

    value: str

    def __post_init__(self) -> None:
        _party(self.value)


@dataclass(frozen=True, slots=True, repr=False)
class IdempotencyKey(_RedactedRepr):
    """Caller-supplied idempotency label. This type does not store or reserve a key."""

    value: str

    def __post_init__(self) -> None:
        _idempotency(self.value)


class OrderState(StrEnum):
    """Closed order labels. None of these values authorizes a refund."""

    PLACED = "placed"
    FULFILLED = "fulfilled"
    CANCELLED = "cancelled"


class RefundState(StrEnum):
    """Recorded simulated-refund facts. These are not eligibility decisions."""

    RECORDED = "recorded"
    EXECUTED = "executed"
    REJECTED = "rejected"
    CONFLICT = "conflict"


class DecisionOutcome(StrEnum):
    ALLOWED = "allowed"
    DENIED = "denied"


class DecisionReason(StrEnum):
    """Structural reason codes. Business denial causes belong to a later stage."""

    APPROVED = "approved"
    DENIED = "denied"


_REASONS_FOR_OUTCOME = {
    DecisionOutcome.ALLOWED: frozenset({DecisionReason.APPROVED}),
    DecisionOutcome.DENIED: frozenset({DecisionReason.DENIED}),
}


@dataclass(frozen=True, slots=True, repr=False)
class TrustedContext(_RedactedRepr):
    """Identity pair bound by the application before any model call.

    The pair is trusted only because the application constructed it from its own
    authenticated session. The constructor itself performs no authentication.
    """

    tenant_id: TenantId
    customer_id: CustomerId

    def __post_init__(self) -> None:
        if type(self.tenant_id) is not TenantId or type(self.customer_id) is not CustomerId:
            raise RefundContractError("invalid_identity")
        self.tenant_id.__post_init__()
        self.customer_id.__post_init__()


@dataclass(frozen=True, slots=True, repr=False)
class OrderSnapshot(_RedactedRepr):
    """Immutable synthetic order view. Refunded amount is a recorded total."""

    tenant_id: TenantId
    customer_id: CustomerId
    order_id: OrderId
    state: OrderState
    original_amount: Money
    refunded_amount: Money

    def __post_init__(self) -> None:
        if (
            type(self.tenant_id) is not TenantId
            or type(self.customer_id) is not CustomerId
            or type(self.order_id) is not OrderId
        ):
            raise RefundContractError("invalid_order")
        if type(self.state) is not OrderState:
            raise RefundContractError("invalid_state")
        if type(self.original_amount) is not Money or type(self.refunded_amount) is not Money:
            raise RefundContractError("invalid_order")
        self.tenant_id.__post_init__()
        self.customer_id.__post_init__()
        self.order_id.__post_init__()
        self.original_amount.__post_init__()
        self.refunded_amount.__post_init__()
        if self.refunded_amount.paise > self.original_amount.paise:
            raise RefundContractError("amount_exceeds_original")


@dataclass(frozen=True, slots=True, repr=False)
class RefundRequest(_RedactedRepr):
    """Requested simulated refund. A positive amount is not an authorization."""

    tenant_id: TenantId
    customer_id: CustomerId
    order_id: OrderId
    amount: Money
    idempotency_key: IdempotencyKey

    def __post_init__(self) -> None:
        if (
            type(self.tenant_id) is not TenantId
            or type(self.customer_id) is not CustomerId
            or type(self.order_id) is not OrderId
            or type(self.idempotency_key) is not IdempotencyKey
        ):
            raise RefundContractError("invalid_request")
        if type(self.amount) is not Money:
            raise RefundContractError("invalid_money")
        if type(self.amount.paise) is not int or self.amount.paise <= 0:
            raise RefundContractError(
                "amount_not_positive" if type(self.amount.paise) is int else "invalid_money"
            )
        self.tenant_id.__post_init__()
        self.customer_id.__post_init__()
        self.order_id.__post_init__()
        self.idempotency_key.__post_init__()
        self.amount.__post_init__()


@dataclass(frozen=True, slots=True, repr=False)
class RefundDecision(_RedactedRepr):
    """Eligibility outcome for one request. Allowed does not mean executed."""

    request: RefundRequest
    outcome: DecisionOutcome
    reason: DecisionReason
    tenant_id: TenantId
    customer_id: CustomerId
    order_id: OrderId
    amount: Money
    idempotency_key: IdempotencyKey

    def __post_init__(self) -> None:
        if type(self.request) is not RefundRequest:
            raise RefundContractError("invalid_decision")
        if type(self.outcome) is not DecisionOutcome:
            raise RefundContractError("invalid_decision")
        if type(self.reason) is not DecisionReason:
            raise RefundContractError("unknown_reason")
        self.request.__post_init__()
        if self.reason not in _REASONS_FOR_OUTCOME[self.outcome]:
            raise RefundContractError("inconsistent_decision")
        _require_request_echo(
            self.request,
            tenant_id=self.tenant_id,
            customer_id=self.customer_id,
            order_id=self.order_id,
            amount=self.amount,
            idempotency_key=self.idempotency_key,
            reason="invalid_decision",
        )


@dataclass(frozen=True, slots=True, repr=False)
class RefundRecord(_RedactedRepr):
    """Simulated ledger row. Its state is independent of any eligibility decision."""

    refund_id: RefundId
    request: RefundRequest
    state: RefundState
    tenant_id: TenantId
    customer_id: CustomerId
    order_id: OrderId
    amount: Money
    idempotency_key: IdempotencyKey

    def __post_init__(self) -> None:
        if type(self.refund_id) is not RefundId or type(self.request) is not RefundRequest:
            raise RefundContractError("invalid_record")
        if type(self.state) is not RefundState:
            raise RefundContractError("invalid_state")
        self.refund_id.__post_init__()
        self.request.__post_init__()
        _require_request_echo(
            self.request,
            tenant_id=self.tenant_id,
            customer_id=self.customer_id,
            order_id=self.order_id,
            amount=self.amount,
            idempotency_key=self.idempotency_key,
            reason="invalid_record",
        )


def _require_request_echo(
    request: RefundRequest,
    *,
    tenant_id: object,
    customer_id: object,
    order_id: object,
    amount: object,
    idempotency_key: object,
    reason: str,
) -> None:
    if (
        type(tenant_id) is not TenantId
        or type(customer_id) is not CustomerId
        or type(order_id) is not OrderId
        or type(amount) is not Money
        or type(idempotency_key) is not IdempotencyKey
    ):
        raise RefundContractError(reason)
    if (
        tenant_id != request.tenant_id
        or customer_id != request.customer_id
        or order_id != request.order_id
        or amount != request.amount
        or idempotency_key != request.idempotency_key
    ):
        raise RefundContractError("identity_mismatch")


def validate_context_order(context: TrustedContext, order: OrderSnapshot) -> None:
    """Reject a context whose tenant or customer differs from the order."""
    if type(context) is not TrustedContext or type(order) is not OrderSnapshot:
        raise RefundContractError("invalid_contract")
    context.__post_init__()
    order.__post_init__()
    if context.tenant_id != order.tenant_id or context.customer_id != order.customer_id:
        raise RefundContractError("identity_mismatch")


def validate_request_order(request: RefundRequest, order: OrderSnapshot) -> None:
    """Reject a request that names a different tenant, customer, or order."""
    if type(request) is not RefundRequest or type(order) is not OrderSnapshot:
        raise RefundContractError("invalid_contract")
    request.__post_init__()
    order.__post_init__()
    if (
        request.tenant_id != order.tenant_id
        or request.customer_id != order.customer_id
        or request.order_id != order.order_id
    ):
        raise RefundContractError("identity_mismatch")


@dataclass(frozen=True, slots=True, repr=False)
class SyntheticRefundCase(_RedactedRepr):
    """One structurally consistent synthetic graph. It performs no refund."""

    context: TrustedContext
    order: OrderSnapshot
    request: RefundRequest
    decision: RefundDecision
    record: RefundRecord

    def __post_init__(self) -> None:
        if (
            type(self.context) is not TrustedContext
            or type(self.order) is not OrderSnapshot
            or type(self.request) is not RefundRequest
            or type(self.decision) is not RefundDecision
            or type(self.record) is not RefundRecord
        ):
            raise RefundContractError("invalid_contract")
        validate_context_order(self.context, self.order)
        validate_request_order(self.request, self.order)
        self.decision.__post_init__()
        self.record.__post_init__()
        if self.decision.request != self.request or self.record.request != self.request:
            raise RefundContractError("identity_mismatch")
