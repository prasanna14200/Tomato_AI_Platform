"""Strict, read-only application tools for synthetic refund data."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from agents.refund.contracts import (
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    OrderId,
    OrderState,
    RefundRequest,
    TrustedContext,
)
from agents.refund.eligibility import evaluate_refund_eligibility
from agents.refund.money import Money, RefundContractError
from agents.refund.repository import SyntheticOrderRepository


class ToolStatus(StrEnum):
    SUCCESS = "success"
    BUSINESS_DENIAL = "business_denial"
    INVALID_ARGUMENTS = "invalid_arguments"


class ToolCode(StrEnum):
    ORDER_FOUND = "order_found"
    ORDER_UNAVAILABLE = "order_unavailable"
    REFUND_ALLOWED = "refund_allowed"
    REFUND_DENIED = "refund_denied"
    INVALID_ARGUMENTS = "invalid_arguments"


@dataclass(frozen=True, slots=True)
class OrderSummary:
    """Minimal authorized order facts; excludes tenant and customer identities."""

    state: OrderState
    original_amount_paise: int
    refunded_amount_paise: int
    remaining_refundable_paise: int

    def __post_init__(self) -> None:
        if type(self.state) is not OrderState:
            raise ValueError("Invalid order summary.")
        if any(
            type(value) is not int
            for value in (
                self.original_amount_paise,
                self.refunded_amount_paise,
                self.remaining_refundable_paise,
            )
        ):
            raise ValueError("Invalid order summary.")
        original = Money(self.original_amount_paise)
        refunded = Money(self.refunded_amount_paise)
        remaining = Money(self.remaining_refundable_paise)
        if refunded.paise > original.paise or original - refunded != remaining:
            raise ValueError("Invalid order summary.")


@dataclass(frozen=True, slots=True)
class RefundToolResult:
    """Fixed-shape tool output with no caller-controlled diagnostics."""

    status: ToolStatus
    code: ToolCode
    order: OrderSummary | None = None
    outcome: DecisionOutcome | None = None
    reason: DecisionReason | None = None

    def __post_init__(self) -> None:
        if type(self.status) is not ToolStatus or type(self.code) is not ToolCode:
            raise ValueError("Invalid refund tool result.")
        if self.order is not None:
            if type(self.order) is not OrderSummary:
                raise ValueError("Invalid refund tool result.")
            self.order.__post_init__()
        if self.outcome is not None and type(self.outcome) is not DecisionOutcome:
            raise ValueError("Invalid refund tool result.")
        if self.reason is not None and type(self.reason) is not DecisionReason:
            raise ValueError("Invalid refund tool result.")

        valid = (
            (
                self.status is ToolStatus.INVALID_ARGUMENTS
                and self.code is ToolCode.INVALID_ARGUMENTS
                and self.order is None
                and self.outcome is None
                and self.reason is None
            )
            or (
                self.status is ToolStatus.SUCCESS
                and self.code is ToolCode.ORDER_FOUND
                and self.order is not None
                and self.outcome is None
                and self.reason is None
            )
            or (
                self.status is ToolStatus.BUSINESS_DENIAL
                and self.code is ToolCode.ORDER_UNAVAILABLE
                and self.order is None
                and self.outcome is None
                and self.reason is None
            )
            or (
                self.status is ToolStatus.SUCCESS
                and self.code is ToolCode.REFUND_ALLOWED
                and self.order is None
                and self.outcome is DecisionOutcome.ALLOWED
                and self.reason is DecisionReason.APPROVED
            )
            or (
                self.status is ToolStatus.BUSINESS_DENIAL
                and self.code is ToolCode.REFUND_DENIED
                and self.order is None
                and self.outcome is DecisionOutcome.DENIED
                and self.reason is DecisionReason.DENIED
            )
        )
        if not valid:
            raise ValueError("Invalid refund tool result.")


def _invalid_arguments() -> RefundToolResult:
    return RefundToolResult(ToolStatus.INVALID_ARGUMENTS, ToolCode.INVALID_ARGUMENTS)


def _parse_arguments(arguments: object, expected: frozenset[str]) -> dict[str, object] | None:
    if type(arguments) is not dict or len(arguments) != len(expected):
        return None
    if any(type(key) is not str for key in arguments):
        return None
    if arguments.keys() != expected:
        return None
    return arguments


def _trusted_inputs_valid(context: TrustedContext, repository: SyntheticOrderRepository) -> bool:
    if type(context) is not TrustedContext or type(repository) is not SyntheticOrderRepository:
        return False
    try:
        context.__post_init__()
    except RefundContractError:
        return False
    return True


def lookup_order_tool(
    context: TrustedContext,
    arguments: object,
    repository: SyntheticOrderRepository,
) -> RefundToolResult:
    """Look up one order using application-owned tenant/customer identity."""
    values = _parse_arguments(arguments, frozenset({"order_id"}))
    if values is None or not _trusted_inputs_valid(context, repository):
        return _invalid_arguments()
    try:
        order_id = OrderId(values["order_id"])
        order = repository.lookup_order(context, order_id)
    except RefundContractError:
        return _invalid_arguments()
    if order is None:
        return RefundToolResult(ToolStatus.BUSINESS_DENIAL, ToolCode.ORDER_UNAVAILABLE)

    remaining = order.original_amount - order.refunded_amount
    summary = OrderSummary(
        order.state,
        order.original_amount.paise,
        order.refunded_amount.paise,
        remaining.paise,
    )
    return RefundToolResult(ToolStatus.SUCCESS, ToolCode.ORDER_FOUND, order=summary)


def check_refund_eligibility_tool(
    context: TrustedContext,
    arguments: object,
    repository: SyntheticOrderRepository,
) -> RefundToolResult:
    """Check eligibility without accepting identity from untrusted arguments."""
    values = _parse_arguments(arguments, frozenset({"order_id", "amount_paise", "idempotency_key"}))
    if values is None or not _trusted_inputs_valid(context, repository):
        return _invalid_arguments()
    try:
        order_id = OrderId(values["order_id"])
        amount = Money(values["amount_paise"])
        key = IdempotencyKey(values["idempotency_key"])
        request = RefundRequest(
            context.tenant_id,
            context.customer_id,
            order_id,
            amount,
            key,
        )
        order = repository.lookup_order(context, order_id)
        decision = evaluate_refund_eligibility(context, request, order)
    except RefundContractError:
        return _invalid_arguments()

    if decision.outcome is DecisionOutcome.ALLOWED:
        return RefundToolResult(
            ToolStatus.SUCCESS,
            ToolCode.REFUND_ALLOWED,
            outcome=decision.outcome,
            reason=decision.reason,
        )
    return RefundToolResult(
        ToolStatus.BUSINESS_DENIAL,
        ToolCode.REFUND_DENIED,
        outcome=decision.outcome,
        reason=decision.reason,
    )
