"""Deterministic advisory eligibility under the documented synthetic policy."""

from agents.refund.contracts import (
    DecisionOutcome,
    DecisionReason,
    OrderSnapshot,
    OrderState,
    RefundDecision,
    RefundRequest,
    TrustedContext,
    validate_context_order,
    validate_request_order,
)
from agents.refund.money import RefundContractError


def _decision(request: RefundRequest, *, allowed: bool) -> RefundDecision:
    outcome = DecisionOutcome.ALLOWED if allowed else DecisionOutcome.DENIED
    reason = DecisionReason.APPROVED if allowed else DecisionReason.DENIED
    return RefundDecision(
        request,
        outcome,
        reason,
        request.tenant_id,
        request.customer_id,
        request.order_id,
        request.amount,
        request.idempotency_key,
    )


def evaluate_refund_eligibility(
    context: TrustedContext,
    request: RefundRequest,
    order: OrderSnapshot | None,
) -> RefundDecision:
    """Evaluate the synthetic refund policy without changing any supplied state.

    The synthetic policy requires matching trusted-context, request, and order
    identities; only fulfilled orders qualify. Remaining refundable value is
    original amount minus the amount already refunded. Positive partial refunds
    and an exact refund of the remaining value are allowed; a fully refunded
    order or a request above the remainder is denied. Missing, unauthorized, or
    mismatched orders produce a generic denied decision. This decision is
    advisory and does not authorize execution.
    """
    if type(context) is not TrustedContext or type(request) is not RefundRequest:
        raise RefundContractError("invalid_contract")
    context.__post_init__()
    request.__post_init__()
    if order is not None:
        if type(order) is not OrderSnapshot:
            raise RefundContractError("invalid_order")
        order.__post_init__()

    if (
        context.tenant_id != request.tenant_id
        or context.customer_id != request.customer_id
        or order is None
    ):
        return _decision(request, allowed=False)

    try:
        validate_context_order(context, order)
        validate_request_order(request, order)
    except RefundContractError as error:
        if error.reason != "identity_mismatch":
            raise
        return _decision(request, allowed=False)

    if order.state is not OrderState.FULFILLED:
        return _decision(request, allowed=False)

    remaining = order.original_amount - order.refunded_amount
    if request.amount.paise > remaining.paise:
        return _decision(request, allowed=False)
    return _decision(request, allowed=True)
