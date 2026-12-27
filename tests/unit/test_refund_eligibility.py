"""Deterministic advisory refund eligibility policy tests."""

import pytest

from agents.refund.contracts import (
    CustomerId,
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    Money,
    OrderId,
    OrderSnapshot,
    OrderState,
    RefundRequest,
    TenantId,
    TrustedContext,
)
from agents.refund.eligibility import evaluate_refund_eligibility
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.money import RefundContractError
from agents.refund.repository import SyntheticOrderRepository


def _fixture(order_id: str) -> OrderSnapshot:
    return next(
        item for item in build_synthetic_order_fixtures() if item.order_id.value == order_id
    )


def _request(order: OrderSnapshot, amount_paise: int = 1_000) -> RefundRequest:
    return RefundRequest(
        order.tenant_id,
        order.customer_id,
        order.order_id,
        Money(amount_paise),
        IdempotencyKey(f"idem-{order.order_id.value}"),
    )


def _context(order: OrderSnapshot) -> TrustedContext:
    return TrustedContext(order.tenant_id, order.customer_id)


def _assert_denied(decision) -> None:
    assert decision.outcome is DecisionOutcome.DENIED
    assert decision.reason is DecisionReason.DENIED


def test_fulfilled_order_is_allowed() -> None:
    order = _fixture("order-eligible")
    decision = evaluate_refund_eligibility(_context(order), _request(order), order)
    assert decision.outcome is DecisionOutcome.ALLOWED
    assert decision.reason is DecisionReason.APPROVED


@pytest.mark.parametrize("order_id", ["order-placed", "order-cancelled"])
def test_non_fulfilled_order_is_denied(order_id: str) -> None:
    order = _fixture(order_id)
    _assert_denied(evaluate_refund_eligibility(_context(order), _request(order), order))


def test_fully_refunded_order_is_denied() -> None:
    order = _fixture("order-fully-refunded")
    _assert_denied(evaluate_refund_eligibility(_context(order), _request(order), order))


def test_partial_refund_is_allowed() -> None:
    order = _fixture("order-partial")
    decision = evaluate_refund_eligibility(_context(order), _request(order, 1_000), order)
    assert decision.outcome is DecisionOutcome.ALLOWED
    assert decision.reason is DecisionReason.APPROVED


def test_exact_remaining_refund_amount_is_allowed() -> None:
    order = _fixture("order-partial")
    exact_remaining = order.original_amount - order.refunded_amount
    decision = evaluate_refund_eligibility(
        _context(order), _request(order, exact_remaining.paise), order
    )
    assert decision.outcome is DecisionOutcome.ALLOWED


def test_one_paise_above_remaining_amount_is_denied() -> None:
    order = _fixture("order-partial")
    exact_remaining = order.original_amount - order.refunded_amount
    decision = evaluate_refund_eligibility(
        _context(order), _request(order, exact_remaining.paise + 1), order
    )
    _assert_denied(decision)


def test_remaining_amount_uses_exact_money_arithmetic() -> None:
    order = _fixture("order-partial")
    remaining = order.original_amount - order.refunded_amount
    assert remaining == Money(7_500)
    decision = evaluate_refund_eligibility(_context(order), _request(order, remaining.paise), order)
    assert decision.outcome is DecisionOutcome.ALLOWED


def test_zero_and_invalid_request_amounts_are_rejected_by_contracts() -> None:
    order = _fixture("order-eligible")
    with pytest.raises(RefundContractError):
        _request(order, 0)
    with pytest.raises(RefundContractError):
        RefundRequest(
            order.tenant_id,
            order.customer_id,
            order.order_id,
            Money(-1),  # type: ignore[arg-type]
            IdempotencyKey("invalid-amount"),
        )


def test_missing_order_is_denied() -> None:
    order = _fixture("order-eligible")
    _assert_denied(evaluate_refund_eligibility(_context(order), _request(order), None))


def test_tenant_mismatch_is_denied() -> None:
    order = _fixture("order-eligible")
    context = TrustedContext(TenantId("tenant-other"), order.customer_id)
    _assert_denied(evaluate_refund_eligibility(context, _request(order), order))


def test_customer_mismatch_is_denied() -> None:
    order = _fixture("order-eligible")
    context = TrustedContext(order.tenant_id, CustomerId("customer-other"))
    _assert_denied(evaluate_refund_eligibility(context, _request(order), order))


def test_request_order_identity_mismatch_is_denied() -> None:
    order = _fixture("order-eligible")
    unrelated = OrderSnapshot(
        order.tenant_id,
        order.customer_id,
        OrderId("another-order"),
        OrderState.FULFILLED,
        Money(10_000),
        Money(0),
    )
    _assert_denied(evaluate_refund_eligibility(_context(order), _request(order), unrelated))


def test_allowed_decision_does_not_mutate_order_or_repository() -> None:
    order = _fixture("order-eligible")
    repository = SyntheticOrderRepository((order,))
    context = _context(order)
    before = repository.lookup_order(context, order.order_id)
    decision = evaluate_refund_eligibility(context, _request(order), before)
    after = repository.lookup_order(context, order.order_id)
    assert decision.outcome is DecisionOutcome.ALLOWED
    assert after == before == order
    assert after.refunded_amount == Money(0)
