"""Tenant-scoped bounded idempotency behavior for synthetic refund execution."""

import pytest

from agents.refund.contracts import (
    DecisionOutcome,
    IdempotencyKey,
    Money,
    OrderId,
    RefundRequest,
    TrustedContext,
)
from agents.refund.execution import RefundExecutionEngine, RefundExecutionStatus
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.money import RefundContractError


def _order(order_id: str):
    return next(
        order for order in build_synthetic_order_fixtures() if order.order_id.value == order_id
    )


def _context(order) -> TrustedContext:
    return TrustedContext(order.tenant_id, order.customer_id)


def _request(order, key: str, amount: int = 1_000) -> RefundRequest:
    return RefundRequest(
        order.tenant_id,
        order.customer_id,
        order.order_id,
        Money(amount),
        IdempotencyKey(key),
    )


def test_first_valid_request_records_outcome() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))

    result = engine.execute(_context(order), _request(order, "idem-first"))

    assert result.status is RefundExecutionStatus.EXECUTED
    assert engine._state.idempotency.size == 1
    assert len(engine.refund_records(_context(order))) == 1


def test_identical_request_replay_returns_recorded_outcome() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    request = _request(order, "idem-replay")
    first = engine.execute(_context(order), request)

    replay = engine.execute(_context(order), request)

    assert first.status is RefundExecutionStatus.EXECUTED
    assert replay.status is RefundExecutionStatus.REPLAYED
    assert replay.decision == first.decision
    assert replay.record == first.record


def test_caller_mutation_cannot_change_stored_request_identity() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    request = _request(order, "idem-copy", 100)
    first = engine.execute(context, request)

    original_order_id = OrderId(request.order_id.value)
    object.__setattr__(request.order_id, "value", "mutated-order")
    object.__setattr__(request.amount, "paise", 101)
    equivalent = RefundRequest(
        order.tenant_id,
        order.customer_id,
        original_order_id,
        Money(100),
        IdempotencyKey("idem-copy"),
    )
    replay = engine.execute(context, equivalent)

    assert first.status is RefundExecutionStatus.EXECUTED
    assert replay.status is RefundExecutionStatus.REPLAYED
    assert replay.record == first.record


def test_identical_replay_does_not_change_balance_again() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    request = _request(order, "idem-once", 1_250)
    engine.execute(_context(order), request)
    before = engine.lookup_order(_context(order), order.order_id)

    engine.execute(_context(order), request)

    after = engine.lookup_order(_context(order), order.order_id)
    assert before is not None and after is not None
    assert before.refunded_amount == after.refunded_amount == Money(1_250)
    assert len(engine.refund_records(_context(order))) == 1


def test_same_key_with_different_amount_conflicts() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    engine.execute(_context(order), _request(order, "idem-amount", 100))

    conflict = engine.execute(_context(order), _request(order, "idem-amount", 101))

    assert conflict.status is RefundExecutionStatus.CONFLICT
    assert len(engine.refund_records(_context(order))) == 1


def test_same_key_with_different_order_conflicts() -> None:
    first_order = _order("order-eligible")
    other_order = _order("order-placed")
    engine = RefundExecutionEngine((first_order, other_order))
    engine.execute(_context(first_order), _request(first_order, "idem-order", 100))

    conflict = engine.execute(_context(other_order), _request(other_order, "idem-order", 100))

    assert conflict.status is RefundExecutionStatus.CONFLICT
    assert len(engine.refund_records(_context(first_order))) == 1


def test_other_customer_key_collision_is_isolated_from_replay_and_conflict() -> None:
    owner_order = _order("order-eligible")
    other_order = _order("order-other-customer")
    engine = RefundExecutionEngine((owner_order, other_order))
    engine.execute(_context(owner_order), _request(owner_order, "idem-private", 100))

    other_context = _context(other_order)
    unauthorized_probe = RefundRequest(
        other_order.tenant_id,
        other_order.customer_id,
        owner_order.order_id,
        Money(100),
        IdempotencyKey("idem-private"),
    )
    missing_probe = RefundRequest(
        other_order.tenant_id,
        other_order.customer_id,
        OrderId("missing-order"),
        Money(100),
        IdempotencyKey("idem-private"),
    )
    unauthorized_result = engine.execute(other_context, unauthorized_probe)
    missing_result = engine.execute(other_context, missing_probe)
    independent = engine.execute(_context(other_order), _request(other_order, "idem-private", 100))
    owner_replay = engine.execute(_context(owner_order), _request(owner_order, "idem-private", 100))

    assert unauthorized_result == missing_result
    assert unauthorized_result.status is RefundExecutionStatus.DENIED
    assert unauthorized_result.decision is None
    assert unauthorized_result.record is None
    assert independent.status is RefundExecutionStatus.EXECUTED
    assert independent.record is not None
    assert independent.record.customer_id == other_order.customer_id
    assert owner_replay.status is RefundExecutionStatus.REPLAYED
    assert owner_replay.record is not None
    assert owner_replay.record.customer_id == owner_order.customer_id
    assert len(engine.refund_records(_context(other_order))) == 1


def test_independent_tenants_can_reuse_same_idempotency_key() -> None:
    first = _order("order-shared")
    second = next(
        order
        for order in build_synthetic_order_fixtures()
        if order.order_id.value == "order-shared" and order.tenant_id != first.tenant_id
    )
    engine = RefundExecutionEngine((first, second))

    first_result = engine.execute(_context(first), _request(first, "idem-tenant", 100))
    second_result = engine.execute(_context(second), _request(second, "idem-tenant", 100))

    assert first_result.status is RefundExecutionStatus.EXECUTED
    assert second_result.status is RefundExecutionStatus.EXECUTED
    assert first_result.record is not None and second_result.record is not None
    assert first_result.record.refund_id != second_result.record.refund_id


def test_invalid_idempotency_key_is_rejected_by_accepted_contract() -> None:
    with pytest.raises(RefundContractError) as raised:
        IdempotencyKey("bad\nkey")

    assert raised.value.reason == "invalid_identity"
    assert "bad" not in str(raised.value)


def test_capacity_rejects_new_transaction_without_mutating_state() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,), idempotency_capacity=1)
    first = engine.execute(_context(order), _request(order, "idem-capacity-a", 100))
    before = engine.lookup_order(_context(order), order.order_id)

    rejected = engine.execute(_context(order), _request(order, "idem-capacity-b", 100))

    after = engine.lookup_order(_context(order), order.order_id)
    assert first.status is RefundExecutionStatus.EXECUTED
    assert rejected.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert rejected.failure.value == "idempotency_capacity"
    assert after == before
    assert len(engine.refund_records(_context(order))) == 1
    assert engine._state.idempotency.size == 1


def test_existing_authorized_replay_remains_available_at_capacity() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,), idempotency_capacity=1)
    request = _request(order, "idem-full-replay", 100)
    first = engine.execute(_context(order), request)

    replay = engine.execute(_context(order), request)

    assert first.status is RefundExecutionStatus.EXECUTED
    assert replay.status is RefundExecutionStatus.REPLAYED
    assert replay.record == first.record


def test_authorized_business_denial_is_recorded_and_replayed() -> None:
    order = _order("order-placed")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    request = _request(order, "idem-denial", 100)
    first = engine.execute(context, request)

    replay = engine.execute(context, request)

    assert first.status is RefundExecutionStatus.DENIED
    assert first.decision is not None
    assert first.decision.outcome is DecisionOutcome.DENIED
    assert first.record is None
    assert replay.status is RefundExecutionStatus.REPLAYED
    assert replay.decision == first.decision
    assert replay.record is None
    assert engine.lookup_order(context, order.order_id) == order
    assert not engine.refund_records(context)
