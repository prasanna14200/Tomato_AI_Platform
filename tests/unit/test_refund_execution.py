"""Atomicity, eligibility revalidation and concurrency for refund execution."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event, RLock, get_ident

import pytest

from agents.refund.contracts import (
    CustomerId,
    DecisionOutcome,
    IdempotencyKey,
    Money,
    OrderId,
    RefundRequest,
    TenantId,
    TrustedContext,
)
from agents.refund.eligibility import evaluate_refund_eligibility
from agents.refund.execution import (
    ExecutionFailureCode,
    RefundExecutionEngine,
    RefundExecutionStatus,
    RefundInfrastructureError,
)
from agents.refund.fixtures import build_synthetic_order_fixtures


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


def test_valid_fulfilled_order_executes_successfully() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))

    result = engine.execute(_context(order), _request(order, "execute-valid"))

    assert result.status is RefundExecutionStatus.EXECUTED
    assert result.record is not None
    assert result.record.amount == Money(1_000)


@pytest.mark.parametrize("order_id", ["order-placed", "order-cancelled"])
def test_non_fulfilled_orders_are_denied_without_balance_change(order_id: str) -> None:
    order = _order(order_id)
    engine = RefundExecutionEngine((order,))

    result = engine.execute(_context(order), _request(order, f"execute-{order_id}"))

    current = engine.lookup_order(_context(order), order.order_id)
    assert result.status is RefundExecutionStatus.DENIED
    assert result.decision is not None
    assert result.decision.outcome is DecisionOutcome.DENIED
    assert current == order


def test_fully_refunded_order_is_denied() -> None:
    order = _order("order-fully-refunded")
    engine = RefundExecutionEngine((order,))

    result = engine.execute(_context(order), _request(order, "execute-full"))

    assert result.status is RefundExecutionStatus.DENIED
    assert engine.lookup_order(_context(order), order.order_id) == order


def test_partial_refund_updates_exact_remaining_balance() -> None:
    order = _order("order-partial")
    engine = RefundExecutionEngine((order,))

    result = engine.execute(_context(order), _request(order, "execute-partial", 1_500))

    current = engine.lookup_order(_context(order), order.order_id)
    assert result.status is RefundExecutionStatus.EXECUTED
    assert current is not None
    assert current.refunded_amount == Money(4_000)
    assert current.original_amount - current.refunded_amount == Money(6_000)


def test_exact_remaining_amount_executes_successfully() -> None:
    order = _order("order-partial")
    engine = RefundExecutionEngine((order,))
    remaining = order.original_amount - order.refunded_amount

    result = engine.execute(
        _context(order),
        _request(order, "execute-exact", remaining.paise),
    )

    current = engine.lookup_order(_context(order), order.order_id)
    assert result.status is RefundExecutionStatus.EXECUTED
    assert current is not None
    assert current.refunded_amount == current.original_amount


def test_one_paise_excess_is_denied() -> None:
    order = _order("order-partial")
    engine = RefundExecutionEngine((order,))
    remaining = order.original_amount - order.refunded_amount

    result = engine.execute(
        _context(order),
        _request(order, "execute-excess", remaining.paise + 1),
    )

    assert result.status is RefundExecutionStatus.DENIED
    assert engine.lookup_order(_context(order), order.order_id) == order


def test_missing_order_is_denied_without_recording_key() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    missing_request = RefundRequest(
        order.tenant_id,
        order.customer_id,
        OrderId("missing-order"),
        Money(100),
        IdempotencyKey("execute-missing"),
    )

    result = engine.execute(_context(order), missing_request)

    assert result.status is RefundExecutionStatus.DENIED
    assert engine._state.idempotency.size == 0
    assert not engine.refund_records(_context(order))


def test_cross_tenant_execution_is_denied_without_disclosure() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    other_context = TrustedContext(TenantId("tenant-other"), CustomerId("customer-other"))
    request = RefundRequest(
        other_context.tenant_id,
        other_context.customer_id,
        order.order_id,
        Money(100),
        IdempotencyKey("execute-cross-tenant"),
    )

    result = engine.execute(other_context, request)

    assert result.status is RefundExecutionStatus.DENIED
    assert result.record is None
    assert engine.lookup_order(_context(order), order.order_id) == order
    assert not engine.refund_records(other_context)


def test_cross_customer_execution_is_denied_without_disclosure() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    other_context = TrustedContext(order.tenant_id, CustomerId("customer-other"))
    request = RefundRequest(
        order.tenant_id,
        other_context.customer_id,
        order.order_id,
        Money(100),
        IdempotencyKey("execute-cross-customer"),
    )

    result = engine.execute(other_context, request)

    assert result.status is RefundExecutionStatus.DENIED
    assert result.decision is None
    assert engine.lookup_order(_context(order), order.order_id) == order


def test_request_order_identity_mismatch_is_denied() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    request = RefundRequest(
        order.tenant_id,
        order.customer_id,
        OrderId("different-order"),
        Money(100),
        IdempotencyKey("execute-identity-mismatch"),
    )

    result = engine.execute(_context(order), request)

    assert result.status is RefundExecutionStatus.DENIED
    assert engine._state.idempotency.size == 0
    assert engine.lookup_order(_context(order), order.order_id) == order


def test_stale_eligibility_approval_cannot_authorize_execution() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    stale_request = _request(order, "execute-stale", 5_000)
    stale_decision = evaluate_refund_eligibility(context, stale_request, order)
    assert stale_decision.outcome is DecisionOutcome.ALLOWED

    first = engine.execute(context, _request(order, "execute-first", 6_000))
    stale_result = engine.execute(context, stale_request)

    current = engine.lookup_order(context, order.order_id)
    assert first.status is RefundExecutionStatus.EXECUTED
    assert stale_result.status is RefundExecutionStatus.DENIED
    assert current is not None and current.refunded_amount == Money(6_000)
    assert len(engine.refund_records(context)) == 1


def test_sequential_partial_refunds_keep_correct_total() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)

    first = engine.execute(context, _request(order, "execute-sequential-a", 4_000))
    second = engine.execute(context, _request(order, "execute-sequential-b", 6_000))

    current = engine.lookup_order(context, order.order_id)
    assert first.status is second.status is RefundExecutionStatus.EXECUTED
    assert current is not None
    assert current.refunded_amount == Money(10_000)
    assert current.refunded_amount.paise <= current.original_amount.paise
    assert len(engine.refund_records(context)) == 2


def test_successful_record_matches_complete_request_identity() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    request = _request(order, "execute-record-match", 321)

    result = engine.execute(_context(order), request)

    assert result.status is RefundExecutionStatus.EXECUTED
    assert result.record is not None
    assert result.record.request == request
    assert result.record.tenant_id == request.tenant_id
    assert result.record.customer_id == request.customer_id
    assert result.record.order_id == request.order_id
    assert result.record.amount == request.amount
    assert result.record.idempotency_key == request.idempotency_key


def test_denied_execution_leaves_monetary_state_unchanged() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    before = engine.lookup_order(_context(order), order.order_id)

    result = engine.execute(_context(order), _request(order, "execute-denied", 10_001))

    after = engine.lookup_order(_context(order), order.order_id)
    assert result.status is RefundExecutionStatus.DENIED
    assert before == after == order
    assert not engine.refund_records(_context(order))


def test_refund_record_capacity_rejects_without_partial_state() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,), refund_record_capacity=1)
    context = _context(order)
    first = engine.execute(context, _request(order, "record-capacity-a", 100))
    before = engine.lookup_order(context, order.order_id)

    rejected = engine.execute(context, _request(order, "record-capacity-b", 100))

    assert first.status is RefundExecutionStatus.EXECUTED
    assert rejected.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert rejected.failure is ExecutionFailureCode.REFUND_RECORD_CAPACITY
    assert engine.lookup_order(context, order.order_id) == before
    assert len(engine.refund_records(context)) == 1


def test_failure_before_publication_leaves_all_transaction_state_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    request = _request(order, "failure-before-publish")

    def fail_before_publish(_self) -> None:
        raise RefundInfrastructureError()

    monkeypatch.setattr(RefundExecutionEngine, "_before_publish", fail_before_publish)
    result = engine.execute(context, request)

    assert result.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert engine.lookup_order(context, order.order_id) == order
    assert not engine.refund_records(context)
    assert engine._state.idempotency.size == 0


def test_reentrant_transaction_cannot_publish_an_outcome_that_outer_commit_loses() -> None:
    order = _order("order-eligible")
    context = _context(order)
    outer_request = _request(order, "reentrant-outer", 1_000)
    nested_request = _request(order, "reentrant-nested", 2_000)

    class ReentrantEngine(RefundExecutionEngine):
        nested_result = None
        hook_active = False

        def _before_publish(self) -> None:
            if not self.hook_active:
                self.hook_active = True
                self.nested_result = self.execute(context, nested_request)

    engine = ReentrantEngine((order,))
    outer_result = engine.execute(context, outer_request)

    current = engine.lookup_order(context, order.order_id)
    records = engine.refund_records(context)
    assert outer_result.status is RefundExecutionStatus.EXECUTED
    assert engine.nested_result is not None
    assert engine.nested_result.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert current is not None and current.refunded_amount == Money(1_000)
    assert len(records) == 1
    assert records[0].request == outer_request
    assert engine._state.idempotency.size == 1


def test_record_construction_failure_leaves_all_transaction_state_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)

    def fail_record(_self, _request, _sequence):
        raise RefundInfrastructureError()

    monkeypatch.setattr(RefundExecutionEngine, "_build_refund_record", fail_record)
    result = engine.execute(context, _request(order, "failure-record"))

    assert result.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert engine.lookup_order(context, order.order_id) == order
    assert not engine.refund_records(context)
    assert engine._state.idempotency.size == 0


def test_internal_failure_does_not_poison_idempotency_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    request = _request(order, "failure-retry")
    original_hook = RefundExecutionEngine._before_publish

    def fail_once(_self) -> None:
        raise RefundInfrastructureError()

    monkeypatch.setattr(RefundExecutionEngine, "_before_publish", fail_once)
    failed = engine.execute(context, request)
    monkeypatch.setattr(RefundExecutionEngine, "_before_publish", original_hook)
    retried = engine.execute(context, request)

    assert failed.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert engine._state.idempotency.size == 1
    assert retried.status is RefundExecutionStatus.EXECUTED
    assert len(engine.refund_records(context)) == 1


def test_concurrent_identical_requests_execute_once() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    request = _request(order, "concurrent-identical", 1_000)
    barrier = Barrier(2)

    def run():
        barrier.wait()
        return engine.execute(context, request)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _item: run(), range(2)))

    assert sorted(result.status.value for result in results) == ["executed", "replayed"]
    current = engine.lookup_order(context, order.order_id)
    assert current is not None and current.refunded_amount == Money(1_000)
    assert len(engine.refund_records(context)) == 1


def test_concurrent_conflicting_requests_have_one_winner() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    requests = (
        _request(order, "concurrent-conflict", 1_000),
        _request(order, "concurrent-conflict", 2_000),
    )
    barrier = Barrier(2)

    def run(request: RefundRequest):
        barrier.wait()
        return engine.execute(context, request)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, requests))

    assert sorted(result.status.value for result in results) == ["conflict", "executed"]
    current = engine.lookup_order(context, order.order_id)
    assert current is not None
    assert current.refunded_amount in (Money(1_000), Money(2_000))
    assert len(engine.refund_records(context)) == 1


def test_concurrent_different_keys_cannot_over_refund() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    requests = (
        _request(order, "concurrent-funds-a", 7_000),
        _request(order, "concurrent-funds-b", 7_000),
    )
    barrier = Barrier(2)

    def run(request: RefundRequest):
        barrier.wait()
        return engine.execute(context, request)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, requests))

    assert sorted(result.status.value for result in results) == ["denied", "executed"]
    current = engine.lookup_order(context, order.order_id)
    assert current is not None
    assert current.refunded_amount == Money(7_000)
    assert current.refunded_amount.paise <= current.original_amount.paise
    assert len(engine.refund_records(context)) == 1


def test_concurrent_tenant_operations_remain_isolated() -> None:
    fixtures = build_synthetic_order_fixtures()
    orders = tuple(order for order in fixtures if order.order_id.value == "order-shared")
    first, second = orders
    engine = RefundExecutionEngine(orders)
    barrier = Barrier(2)

    def run(order):
        barrier.wait()
        return engine.execute(_context(order), _request(order, "concurrent-tenant", 500))

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(run, orders))

    assert all(result.status is RefundExecutionStatus.EXECUTED for result in results)
    assert len(engine.refund_records(_context(first))) == 1
    assert len(engine.refund_records(_context(second))) == 1
    first_order = engine.lookup_order(_context(first), first.order_id)
    second_order = engine.lookup_order(_context(second), second.order_id)
    assert first_order is not None and first_order.refunded_amount == Money(500)
    assert second_order is not None and second_order.refunded_amount == Money(500)


def test_concurrent_reads_observe_order_and_record_from_same_publication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    publishing = Event()
    allow_publish = Event()
    reader_started = Event()
    reader_attempted_lock = Event()
    reader_thread_id = []
    transaction_lock = RLock()

    class ObservedLock:
        def __enter__(self):
            if reader_thread_id and get_ident() == reader_thread_id[0]:
                reader_attempted_lock.set()
            transaction_lock.acquire()
            return self

        def __exit__(self, _exc_type, _exc_value, _traceback):
            transaction_lock.release()

    def pause_before_publish(_self) -> None:
        publishing.set()
        if not allow_publish.wait(5):
            raise RefundInfrastructureError()

    engine._lock = ObservedLock()
    monkeypatch.setattr(RefundExecutionEngine, "_before_publish", pause_before_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        writer = pool.submit(engine.execute, context, _request(order, "concurrent-read"))
        assert publishing.wait(3)

        def read():
            reader_thread_id.append(get_ident())
            reader_started.set()
            return engine.read_order_and_refunds(context, order.order_id)

        reader = pool.submit(read)
        assert reader_started.wait(3)
        assert reader_attempted_lock.wait(3)
        allow_publish.set()
        result = writer.result(timeout=3)
        view = reader.result(timeout=3)

    assert result.status is RefundExecutionStatus.EXECUTED
    assert view is not None
    assert view.order.refunded_amount == Money(1_000)
    assert len(view.refund_records) == 1
    assert sum(record.amount.paise for record in view.refund_records) == 1_000


def test_returned_objects_cannot_mutate_stored_transaction_state() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    context = _context(order)
    result = engine.execute(context, _request(order, "returned-copy", 100))
    assert result.record is not None

    object.__setattr__(result.record.request.order_id, "value", "tampered-order")
    object.__setattr__(result.record.amount, "paise", 99_999)
    view = engine.read_order_and_refunds(context, order.order_id)

    assert view is not None
    assert view.order.refunded_amount == Money(100)
    assert len(view.refund_records) == 1
    assert view.refund_records[0].request.order_id == order.order_id
    assert view.refund_records[0].amount == Money(100)
