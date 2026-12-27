"""Atomic, process-local execution of synthetic refunds."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from threading import RLock
from types import MappingProxyType

from agents.refund.contracts import (
    CustomerId,
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    OrderId,
    OrderSnapshot,
    RefundDecision,
    RefundId,
    RefundRecord,
    RefundRequest,
    RefundState,
    TenantId,
    TrustedContext,
)
from agents.refund.eligibility import evaluate_refund_eligibility
from agents.refund.idempotency import (
    MAX_IDEMPOTENCY_RECORDS,
    IdempotencyCapacityError,
    IdempotencyLookupStatus,
    IdempotencyOutcome,
    RefundIdempotencyStore,
    _copy_decision,
    _copy_outcome,
    _copy_record,
    _copy_request,
)
from agents.refund.money import Money, RefundContractError
from agents.refund.repository import MAX_ORDER_SNAPSHOTS

MAX_REFUND_RECORDS = 1_024


class RefundExecutionStatus(StrEnum):
    EXECUTED = "executed"
    REPLAYED = "replayed"
    DENIED = "denied"
    CONFLICT = "conflict"
    INFRASTRUCTURE_FAILURE = "infrastructure_failure"


class ExecutionFailureCode(StrEnum):
    IDEMPOTENCY_CAPACITY = "idempotency_capacity"
    REFUND_RECORD_CAPACITY = "refund_record_capacity"
    INTERNAL_FAILURE = "internal_failure"


class RefundInfrastructureError(RuntimeError):
    """Sanitized signal for a transaction failure before publication."""

    def __init__(self) -> None:
        super().__init__("Refund transaction could not be completed.")


@dataclass(frozen=True, slots=True)
class RefundExecutionResult:
    status: RefundExecutionStatus
    decision: RefundDecision | None = None
    record: RefundRecord | None = None
    failure: ExecutionFailureCode | None = None

    def __post_init__(self) -> None:
        if type(self.status) is not RefundExecutionStatus:
            raise ValueError("Invalid refund execution result.")
        if self.decision is not None:
            if type(self.decision) is not RefundDecision:
                raise ValueError("Invalid refund execution result.")
            self.decision.__post_init__()
        if self.record is not None:
            if type(self.record) is not RefundRecord:
                raise ValueError("Invalid refund execution result.")
            self.record.__post_init__()

        valid = (
            (
                self.status is RefundExecutionStatus.EXECUTED
                and self.decision is not None
                and self.decision.outcome is DecisionOutcome.ALLOWED
                and self.decision.reason is DecisionReason.APPROVED
                and self.record is not None
                and self.record.state is RefundState.EXECUTED
                and self.record.request == self.decision.request
                and self.failure is None
            )
            or (
                self.status is RefundExecutionStatus.REPLAYED
                and self.decision is not None
                and (
                    (
                        self.decision.outcome is DecisionOutcome.ALLOWED
                        and self.decision.reason is DecisionReason.APPROVED
                        and self.record is not None
                        and self.record.state is RefundState.EXECUTED
                        and self.record.request == self.decision.request
                    )
                    or (
                        self.decision.outcome is DecisionOutcome.DENIED
                        and self.decision.reason is DecisionReason.DENIED
                        and self.record is None
                    )
                )
                and self.failure is None
            )
            or (
                self.status is RefundExecutionStatus.DENIED
                and (
                    self.decision is None
                    or (
                        self.decision.outcome is DecisionOutcome.DENIED
                        and self.decision.reason is DecisionReason.DENIED
                    )
                )
                and self.record is None
                and self.failure is None
            )
            or (
                self.status is RefundExecutionStatus.CONFLICT
                and self.decision is None
                and self.record is None
                and self.failure is None
            )
            or (
                self.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
                and self.decision is None
                and self.record is None
                and type(self.failure) is ExecutionFailureCode
            )
        )
        if not valid:
            raise ValueError("Invalid refund execution result.")


@dataclass(frozen=True, slots=True)
class RefundExecutionView:
    order: OrderSnapshot
    refund_records: tuple[RefundRecord, ...]

    def __post_init__(self) -> None:
        if type(self.order) is not OrderSnapshot or type(self.refund_records) is not tuple:
            raise ValueError("Invalid refund execution view.")
        self.order.__post_init__()
        for record in self.refund_records:
            if type(record) is not RefundRecord:
                raise ValueError("Invalid refund execution view.")
            record.__post_init__()
            if (
                record.tenant_id != self.order.tenant_id
                or record.customer_id != self.order.customer_id
                or record.order_id != self.order.order_id
            ):
                raise ValueError("Invalid refund execution view.")


@dataclass(frozen=True, slots=True)
class _TransactionState:
    orders: Mapping[tuple[str, str], OrderSnapshot]
    refund_records: tuple[RefundRecord, ...]
    idempotency: RefundIdempotencyStore


def _copy_order(order: OrderSnapshot) -> OrderSnapshot:
    order.__post_init__()
    return OrderSnapshot(
        TenantId(order.tenant_id.value),
        CustomerId(order.customer_id.value),
        OrderId(order.order_id.value),
        order.state,
        Money(order.original_amount.paise, order.original_amount.currency),
        Money(order.refunded_amount.paise, order.refunded_amount.currency),
    )


def _copy_context(context: TrustedContext) -> TrustedContext:
    context.__post_init__()
    return TrustedContext(
        TenantId(context.tenant_id.value),
        CustomerId(context.customer_id.value),
    )


class RefundExecutionEngine:
    """Bounded in-memory transaction engine with one lock and atomic state swap.

    All state is process-local. A single engine lock serializes each transaction
    and its reads; replacing one immutable aggregate publishes orders, records,
    and idempotency outcomes together. This does not provide cross-process
    coordination or protect against arbitrary code running in this process.
    """

    def __init__(
        self,
        orders: tuple[OrderSnapshot, ...] | list[OrderSnapshot],
        *,
        idempotency_capacity: int = MAX_IDEMPOTENCY_RECORDS,
        refund_record_capacity: int = MAX_REFUND_RECORDS,
    ) -> None:
        if type(orders) not in (tuple, list):
            raise ValueError("Execution orders must be a list or tuple.")
        if len(orders) > MAX_ORDER_SNAPSHOTS:
            raise ValueError("Execution order capacity exceeded.")
        if (
            type(refund_record_capacity) is not int
            or not 1 <= refund_record_capacity <= MAX_REFUND_RECORDS
        ):
            raise ValueError("Invalid refund record capacity.")

        indexed: dict[tuple[str, str], OrderSnapshot] = {}
        for order in orders:
            if type(order) is not OrderSnapshot:
                raise RefundContractError("invalid_order")
            stored = _copy_order(order)
            identity = (stored.tenant_id.value, stored.order_id.value)
            if identity in indexed:
                raise ValueError("Duplicate execution order identity.")
            indexed[identity] = stored

        self._lock = RLock()
        self._transaction_active = False
        self._refund_record_capacity = refund_record_capacity
        self._next_refund_sequence = 1
        self._state = _TransactionState(
            MappingProxyType(indexed),
            (),
            RefundIdempotencyStore(idempotency_capacity),
        )

    @staticmethod
    def _identity(tenant: TenantId, order: OrderId) -> tuple[str, str]:
        return tenant.value, order.value

    def lookup_order(self, context: TrustedContext, order_id: OrderId) -> OrderSnapshot | None:
        if type(context) is not TrustedContext or type(order_id) is not OrderId:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        order_id.__post_init__()
        with self._lock:
            order = self._state.orders.get(self._identity(context.tenant_id, order_id))
            if order is None or order.customer_id != context.customer_id:
                return None
            return _copy_order(order)

    def read_order_and_refunds(
        self,
        context: TrustedContext,
        order_id: OrderId,
    ) -> RefundExecutionView | None:
        if type(context) is not TrustedContext or type(order_id) is not OrderId:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        order_id.__post_init__()
        with self._lock:
            order = self._state.orders.get(self._identity(context.tenant_id, order_id))
            if order is None or order.customer_id != context.customer_id:
                return None
            records = tuple(
                _copy_record(record)
                for record in self._state.refund_records
                if (
                    record.tenant_id == context.tenant_id
                    and record.customer_id == context.customer_id
                    and record.order_id == order_id
                )
            )
            return RefundExecutionView(_copy_order(order), records)

    def refund_records(self, context: TrustedContext) -> tuple[RefundRecord, ...]:
        if type(context) is not TrustedContext:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        with self._lock:
            return tuple(
                _copy_record(record)
                for record in self._state.refund_records
                if (
                    record.tenant_id == context.tenant_id
                    and record.customer_id == context.customer_id
                )
            )

    def execute(
        self,
        context: TrustedContext,
        request: RefundRequest,
    ) -> RefundExecutionResult:
        if type(context) is not TrustedContext or type(request) is not RefundRequest:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        request.__post_init__()
        context = _copy_context(context)
        request = _copy_request(request)
        if context.tenant_id != request.tenant_id or context.customer_id != request.customer_id:
            return RefundExecutionResult(RefundExecutionStatus.DENIED)

        try:
            with self._lock:
                if self._transaction_active:
                    return RefundExecutionResult(
                        RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                        failure=ExecutionFailureCode.INTERNAL_FAILURE,
                    )
                self._transaction_active = True
                try:
                    return self._execute_locked(context, request)
                finally:
                    self._transaction_active = False
        except RefundInfrastructureError:
            return RefundExecutionResult(
                RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                failure=ExecutionFailureCode.INTERNAL_FAILURE,
            )
        except RefundContractError:
            return RefundExecutionResult(
                RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                failure=ExecutionFailureCode.INTERNAL_FAILURE,
            )

    def _execute_locked(
        self,
        context: TrustedContext,
        request: RefundRequest,
    ) -> RefundExecutionResult:
        state = self._state
        lookup, prior = state.idempotency._lookup(context, request)
        if lookup is IdempotencyLookupStatus.REPLAY:
            if prior is None:
                raise RefundInfrastructureError()
            return self._result_from_outcome(RefundExecutionStatus.REPLAYED, prior)
        if lookup is IdempotencyLookupStatus.CONFLICT:
            return RefundExecutionResult(RefundExecutionStatus.CONFLICT)
        if lookup is IdempotencyLookupStatus.HIDDEN:
            return RefundExecutionResult(RefundExecutionStatus.DENIED)

        order_identity = self._identity(request.tenant_id, request.order_id)
        order = state.orders.get(order_identity)
        if order is None or order.customer_id != context.customer_id:
            return RefundExecutionResult(RefundExecutionStatus.DENIED)
        if state.idempotency.size >= state.idempotency.capacity:
            return RefundExecutionResult(
                RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                failure=ExecutionFailureCode.IDEMPOTENCY_CAPACITY,
            )

        decision = evaluate_refund_eligibility(context, request, order)
        if decision.outcome is DecisionOutcome.DENIED:
            outcome = IdempotencyOutcome(decision, None)
            try:
                replacement_store = state.idempotency._with_outcome(context, request, outcome)
            except IdempotencyCapacityError:
                return RefundExecutionResult(
                    RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                    failure=ExecutionFailureCode.IDEMPOTENCY_CAPACITY,
                )
            replacement_state = _TransactionState(
                state.orders,
                state.refund_records,
                replacement_store,
            )
            result = RefundExecutionResult(
                RefundExecutionStatus.DENIED,
                decision=_copy_decision(decision),
            )
            self._before_publish()
            self._state = replacement_state
            return result

        if len(state.refund_records) >= self._refund_record_capacity:
            return RefundExecutionResult(
                RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                failure=ExecutionFailureCode.REFUND_RECORD_CAPACITY,
            )

        updated_refunded = order.refunded_amount + request.amount
        if updated_refunded.paise > order.original_amount.paise:
            raise RefundInfrastructureError()
        replacement_order = OrderSnapshot(
            TenantId(order.tenant_id.value),
            CustomerId(order.customer_id.value),
            OrderId(order.order_id.value),
            order.state,
            Money(order.original_amount.paise, order.original_amount.currency),
            updated_refunded,
        )
        replacement_order.__post_init__()
        record = self._build_refund_record(request, self._next_refund_sequence)
        outcome = IdempotencyOutcome(decision, record)
        try:
            replacement_store = state.idempotency._with_outcome(context, request, outcome)
        except IdempotencyCapacityError:
            return RefundExecutionResult(
                RefundExecutionStatus.INFRASTRUCTURE_FAILURE,
                failure=ExecutionFailureCode.IDEMPOTENCY_CAPACITY,
            )

        replacement_orders = dict(state.orders)
        replacement_orders[order_identity] = replacement_order
        replacement_state = _TransactionState(
            MappingProxyType(replacement_orders),
            state.refund_records + (record,),
            replacement_store,
        )
        result = RefundExecutionResult(
            RefundExecutionStatus.EXECUTED,
            decision=_copy_decision(decision),
            record=_copy_record(record),
        )
        self._before_publish()
        self._next_refund_sequence += 1
        self._state = replacement_state
        return result

    def _build_refund_record(self, request: RefundRequest, sequence: int) -> RefundRecord:
        request_copy = RefundRequest(
            TenantId(request.tenant_id.value),
            CustomerId(request.customer_id.value),
            OrderId(request.order_id.value),
            Money(request.amount.paise, request.amount.currency),
            IdempotencyKey(request.idempotency_key.value),
        )
        return RefundRecord(
            RefundId(f"refund-{sequence}"),
            request_copy,
            RefundState.EXECUTED,
            TenantId(request.tenant_id.value),
            CustomerId(request.customer_id.value),
            OrderId(request.order_id.value),
            Money(request.amount.paise, request.amount.currency),
            IdempotencyKey(request.idempotency_key.value),
        )

    def _before_publish(self) -> None:
        """Fault-injection seam; production implementation does no work."""

    @staticmethod
    def _result_from_outcome(
        status: RefundExecutionStatus,
        outcome: IdempotencyOutcome,
    ) -> RefundExecutionResult:
        copied = _copy_outcome(outcome)
        return RefundExecutionResult(
            status,
            decision=copied.decision,
            record=copied.record,
        )
