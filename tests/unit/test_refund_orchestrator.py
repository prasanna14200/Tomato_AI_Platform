"""Public orchestration, isolation and side-effect boundaries."""

import socket
import sqlite3
from pathlib import Path

import httpx
import pytest
import redis

from agents.refund.contracts import IdempotencyKey, Money, RefundRequest, TrustedContext
from agents.refund.execution import (
    RefundExecutionEngine,
    RefundExecutionStatus,
    RefundInfrastructureError,
)
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.money import RefundContractError
from agents.refund.orchestrator import RefundOrchestrator


def _order(order_id: str):
    return next(
        order for order in build_synthetic_order_fixtures() if order.order_id.value == order_id
    )


def _context(order) -> TrustedContext:
    return TrustedContext(order.tenant_id, order.customer_id)


def _request(order, key: str = "orchestrator-key", amount: int = 100) -> RefundRequest:
    return RefundRequest(
        order.tenant_id,
        order.customer_id,
        order.order_id,
        Money(amount),
        IdempotencyKey(key),
    )


def test_valid_orchestration_invokes_deterministic_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    orchestrator = RefundOrchestrator(engine)
    original_execute = engine.execute
    calls = []

    def execute(context, request):
        calls.append((context, request))
        return original_execute(context, request)

    monkeypatch.setattr(engine, "execute", execute)
    request = _request(order)

    result = orchestrator.execute(_context(order), request)

    assert result.status is RefundExecutionStatus.EXECUTED
    assert calls == [(_context(order), request)]


def test_malformed_input_is_rejected_before_transaction_mutation() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    orchestrator = RefundOrchestrator(engine)

    with pytest.raises(RefundContractError):
        orchestrator.execute(_context(order), object())  # type: ignore[arg-type]

    assert engine.lookup_order(_context(order), order.order_id) == order
    assert not engine.refund_records(_context(order))
    assert engine._state.idempotency.size == 0


def test_business_denial_is_distinct_from_infrastructure_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    placed = _order("order-placed")
    denied_engine = RefundExecutionEngine((placed,))
    denied = RefundOrchestrator(denied_engine).execute(
        _context(placed),
        _request(placed, "orchestrator-denied"),
    )

    fulfilled = _order("order-eligible")
    failed_engine = RefundExecutionEngine((fulfilled,))

    def fail_before_publish(_self) -> None:
        raise RefundInfrastructureError()

    monkeypatch.setattr(RefundExecutionEngine, "_before_publish", fail_before_publish)
    failed = RefundOrchestrator(failed_engine).execute(
        _context(fulfilled),
        _request(fulfilled, "orchestrator-internal"),
    )

    assert denied.status is RefundExecutionStatus.DENIED
    assert failed.status is RefundExecutionStatus.INFRASTRUCTURE_FAILURE
    assert denied.failure is None
    assert failed.failure is not None


def test_diagnostics_and_results_are_sanitized_and_bounded() -> None:
    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    result = RefundOrchestrator(engine).execute(
        _context(order),
        _request(order, "UNTRUSTED-ORCHESTRATION-KEY"),
    )
    rendered = repr(result)

    assert result.status is RefundExecutionStatus.EXECUTED
    assert "UNTRUSTED-ORCHESTRATION-KEY" not in rendered
    assert "tenant-a" not in rendered
    assert "customer-a" not in rendered
    assert len(rendered) < 256


def test_execution_instances_do_not_share_mutable_state() -> None:
    order = _order("order-eligible")
    first = RefundExecutionEngine((order,))
    second = RefundExecutionEngine((order,))
    context = _context(order)

    result = RefundOrchestrator(first).execute(
        context,
        _request(order, "instance-local"),
    )

    assert result.status is RefundExecutionStatus.EXECUTED
    first_order = first.lookup_order(context, order.order_id)
    assert first_order is not None and first_order.refunded_amount == Money(100)
    assert second.lookup_order(context, order.order_id) == order
    assert not second.refund_records(context)


def test_execution_paths_perform_no_external_io(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.gateway.chat.service import ChatService
    from services.gateway.providers.transport import ProviderTransport

    def reject_io(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("refund execution attempted external I/O")

    order = _order("order-eligible")
    engine = RefundExecutionEngine((order,))
    orchestrator = RefundOrchestrator(engine)
    monkeypatch.setattr("builtins.open", reject_io)
    monkeypatch.setattr(Path, "open", reject_io)
    monkeypatch.setattr(socket, "create_connection", reject_io)
    monkeypatch.setattr(socket.socket, "connect", reject_io)
    monkeypatch.setattr(httpx, "request", reject_io)
    monkeypatch.setattr(httpx.Client, "send", reject_io)
    monkeypatch.setattr(httpx.AsyncClient, "send", reject_io)
    monkeypatch.setattr(redis.Redis, "execute_command", reject_io)
    monkeypatch.setattr(sqlite3, "connect", reject_io)
    monkeypatch.setattr(ProviderTransport, "complete", reject_io)
    monkeypatch.setattr(ChatService, "complete", reject_io)

    valid = orchestrator.execute(_context(order), _request(order, "no-io-valid"))
    with pytest.raises(RefundContractError):
        orchestrator.execute(_context(order), object())  # type: ignore[arg-type]
    assert valid.status is RefundExecutionStatus.EXECUTED
