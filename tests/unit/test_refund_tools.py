"""Strict read-only refund tool boundary tests."""

import socket
import sqlite3
import sys
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import CodeType

import httpx
import pytest
import redis

import agents.refund.tools as refund_tools
from agents.refund.contracts import CustomerId, TrustedContext
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.repository import SyntheticOrderRepository
from agents.refund.tools import (
    OrderSummary,
    RefundToolResult,
    ToolCode,
    ToolStatus,
    check_refund_eligibility_tool,
    lookup_order_tool,
)


def _order(order_id: str):
    return next(
        order for order in build_synthetic_order_fixtures() if order.order_id.value == order_id
    )


def _context(order) -> TrustedContext:
    return TrustedContext(order.tenant_id, order.customer_id)


def _repository() -> SyntheticOrderRepository:
    return SyntheticOrderRepository(build_synthetic_order_fixtures())


def test_valid_authorized_order_lookup_returns_minimal_summary() -> None:
    order = _order("order-eligible")
    result = lookup_order_tool(_context(order), {"order_id": order.order_id.value}, _repository())
    assert result.status is ToolStatus.SUCCESS
    assert result.code is ToolCode.ORDER_FOUND
    assert result.order == OrderSummary(
        state=order.state,
        original_amount_paise=10_000,
        refunded_amount_paise=0,
        remaining_refundable_paise=10_000,
    )


def test_valid_eligibility_tool_request_returns_allowed_result() -> None:
    order = _order("order-eligible")
    result = check_refund_eligibility_tool(
        _context(order),
        {
            "order_id": order.order_id.value,
            "amount_paise": 2_500,
            "idempotency_key": "tool-key-1",
        },
        _repository(),
    )
    assert result.status is ToolStatus.SUCCESS
    assert result.code is ToolCode.REFUND_ALLOWED
    assert result.outcome.value == "allowed"
    assert result.reason.value == "approved"


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        (lookup_order_tool, {"order_id": "order-eligible", "tenant_id": "tenant-a"}),
        (
            check_refund_eligibility_tool,
            {
                "order_id": "order-eligible",
                "amount_paise": 1,
                "idempotency_key": "key",
                "extra": "unexpected",
            },
        ),
    ],
)
def test_tools_reject_unexpected_argument_fields(tool, arguments) -> None:
    order = _order("order-eligible")
    result = tool(_context(order), arguments, _repository())
    assert result.status is ToolStatus.INVALID_ARGUMENTS
    assert result.code is ToolCode.INVALID_ARGUMENTS


def test_oversized_argument_maps_are_rejected_before_scanning_fields() -> None:
    order = _order("order-eligible")
    arguments = {"order_id": order.order_id.value}
    arguments.update({f"extra-{index}": None for index in range(10_000)})
    parser_code = refund_tools._parse_arguments.__code__
    generator_code = next(
        constant
        for constant in parser_code.co_consts
        if isinstance(constant, CodeType) and constant.co_name == "<genexpr>"
    )
    scanned_fields = 0

    def trace(frame, event, _arg):
        nonlocal scanned_fields
        if frame.f_code is generator_code and event == "line":
            scanned_fields += 1
        return trace

    previous_trace = sys.gettrace()
    sys.settrace(trace)
    try:
        result = lookup_order_tool(_context(order), arguments, _repository())
    finally:
        sys.settrace(previous_trace)

    assert result.status is ToolStatus.INVALID_ARGUMENTS
    assert scanned_fields == 0


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        (lookup_order_tool, {"order_id": 17}),
        (lookup_order_tool, []),
        (
            check_refund_eligibility_tool,
            {"order_id": "order-eligible", "amount_paise": True, "idempotency_key": "key"},
        ),
        (
            check_refund_eligibility_tool,
            {"order_id": "order-eligible", "amount_paise": 1, "idempotency_key": 17},
        ),
        (
            check_refund_eligibility_tool,
            {"order_id": "order-eligible", "amount_paise": 0, "idempotency_key": "key"},
        ),
    ],
)
def test_tools_reject_malformed_argument_types(tool, arguments) -> None:
    order = _order("order-eligible")
    result = tool(_context(order), arguments, _repository())
    assert result.status is ToolStatus.INVALID_ARGUMENTS
    assert result.code is ToolCode.INVALID_ARGUMENTS


@pytest.mark.parametrize(
    "override",
    [
        {"tenant_id": "tenant-b"},
        {"customer_id": "customer-b"},
    ],
)
def test_eligibility_tool_rejects_identity_overrides(override: dict[str, str]) -> None:
    order = _order("order-eligible")
    arguments = {
        "order_id": order.order_id.value,
        "amount_paise": 100,
        "idempotency_key": "tool-key",
        **override,
    }
    result = check_refund_eligibility_tool(_context(order), arguments, _repository())
    assert result.status is ToolStatus.INVALID_ARGUMENTS


def test_order_lookup_does_not_disclose_unauthorized_order() -> None:
    order = _order("order-other-customer")
    repository = _repository()
    unauthorized = lookup_order_tool(
        TrustedContext(order.tenant_id, CustomerId("not-the-owner")),
        {"order_id": order.order_id.value},
        repository,
    )
    missing = lookup_order_tool(
        TrustedContext(order.tenant_id, CustomerId("not-the-owner")),
        {"order_id": "missing-order"},
        repository,
    )
    assert unauthorized == missing
    assert unauthorized.status is ToolStatus.BUSINESS_DENIAL
    assert unauthorized.code is ToolCode.ORDER_UNAVAILABLE
    assert unauthorized.order is None
    assert order.customer_id.value not in repr(unauthorized)


def test_business_denial_is_distinct_from_malformed_arguments() -> None:
    order = _order("order-placed")
    context = _context(order)
    denied = check_refund_eligibility_tool(
        context,
        {"order_id": order.order_id.value, "amount_paise": 100, "idempotency_key": "key"},
        _repository(),
    )
    malformed = check_refund_eligibility_tool(
        context,
        {"order_id": order.order_id.value, "amount_paise": 0, "idempotency_key": "key"},
        _repository(),
    )
    assert denied.status is ToolStatus.BUSINESS_DENIAL
    assert denied.code is ToolCode.REFUND_DENIED
    assert malformed.status is ToolStatus.INVALID_ARGUMENTS
    assert malformed.code is ToolCode.INVALID_ARGUMENTS


def test_tool_outputs_are_bounded_structured_and_immutable() -> None:
    order = _order("order-partial")
    result = lookup_order_tool(_context(order), {"order_id": order.order_id.value}, _repository())
    assert type(result) is RefundToolResult
    assert type(result.order) is OrderSummary
    assert not hasattr(result, "__dict__")
    assert "tenant-a" not in repr(result)
    assert "customer-a" not in repr(result)
    with pytest.raises(FrozenInstanceError):
        result.order.state = order.state  # type: ignore[union-attr,misc]


def test_invalid_argument_diagnostics_do_not_echo_untrusted_values() -> None:
    order = _order("order-eligible")
    secret = "UNTRUSTED-TOOL-ARGUMENT"
    result = lookup_order_tool(
        _context(order),
        {"order_id": f"{secret}\nmalformed"},
        _repository(),
    )
    assert result.status is ToolStatus.INVALID_ARGUMENTS
    assert secret not in repr(result)


def test_valid_and_invalid_tool_calls_have_no_external_side_effects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def reject_io(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("tool call attempted external I/O")

    from services.gateway.chat.service import ChatService
    from services.gateway.providers.transport import ProviderTransport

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

    order = _order("order-eligible")
    context = _context(order)
    repository = _repository()
    assert (
        lookup_order_tool(context, {"order_id": order.order_id.value}, repository).status
        is ToolStatus.SUCCESS
    )
    assert lookup_order_tool(context, {"order_id": 1}, repository).status is (
        ToolStatus.INVALID_ARGUMENTS
    )
    assert (
        check_refund_eligibility_tool(
            context,
            {
                "order_id": order.order_id.value,
                "amount_paise": 100,
                "idempotency_key": "safe-key",
            },
            repository,
        ).status
        is ToolStatus.SUCCESS
    )
    assert (
        check_refund_eligibility_tool(
            context,
            {"order_id": order.order_id.value, "amount_paise": 0, "idempotency_key": "safe-key"},
            repository,
        ).status
        is ToolStatus.INVALID_ARGUMENTS
    )
