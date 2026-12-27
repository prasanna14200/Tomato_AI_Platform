"""Structural refund contracts. No repository, network, Redis, or provider access."""

import socket
import sqlite3
import tracemalloc
from dataclasses import FrozenInstanceError, replace
from decimal import ROUND_DOWN, Decimal, localcontext
from pathlib import Path

import httpx
import pytest
import redis

from agents.refund import (
    MAX_PAISE,
    CustomerId,
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    Money,
    OrderId,
    OrderSnapshot,
    OrderState,
    RefundContractError,
    RefundDecision,
    RefundId,
    RefundRecord,
    RefundRequest,
    RefundState,
    SyntheticRefundCase,
    TenantId,
    TrustedContext,
    money_from_inr_decimal,
    validate_context_order,
    validate_request_order,
)
from services.gateway.accounting.money import AttemptCost

LEAK = "LEAK-REFUND-VALUE"


def _ids(suffix: str = "a") -> tuple[TenantId, CustomerId, OrderId, IdempotencyKey]:
    return (
        TenantId(f"tenant-{suffix}"),
        CustomerId(f"customer-{suffix}"),
        OrderId(f"order-{suffix}"),
        IdempotencyKey(f"idem-{suffix}"),
    )


def _order(
    tenant: TenantId,
    customer: CustomerId,
    order: OrderId,
    *,
    original: int = 10_000,
    refunded: int = 1_000,
    state: object = OrderState.PLACED,
) -> OrderSnapshot:
    return OrderSnapshot(
        tenant,
        customer,
        order,
        state,  # type: ignore[arg-type]
        Money(original),
        Money(refunded),
    )


def _request(
    tenant: TenantId,
    customer: CustomerId,
    order: OrderId,
    key: IdempotencyKey,
    *,
    paise: int = 500,
) -> RefundRequest:
    return RefundRequest(tenant, customer, order, Money(paise), key)


def _decision(request: RefundRequest, *, allowed: bool = True) -> RefundDecision:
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


def _record(
    request: RefundRequest,
    *,
    state: object = RefundState.RECORDED,
    refund_id: RefundId | None = None,
) -> RefundRecord:
    return RefundRecord(
        refund_id or RefundId("refund-a"),
        request,
        state,  # type: ignore[arg-type]
        request.tenant_id,
        request.customer_id,
        request.order_id,
        request.amount,
        request.idempotency_key,
    )


def _negative_money(paise: int) -> Money:
    broken = object.__new__(Money)
    object.__setattr__(broken, "paise", paise)
    object.__setattr__(broken, "currency", "INR")
    return broken


def test_valid_tenant_identity() -> None:
    identity = TenantId("tenant-1")
    assert identity.value == "tenant-1"
    assert TenantId("café").value == "café"


def test_valid_customer_identity() -> None:
    assert CustomerId("customer-1").value == "customer-1"


def test_valid_order_identity() -> None:
    assert OrderId("order-1").value == "order-1"


def test_valid_refund_identity() -> None:
    assert RefundId("refund-1").value == "refund-1"


def test_valid_idempotency_key() -> None:
    assert IdempotencyKey("key-1").value == "key-1"
    assert IdempotencyKey("k" * 128).value == "k" * 128


@pytest.mark.parametrize(
    "identity_type",
    [TenantId, CustomerId, OrderId, RefundId, IdempotencyKey],
)
def test_blank_identity_rejected(identity_type: type[object]) -> None:
    with pytest.raises(RefundContractError) as raised:
        identity_type("")  # type: ignore[operator]
    assert raised.value.reason == "invalid_identity"


@pytest.mark.parametrize(
    "identity_type",
    [TenantId, CustomerId, OrderId, RefundId, IdempotencyKey],
)
@pytest.mark.parametrize("value", [" ", "\t", "\u00a0", " \t "])
def test_whitespace_only_identity_rejected(identity_type: type[object], value: str) -> None:
    with pytest.raises(RefundContractError) as raised:
        identity_type(value)  # type: ignore[operator]
    assert raised.value.reason == "invalid_identity"


def test_identity_boundaries_and_surrounding_whitespace() -> None:
    assert TenantId("t" * 64).value == "t" * 64
    assert IdempotencyKey("k" * 128).value == "k" * 128
    for identity_type, value in (
        (TenantId, " t"),
        (CustomerId, "c "),
        (OrderId, "\to"),
        (RefundId, "r\n"),
        (IdempotencyKey, " key"),
    ):
        with pytest.raises(RefundContractError) as raised:
            identity_type(value)  # type: ignore[operator]
        assert raised.value.reason == "invalid_identity"


def test_equal_identity_values_have_consistent_hashes() -> None:
    left = TenantId("tenant-hash")
    right = TenantId("tenant-hash")
    assert left == right
    assert hash(left) == hash(right)
    assert {left: "value"}[right] == "value"


@pytest.mark.parametrize(
    "identity_type",
    [TenantId, CustomerId, OrderId, RefundId, IdempotencyKey],
)
@pytest.mark.parametrize("value", [None, 1, b"tenant", True])
def test_invalid_identity_type_rejected(identity_type: type[object], value: object) -> None:
    with pytest.raises(RefundContractError) as raised:
        identity_type(value)  # type: ignore[operator]
    assert raised.value.reason == "invalid_identity"


@pytest.mark.parametrize(
    "identity_type",
    [TenantId, CustomerId, OrderId, RefundId, IdempotencyKey],
)
@pytest.mark.parametrize("value", ["bad\nid", "bad\x00id", "bad\x1fid", "bad\x7fid"])
def test_control_character_rejected(identity_type: type[object], value: str) -> None:
    with pytest.raises(RefundContractError) as raised:
        identity_type(value)  # type: ignore[operator]
    assert raised.value.reason == "invalid_identity"


def test_oversized_identity_rejected() -> None:
    with pytest.raises(RefundContractError) as party:
        TenantId("t" * 65)
    with pytest.raises(RefundContractError) as key:
        IdempotencyKey("k" * 129)
    assert party.value.reason == key.value.reason == "invalid_identity"
    assert len(TenantId("t" * 64).value) == 64


def test_malformed_unicode_rejected() -> None:
    with pytest.raises(RefundContractError) as raised:
        CustomerId("bad\ud800id")
    assert raised.value.reason == "invalid_identity"


def test_identity_types_remain_distinct() -> None:
    tenant, customer, order, key = _ids()
    values = [tenant, customer, order, key, RefundId("tenant-a")]
    assert len({type(item) for item in values}) == 5
    assert all(left != right for left in values for right in values if left is not right)
    mapping = {tenant: "tenant"}
    assert mapping[TenantId("tenant-a")] == "tenant"
    assert customer not in mapping
    with pytest.raises(RefundContractError) as raised:
        OrderSnapshot(customer, customer, order, OrderState.PLACED, Money(100), Money(0))  # type: ignore[arg-type]
    assert raised.value.reason == "invalid_order"


def test_valid_exact_monetary_value() -> None:
    assert money_from_inr_decimal(Decimal("1.00")) == Money(100)
    assert money_from_inr_decimal(Decimal("123.45")) == Money(12345)
    assert money_from_inr_decimal(Decimal("0.1")) == Money(10)


def test_zero_money_accepted() -> None:
    assert Money(0) == money_from_inr_decimal(Decimal("0.00"))
    assert Money(0).paise == 0


def test_negative_money_rejected() -> None:
    with pytest.raises(RefundContractError) as raised:
        Money(-1)
    assert raised.value.reason == "invalid_money"
    with pytest.raises(RefundContractError) as decimal_raised:
        money_from_inr_decimal(Decimal("-1.00"))
    assert decimal_raised.value.reason == "invalid_money"


def test_float_money_rejected() -> None:
    with pytest.raises(RefundContractError) as raised:
        Money(1.0)  # type: ignore[arg-type]
    assert raised.value.reason == "invalid_money"
    with pytest.raises(RefundContractError) as decimal_raised:
        money_from_inr_decimal(1.25)  # type: ignore[arg-type]
    assert decimal_raised.value.reason == "invalid_money"


def test_boolean_money_rejected() -> None:
    with pytest.raises(RefundContractError) as raised:
        Money(True)  # type: ignore[arg-type]
    assert raised.value.reason == "invalid_money"


def test_unsupported_currency_rejected() -> None:
    with pytest.raises(RefundContractError) as raised:
        Money(100, "USD")
    assert raised.value.reason == "unsupported_currency"


def test_monetary_upper_bound_enforced() -> None:
    assert Money(MAX_PAISE).paise == MAX_PAISE
    with pytest.raises(RefundContractError) as raised:
        Money(MAX_PAISE + 1)
    assert raised.value.reason == "invalid_money"
    with pytest.raises(RefundContractError) as decimal_raised:
        money_from_inr_decimal(Decimal("1000000.01"))
    assert decimal_raised.value.reason == "invalid_money"


def test_exact_monetary_equality() -> None:
    assert Money(12345) == Money(12345)
    assert Money(12345) != Money(12346)
    assert hash(Money(12345)) == hash(Money(12345))
    assert {Money(100): "one"}[money_from_inr_decimal(Decimal("1"))] == "one"


def test_exact_monetary_arithmetic() -> None:
    assert Money(1) + Money(2) == Money(3)
    assert Money(3) - Money(2) == Money(1)
    with pytest.raises(RefundContractError) as overflow:
        Money(MAX_PAISE) + Money(1)
    with pytest.raises(RefundContractError) as underflow:
        Money(0) - Money(1)
    assert overflow.value.reason == underflow.value.reason == "invalid_money"
    original_left, original_right = Money(1), Money(2)
    assert original_left + original_right == Money(3)
    assert original_left == Money(1)
    assert original_right == Money(2)
    assert Money.__add__(original_left, object()) is NotImplemented
    with pytest.raises(TypeError):
        original_left + 1  # type: ignore[operator]


def test_decimal_conversion_ignores_current_context() -> None:
    with localcontext() as context:
        context.prec = 2
        context.rounding = ROUND_DOWN
        assert money_from_inr_decimal(Decimal("123.45")) == Money(12_345)


def test_valid_order_snapshot() -> None:
    tenant, customer, order, _key = _ids()
    snapshot = _order(tenant, customer, order)
    assert snapshot.tenant_id == tenant
    assert snapshot.customer_id == customer
    assert snapshot.order_id == order
    assert snapshot.state is OrderState.PLACED
    assert snapshot.original_amount == Money(10_000)
    assert snapshot.refunded_amount == Money(1_000)


def test_refunded_amount_exceeds_original() -> None:
    tenant, customer, order, _key = _ids()
    with pytest.raises(RefundContractError) as raised:
        _order(tenant, customer, order, original=100, refunded=101)
    assert raised.value.reason == "amount_exceeds_original"
    assert _order(tenant, customer, order, original=100, refunded=100).refunded_amount.paise == 100


def test_invalid_nested_money_rejected_by_order_and_request() -> None:
    tenant, customer, order, key = _ids()
    invalid_amount = _negative_money(MAX_PAISE + 1)
    with pytest.raises(RefundContractError) as snapshot_error:
        OrderSnapshot(
            tenant,
            customer,
            order,
            OrderState.PLACED,
            invalid_amount,
            Money(0),
        )
    with pytest.raises(RefundContractError) as request_error:
        RefundRequest(tenant, customer, order, invalid_amount, key)
    assert snapshot_error.value.reason == request_error.value.reason == "invalid_money"


def test_invalid_order_state() -> None:
    tenant, customer, order, _key = _ids()
    with pytest.raises(RefundContractError) as raised:
        _order(tenant, customer, order, state="placed")
    assert raised.value.reason == "invalid_state"


def test_valid_refund_request() -> None:
    tenant, customer, order, key = _ids()
    request = _request(tenant, customer, order, key)
    assert request.amount == Money(500)
    assert request.idempotency_key == key


def test_zero_refund_request_rejected() -> None:
    tenant, customer, order, key = _ids()
    with pytest.raises(RefundContractError) as raised:
        _request(tenant, customer, order, key, paise=0)
    assert raised.value.reason == "amount_not_positive"


def test_negative_refund_request_rejected() -> None:
    tenant, customer, order, key = _ids()
    with pytest.raises(RefundContractError) as raised:
        RefundRequest(tenant, customer, order, _negative_money(-1), key)
    assert raised.value.reason == "amount_not_positive"


def test_invalid_request_identity() -> None:
    tenant, customer, order, key = _ids()
    with pytest.raises(RefundContractError) as raised:
        RefundRequest(tenant, customer, order, Money(100), "idem-a")  # type: ignore[arg-type]
    assert raised.value.reason == "invalid_request"


def test_cross_tenant_mismatch() -> None:
    tenant, customer, order, key = _ids()
    other = TenantId("tenant-b")
    snapshot = _order(tenant, customer, order)
    request = _request(other, customer, order, key)
    with pytest.raises(RefundContractError) as context_raised:
        validate_context_order(TrustedContext(other, customer), snapshot)
    with pytest.raises(RefundContractError) as request_raised:
        validate_request_order(request, snapshot)
    assert context_raised.value.reason == request_raised.value.reason == "identity_mismatch"


@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("tenant_id", TenantId("tenant-other")),
        ("customer_id", CustomerId("customer-other")),
        ("order_id", OrderId("order-other")),
        ("amount", Money(501)),
        ("idempotency_key", IdempotencyKey("idem-other")),
    ],
)
def test_decision_rejects_each_request_echo_mismatch(field: str, replacement: object) -> None:
    decision = _decision(_request(*_ids()))
    with pytest.raises(RefundContractError) as raised:
        replace(decision, **{field: replacement})
    assert raised.value.reason == "identity_mismatch"


@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("tenant_id", TenantId("tenant-other")),
        ("customer_id", CustomerId("customer-other")),
        ("order_id", OrderId("order-other")),
        ("amount", Money(501)),
        ("idempotency_key", IdempotencyKey("idem-other")),
    ],
)
def test_record_rejects_each_request_echo_mismatch(field: str, replacement: object) -> None:
    record = _record(_request(*_ids()))
    with pytest.raises(RefundContractError) as raised:
        replace(record, **{field: replacement})
    assert raised.value.reason == "identity_mismatch"


def test_cross_customer_mismatch() -> None:
    tenant, customer, order, key = _ids()
    other = CustomerId("customer-b")
    snapshot = _order(tenant, customer, order)
    with pytest.raises(RefundContractError) as raised:
        validate_request_order(_request(tenant, other, order, key), snapshot)
    assert raised.value.reason == "identity_mismatch"


def test_trusted_context_customer_mismatch() -> None:
    tenant, customer, order, _key = _ids()
    snapshot = _order(tenant, customer, order)
    with pytest.raises(RefundContractError) as raised:
        validate_context_order(TrustedContext(tenant, CustomerId("customer-b")), snapshot)
    assert raised.value.reason == "identity_mismatch"


def test_cross_order_mismatch() -> None:
    tenant, customer, order, key = _ids()
    snapshot = _order(tenant, customer, order)
    with pytest.raises(RefundContractError) as raised:
        validate_request_order(_request(tenant, customer, OrderId("order-b"), key), snapshot)
    assert raised.value.reason == "identity_mismatch"


def test_valid_allowed_decision() -> None:
    request = _request(*_ids())
    decision = _decision(request, allowed=True)
    assert decision.outcome is DecisionOutcome.ALLOWED
    assert decision.reason is DecisionReason.APPROVED
    assert decision.request == request
    assert not hasattr(decision, "state")


def test_valid_denied_decision() -> None:
    request = _request(*_ids())
    decision = _decision(request, allowed=False)
    assert decision.outcome is DecisionOutcome.DENIED
    assert decision.reason is DecisionReason.DENIED


def test_inconsistent_decision_rejected() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as allowed:
        RefundDecision(
            request,
            DecisionOutcome.ALLOWED,
            DecisionReason.DENIED,
            request.tenant_id,
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    with pytest.raises(RefundContractError) as denied:
        RefundDecision(
            request,
            DecisionOutcome.DENIED,
            DecisionReason.APPROVED,
            request.tenant_id,
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    assert allowed.value.reason == denied.value.reason == "inconsistent_decision"


def test_unknown_reason_code_rejected() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as raised:
        RefundDecision(
            request,
            DecisionOutcome.ALLOWED,
            "approved",  # type: ignore[arg-type]
            request.tenant_id,
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    assert raised.value.reason == "unknown_reason"


def test_valid_refund_record() -> None:
    request = _request(*_ids())
    record = _record(request, state=RefundState.EXECUTED)
    assert record.state is RefundState.EXECUTED
    assert record.request == request
    assert not hasattr(record, "outcome")


def test_invalid_refund_state_rejected() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as raised:
        _record(request, state="executed")
    assert raised.value.reason == "invalid_state"


def test_record_request_mismatch_rejected() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as raised:
        RefundRecord(
            RefundId("refund-a"),
            request,
            RefundState.RECORDED,
            TenantId("tenant-b"),
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    assert raised.value.reason == "identity_mismatch"


def test_record_amount_mismatch_rejected() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as raised:
        RefundRecord(
            RefundId("refund-a"),
            request,
            RefundState.RECORDED,
            request.tenant_id,
            request.customer_id,
            request.order_id,
            Money(request.amount.paise + 1),
            request.idempotency_key,
        )
    assert raised.value.reason == "identity_mismatch"


def test_contract_immutability() -> None:
    tenant, customer, order, key = _ids()
    request = _request(tenant, customer, order, key)
    money = Money(100)
    decision = _decision(request)
    record = _record(request)
    snapshot = _order(tenant, customer, order)
    assignments = (
        (tenant, "value", "changed"),
        (customer, "value", "changed"),
        (money, "paise", 0),
        (request, "amount", Money(1)),
        (decision, "outcome", DecisionOutcome.DENIED),
        (record, "state", RefundState.EXECUTED),
        (snapshot, "state", OrderState.CANCELLED),
    )
    for sample, field_name, new_value in assignments:
        with pytest.raises(FrozenInstanceError):
            setattr(sample, field_name, new_value)


def test_sanitized_validation_errors() -> None:
    with pytest.raises(RefundContractError) as raised:
        TenantId(f"{LEAK}\nsecret")
    text = str(raised.value)
    assert text == "Invalid refund identity."
    assert LEAK not in text
    assert raised.value.reason == "invalid_identity"
    with pytest.raises(RefundContractError) as money_raised:
        Money(f"{LEAK}")  # type: ignore[arg-type]
    assert LEAK not in str(money_raised.value)
    assert money_raised.value.reason == "invalid_money"
    assert all(LEAK not in repr(argument) for argument in raised.value.args)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_contract_repr_redacts_sensitive_values() -> None:
    tenant = TenantId(LEAK)
    customer = CustomerId(LEAK)
    order = OrderId(LEAK)
    key = IdempotencyKey(LEAK)
    request = _request(tenant, customer, order, key, paise=12345)
    rendered = repr(
        SyntheticRefundCase(
            TrustedContext(tenant, customer),
            _order(tenant, customer, order),
            request,
            _decision(request),
            _record(request),
        )
    )
    assert LEAK not in rendered
    assert "12345" not in rendered


def test_each_public_contract_repr_redacts_values() -> None:
    tenant = TenantId("SECRET-TENANT")
    customer = CustomerId("SECRET-CUSTOMER")
    order = OrderId("SECRET-ORDER")
    refund_id = RefundId("SECRET-REFUND")
    key = IdempotencyKey("SECRET-IDEMPOTENCY")
    amount = Money(9_876_543)
    context = TrustedContext(tenant, customer)
    snapshot = OrderSnapshot(
        tenant, customer, order, OrderState.PLACED, Money(10_000_000), Money(0)
    )
    request = RefundRequest(tenant, customer, order, amount, key)
    decision = _decision(request)
    record = _record(request, refund_id=refund_id)
    case = SyntheticRefundCase(context, snapshot, request, decision, record)
    sensitive_values = (
        "SECRET-TENANT",
        "SECRET-CUSTOMER",
        "SECRET-ORDER",
        "SECRET-REFUND",
        "SECRET-IDEMPOTENCY",
        "9876543",
    )
    for contract in (
        tenant,
        customer,
        order,
        refund_id,
        key,
        amount,
        context,
        snapshot,
        request,
        decision,
        record,
        case,
    ):
        rendered = repr(contract)
        assert all(value not in rendered for value in sensitive_values)


def test_contract_construction_performs_no_external_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def reject_io(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("contract construction attempted external I/O")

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

    tenant, customer, order, key = _ids()
    request = _request(tenant, customer, order, key)
    with pytest.raises(RefundContractError):
        TenantId("")
    OrderSnapshot(tenant, customer, order, OrderState.PLACED, Money(1000), Money(0))
    RefundDecision(
        request,
        DecisionOutcome.ALLOWED,
        DecisionReason.APPROVED,
        tenant,
        customer,
        order,
        request.amount,
        key,
    )
    RefundRecord(
        RefundId("refund-a"),
        request,
        RefundState.RECORDED,
        tenant,
        customer,
        order,
        request.amount,
        key,
    )


def test_complete_valid_synthetic_object_graph() -> None:
    tenant, customer, order, key = _ids()
    context = TrustedContext(tenant, customer)
    snapshot = _order(tenant, customer, order, original=10_000, refunded=0)
    request = _request(tenant, customer, order, key, paise=2_500)
    decision = _decision(request, allowed=True)
    record = _record(request, state=RefundState.RECORDED)
    case = SyntheticRefundCase(context, snapshot, request, decision, record)
    assert case.decision.outcome is DecisionOutcome.ALLOWED
    assert case.record.state is RefundState.RECORDED
    validate_context_order(case.context, case.order)
    validate_request_order(case.request, case.order)


def test_allowed_decision_is_not_an_execution_record() -> None:
    tenant, customer, order, key = _ids()
    request = _request(tenant, customer, order, key)
    case = SyntheticRefundCase(
        TrustedContext(tenant, customer),
        _order(tenant, customer, order),
        request,
        _decision(request, allowed=True),
        _record(request, state=RefundState.RECORDED),
    )
    assert case.decision.outcome is DecisionOutcome.ALLOWED
    assert case.record.state is RefundState.RECORDED


def test_request_amount_is_not_an_eligibility_rule() -> None:
    tenant, customer, order, key = _ids()
    snapshot = _order(tenant, customer, order, original=100, refunded=100)
    request = _request(tenant, customer, order, key, paise=500)
    validate_request_order(request, snapshot)
    assert request.amount.paise > snapshot.original_amount.paise


def test_identity_values_are_not_normalized() -> None:
    composed = "é"
    decomposed = "e\u0301"
    assert TenantId(composed).value == composed
    assert TenantId(decomposed).value == decomposed
    assert TenantId(composed) != TenantId(decomposed)


def test_excess_precision_and_nonfinite_amounts_rejected() -> None:
    for value in (Decimal("1.001"), Decimal("1.230"), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(RefundContractError) as raised:
            money_from_inr_decimal(value)
        assert raised.value.reason == "invalid_money"
        assert "1.001" not in str(raised.value)


def test_extreme_zero_decimal_exponent_does_not_allocate_large_integer() -> None:
    value = Decimal((0, (0,), 999_999_999))
    tracemalloc.start()
    try:
        assert money_from_inr_decimal(value) == Money(0)
        with pytest.raises(RefundContractError):
            money_from_inr_decimal(Decimal((0, (1,), 999_999_999)))
        with pytest.raises(RefundContractError):
            money_from_inr_decimal(Decimal((0, (1,), -999_999_999)))
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1_000_000


def test_malformed_unicode_error_does_not_retain_rejected_value() -> None:
    rejected = "SECRET-IDENTITY-\ud800"
    with pytest.raises(RefundContractError) as raised:
        TenantId(rejected)
    assert raised.value.__context__ is None
    assert raised.value.__cause__ is None
    assert rejected not in repr(raised.value.__context__)


def test_invalid_request_echo_type_is_rejected_before_equality() -> None:
    request = _request(*_ids())
    marker = "SECRET-EQUALITY-DIAGNOSTIC"

    class ExplosiveIdentity:
        def __eq__(self, _other: object) -> bool:
            raise RuntimeError(marker)

    with pytest.raises(RefundContractError) as raised:
        RefundDecision(
            request,
            DecisionOutcome.DENIED,
            DecisionReason.DENIED,
            ExplosiveIdentity(),  # type: ignore[arg-type]
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    assert marker not in str(raised.value)


def test_decision_echo_must_match_request() -> None:
    request = _request(*_ids())
    with pytest.raises(RefundContractError) as raised:
        RefundDecision(
            request,
            DecisionOutcome.DENIED,
            DecisionReason.DENIED,
            request.tenant_id,
            request.customer_id,
            request.order_id,
            Money(100),
            request.idempotency_key,
        )
    assert raised.value.reason == "identity_mismatch"
    with pytest.raises(RefundContractError) as identity_raised:
        RefundDecision(
            request,
            DecisionOutcome.DENIED,
            DecisionReason.DENIED,
            TenantId("tenant-b"),
            request.customer_id,
            request.order_id,
            request.amount,
            request.idempotency_key,
        )
    assert identity_raised.value.reason == "identity_mismatch"


def test_string_and_integer_subclasses_rejected() -> None:
    class Named(str):
        pass

    class Paid(int):
        pass

    with pytest.raises(RefundContractError) as identity:
        OrderId(Named("order-1"))
    with pytest.raises(RefundContractError) as money:
        Money(Paid(100))
    assert identity.value.reason == "invalid_identity"
    assert money.value.reason == "invalid_money"


def test_format_and_noncharacter_identities_rejected() -> None:
    for value in ("bad\u0085id", "bad\u200bid", "bad\ufdd0id"):
        with pytest.raises(RefundContractError) as raised:
            RefundId(value)
        assert raised.value.reason == "invalid_identity"
        assert value not in str(raised.value)


def test_gateway_attempt_cost_is_not_refund_money() -> None:
    tenant, customer, order, key = _ids()
    with pytest.raises(RefundContractError) as raised:
        RefundRequest(tenant, customer, order, AttemptCost(100), key)  # type: ignore[arg-type]
    assert raised.value.reason == "invalid_money"


def test_graph_rejects_a_structurally_valid_but_unrelated_order() -> None:
    tenant, customer, order, key = _ids()
    request = _request(tenant, customer, order, key)
    other = _order(TenantId("tenant-b"), CustomerId("customer-b"), OrderId("order-b"))
    with pytest.raises(RefundContractError) as raised:
        SyntheticRefundCase(
            TrustedContext(tenant, customer),
            other,
            request,
            _decision(request),
            _record(request),
        )
    assert raised.value.reason == "identity_mismatch"
