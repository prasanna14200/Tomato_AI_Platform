"""Bounded tenant/customer-aware repository tests."""

from dataclasses import FrozenInstanceError

import pytest

from agents.refund.contracts import (
    CustomerId,
    Money,
    OrderId,
    OrderSnapshot,
    OrderState,
    TenantId,
    TrustedContext,
)
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.money import RefundContractError
from agents.refund.repository import (
    MAX_ORDER_SNAPSHOTS,
    OrderRepositoryError,
    SyntheticOrderRepository,
)


def _order(
    tenant: str = "tenant-test",
    customer: str = "customer-test",
    order: str = "order-test",
) -> OrderSnapshot:
    return OrderSnapshot(
        TenantId(tenant),
        CustomerId(customer),
        OrderId(order),
        OrderState.FULFILLED,
        Money(1_000),
        Money(0),
    )


def test_valid_order_retrieval_requires_matching_tenant_and_customer() -> None:
    order = _order()
    repository = SyntheticOrderRepository((order,))
    assert (
        repository.lookup_order(TrustedContext(order.tenant_id, order.customer_id), order.order_id)
        == order
    )


def test_missing_order_returns_none() -> None:
    order = _order()
    repository = SyntheticOrderRepository((order,))
    assert (
        repository.lookup_order(
            TrustedContext(order.tenant_id, order.customer_id), OrderId("missing-order")
        )
        is None
    )


def test_cross_tenant_lookup_is_denied() -> None:
    order = _order()
    repository = SyntheticOrderRepository((order,))
    assert (
        repository.lookup_order(
            TrustedContext(TenantId("tenant-other"), order.customer_id), order.order_id
        )
        is None
    )


def test_cross_customer_lookup_is_denied() -> None:
    order = _order()
    repository = SyntheticOrderRepository((order,))
    assert (
        repository.lookup_order(
            TrustedContext(order.tenant_id, CustomerId("customer-other")), order.order_id
        )
        is None
    )


def test_missing_and_unauthorized_lookups_have_equivalent_public_outcomes() -> None:
    order = _order()
    repository = SyntheticOrderRepository((order,))
    missing = repository.lookup_order(
        TrustedContext(order.tenant_id, order.customer_id), OrderId("missing-order")
    )
    unauthorized = repository.lookup_order(
        TrustedContext(order.tenant_id, CustomerId("customer-other")), order.order_id
    )
    assert missing is None
    assert unauthorized is None
    assert missing == unauthorized


def test_same_order_id_is_isolated_between_tenants() -> None:
    first = _order("tenant-a", "customer-a", "shared-order")
    second = _order("tenant-b", "customer-b", "shared-order")
    repository = SyntheticOrderRepository((first, second))
    assert (
        repository.lookup_order(TrustedContext(first.tenant_id, first.customer_id), first.order_id)
        == first
    )
    assert (
        repository.lookup_order(
            TrustedContext(second.tenant_id, second.customer_id), second.order_id
        )
        == second
    )


def test_duplicate_tenant_order_identity_is_rejected() -> None:
    first = _order()
    duplicate = _order()
    with pytest.raises(OrderRepositoryError) as raised:
        SyntheticOrderRepository((first, duplicate))
    assert raised.value.reason == "duplicate_order"


def test_invalid_nested_order_is_rejected() -> None:
    invalid = _order()
    object.__setattr__(invalid.tenant_id, "value", "invalid\nidentity")
    with pytest.raises(RefundContractError) as raised:
        SyntheticOrderRepository((invalid,))
    assert raised.value.reason == "invalid_identity"


def test_repository_capacity_and_arbitrary_iterators_are_bounded() -> None:
    orders = tuple(_order(order=f"order-{index}") for index in range(MAX_ORDER_SNAPSHOTS + 1))
    with pytest.raises(OrderRepositoryError) as raised:
        SyntheticOrderRepository(orders)
    assert raised.value.reason == "capacity_exceeded"

    consumed = False

    def endless_orders():
        nonlocal consumed
        consumed = True
        while True:
            yield _order(order="generated-order")

    with pytest.raises(OrderRepositoryError) as iterator_error:
        SyntheticOrderRepository(endless_orders())
    assert iterator_error.value.reason == "invalid_collection"
    assert not consumed


def test_caller_mutation_cannot_change_repository_contents() -> None:
    original = _order()
    expected = _order()
    supplied = [original]
    repository = SyntheticOrderRepository(supplied)
    supplied.append(_order(order="caller-added-order"))

    context = TrustedContext(TenantId("tenant-test"), CustomerId("customer-test"))
    order_id = OrderId("order-test")
    object.__setattr__(original.tenant_id, "value", "caller-mutated-tenant")
    assert repository.lookup_order(context, order_id) == expected
    assert repository.lookup_order(context, OrderId("caller-added-order")) is None
    retrieved = repository.lookup_order(context, order_id)
    assert retrieved is not None
    object.__setattr__(retrieved.customer_id, "value", "caller-mutated-customer")
    retrieved_again = repository.lookup_order(context, order_id)
    assert retrieved_again is not None
    assert retrieved_again.customer_id == CustomerId("customer-test")
    with pytest.raises(FrozenInstanceError):
        retrieved_again.state = OrderState.CANCELLED  # type: ignore[union-attr,misc]
    with pytest.raises(TypeError):
        repository._orders[(original.tenant_id, OrderId("injected"))] = original
    with pytest.raises(AttributeError):
        del repository._orders


def test_repository_is_instance_local() -> None:
    order = _order()
    first = SyntheticOrderRepository((order,))
    second = SyntheticOrderRepository()
    context = TrustedContext(order.tenant_id, order.customer_id)
    assert first.lookup_order(context, order.order_id) == order
    assert second.lookup_order(context, order.order_id) is None


def test_repository_accepts_all_synthetic_fixtures_within_capacity() -> None:
    fixtures = build_synthetic_order_fixtures()
    repository = SyntheticOrderRepository(fixtures)
    assert len(fixtures) <= MAX_ORDER_SNAPSHOTS
    assert all(
        repository.lookup_order(TrustedContext(item.tenant_id, item.customer_id), item.order_id)
        == item
        for item in fixtures
    )
