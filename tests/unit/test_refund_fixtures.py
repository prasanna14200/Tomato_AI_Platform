"""Deterministic synthetic order fixture coverage."""

from dataclasses import FrozenInstanceError

from agents.refund.contracts import OrderSnapshot, OrderState
from agents.refund.fixtures import build_synthetic_order_fixtures


def test_fixture_generation_is_deterministic() -> None:
    first = build_synthetic_order_fixtures()
    second = build_synthetic_order_fixtures()
    assert first == second
    assert tuple(order.order_id.value for order in first) == tuple(
        order.order_id.value for order in second
    )


def test_fixture_construction_returns_independent_contracts() -> None:
    first = build_synthetic_order_fixtures()
    second = build_synthetic_order_fixtures()
    assert first is not second
    assert all(left is not right for left, right in zip(first, second, strict=True))
    try:
        first[0].state = OrderState.CANCELLED  # type: ignore[misc]
    except FrozenInstanceError:
        pass
    else:
        raise AssertionError("fixture snapshot was mutable")
    assert second[0].state is OrderState.FULFILLED


def test_all_fixtures_are_valid_order_snapshots() -> None:
    fixtures = build_synthetic_order_fixtures()
    assert all(type(item) is OrderSnapshot for item in fixtures)
    for item in fixtures:
        item.__post_init__()


def test_fixtures_represent_required_order_states() -> None:
    fixtures = build_synthetic_order_fixtures()
    assert {item.state for item in fixtures} == {
        OrderState.FULFILLED,
        OrderState.PLACED,
        OrderState.CANCELLED,
    }


def test_fixtures_represent_partial_and_fully_refunded_orders() -> None:
    fixtures = build_synthetic_order_fixtures()
    assert any(
        item.refunded_amount.paise > 0 and item.refunded_amount.paise < item.original_amount.paise
        for item in fixtures
    )
    assert any(item.refunded_amount.paise == item.original_amount.paise for item in fixtures)


def test_fixtures_cover_tenants_customers_and_repeated_order_ids() -> None:
    fixtures = build_synthetic_order_fixtures()
    shared = [item for item in fixtures if item.order_id.value == "order-shared"]
    assert len({item.tenant_id for item in fixtures}) > 1
    assert (
        len({item.customer_id for item in fixtures if item.tenant_id == fixtures[0].tenant_id}) > 1
    )
    assert len(shared) == 2
    assert shared[0].tenant_id != shared[1].tenant_id
