"""Bounded, read-only in-memory storage for synthetic order snapshots."""

from __future__ import annotations

from types import MappingProxyType

from agents.refund.contracts import (
    CustomerId,
    OrderId,
    OrderSnapshot,
    TenantId,
    TrustedContext,
)
from agents.refund.money import Money, RefundContractError

MAX_ORDER_SNAPSHOTS = 256

_REPOSITORY_MESSAGES = MappingProxyType(
    {
        "invalid_collection": "Order repository input must be a list or tuple.",
        "capacity_exceeded": "Order repository capacity exceeded.",
        "invalid_order": "Invalid order snapshot supplied to repository.",
        "duplicate_order": "Duplicate tenant/order identity.",
    }
)


class OrderRepositoryError(ValueError):
    """Fixed, sanitized errors raised while constructing the repository."""

    def __init__(self, reason: str) -> None:
        self.reason = (
            reason if type(reason) is str and reason in _REPOSITORY_MESSAGES else "invalid_order"
        )
        super().__init__(_REPOSITORY_MESSAGES[self.reason])


def _copy_order_snapshot(order: OrderSnapshot) -> OrderSnapshot:
    return OrderSnapshot(
        TenantId(order.tenant_id.value),
        CustomerId(order.customer_id.value),
        OrderId(order.order_id.value),
        order.state,
        Money(order.original_amount.paise),
        Money(order.refunded_amount.paise),
    )


class SyntheticOrderRepository:
    """Instance-local order index capped at 256 snapshots, with no write methods.

    Inputs are restricted to concrete lists and tuples so construction never
    consumes an arbitrary or unbounded iterator. Lookups hide missing and
    unauthorized records behind the same ``None`` result.
    """

    __slots__ = ("_orders",)

    def __init__(self, orders: tuple[OrderSnapshot, ...] | list[OrderSnapshot] = ()) -> None:
        if type(orders) not in (tuple, list):
            raise OrderRepositoryError("invalid_collection")
        if len(orders) > MAX_ORDER_SNAPSHOTS:
            raise OrderRepositoryError("capacity_exceeded")

        indexed: dict[tuple[TenantId, OrderId], OrderSnapshot] = {}
        for order in orders:
            if type(order) is not OrderSnapshot:
                raise OrderRepositoryError("invalid_order")
            order.__post_init__()
            stored = _copy_order_snapshot(order)
            key = (stored.tenant_id, stored.order_id)
            if key in indexed:
                raise OrderRepositoryError("duplicate_order")
            indexed[key] = stored

        object.__setattr__(self, "_orders", MappingProxyType(indexed))

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("SyntheticOrderRepository is read-only.")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("SyntheticOrderRepository is read-only.")

    def lookup_order(self, context: TrustedContext, order_id: OrderId) -> OrderSnapshot | None:
        """Return an order only when both tenant and customer ownership match."""
        if type(context) is not TrustedContext:
            raise RefundContractError("invalid_contract")
        if type(order_id) is not OrderId:
            raise RefundContractError("invalid_identity")
        context.__post_init__()
        order_id.__post_init__()

        order = self._orders.get((context.tenant_id, order_id))
        if order is None or order.customer_id != context.customer_id:
            return None
        return _copy_order_snapshot(order)
