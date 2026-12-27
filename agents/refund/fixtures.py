"""Deterministic synthetic order fixtures; each call returns fresh contracts."""

from agents.refund.contracts import CustomerId, OrderId, OrderSnapshot, OrderState, TenantId
from agents.refund.money import Money


def build_synthetic_order_fixtures() -> tuple[OrderSnapshot, ...]:
    """Build small, immutable fixtures using synthetic identities and INR paise."""
    return (
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-eligible"),
            OrderState.FULFILLED,
            Money(10_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-partial"),
            OrderState.FULFILLED,
            Money(10_000),
            Money(2_500),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-fully-refunded"),
            OrderState.FULFILLED,
            Money(10_000),
            Money(10_000),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-placed"),
            OrderState.PLACED,
            Money(5_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-cancelled"),
            OrderState.CANCELLED,
            Money(3_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-b"),
            OrderId("order-other-customer"),
            OrderState.FULFILLED,
            Money(4_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-b"),
            CustomerId("customer-c"),
            OrderId("order-other-tenant"),
            OrderState.FULFILLED,
            Money(5_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-a"),
            CustomerId("customer-a"),
            OrderId("order-shared"),
            OrderState.FULFILLED,
            Money(7_000),
            Money(0),
        ),
        OrderSnapshot(
            TenantId("tenant-b"),
            CustomerId("customer-c"),
            OrderId("order-shared"),
            OrderState.FULFILLED,
            Money(8_000),
            Money(0),
        ),
    )
