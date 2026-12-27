"""Synthetic refund application contracts.

Importing this package does not authenticate a caller, execute a refund, or
contact a provider, repository, or network.
"""

from agents.refund.contracts import (
    IDEMPOTENCY_KEY_MAX_LENGTH,
    IDEMPOTENCY_KEY_MAX_UTF8_BYTES,
    PARTY_IDENTITY_MAX_LENGTH,
    PARTY_IDENTITY_MAX_UTF8_BYTES,
    CustomerId,
    DecisionOutcome,
    DecisionReason,
    IdempotencyKey,
    OrderId,
    OrderSnapshot,
    OrderState,
    RefundDecision,
    RefundId,
    RefundRecord,
    RefundRequest,
    RefundState,
    SyntheticRefundCase,
    TenantId,
    TrustedContext,
    validate_context_order,
    validate_request_order,
)
from agents.refund.eligibility import evaluate_refund_eligibility
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.money import (
    CURRENCY_INR,
    MAX_PAISE,
    PAISE_PER_INR,
    Money,
    RefundContractError,
    money_from_inr_decimal,
)
from agents.refund.repository import (
    MAX_ORDER_SNAPSHOTS,
    OrderRepositoryError,
    SyntheticOrderRepository,
)
from agents.refund.tools import (
    OrderSummary,
    RefundToolResult,
    ToolCode,
    ToolStatus,
    check_refund_eligibility_tool,
    lookup_order_tool,
)

__all__ = [
    "CURRENCY_INR",
    "CustomerId",
    "DecisionOutcome",
    "DecisionReason",
    "IDEMPOTENCY_KEY_MAX_LENGTH",
    "IDEMPOTENCY_KEY_MAX_UTF8_BYTES",
    "IdempotencyKey",
    "MAX_ORDER_SNAPSHOTS",
    "MAX_PAISE",
    "Money",
    "OrderId",
    "OrderRepositoryError",
    "OrderSnapshot",
    "OrderState",
    "OrderSummary",
    "PAISE_PER_INR",
    "PARTY_IDENTITY_MAX_LENGTH",
    "PARTY_IDENTITY_MAX_UTF8_BYTES",
    "RefundContractError",
    "RefundDecision",
    "RefundId",
    "RefundRecord",
    "RefundRequest",
    "RefundState",
    "RefundToolResult",
    "SyntheticOrderRepository",
    "SyntheticRefundCase",
    "TenantId",
    "ToolCode",
    "ToolStatus",
    "TrustedContext",
    "build_synthetic_order_fixtures",
    "check_refund_eligibility_tool",
    "evaluate_refund_eligibility",
    "lookup_order_tool",
    "money_from_inr_decimal",
    "validate_context_order",
    "validate_request_order",
]
