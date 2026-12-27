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
from agents.refund.evaluation import build_refund_evaluation_dataset
from agents.refund.execution import (
    MAX_REFUND_RECORDS,
    ExecutionFailureCode,
    RefundExecutionEngine,
    RefundExecutionResult,
    RefundExecutionStatus,
    RefundExecutionView,
    RefundInfrastructureError,
)
from agents.refund.fixtures import build_synthetic_order_fixtures
from agents.refund.gateway import (
    REFUND_PROMPT,
    REFUND_TOOLS,
    RefundGatewayError,
    RefundGatewayExecutor,
    RefundGatewayRequest,
    RefundGatewayResult,
    register_refund_prompt,
)
from agents.refund.idempotency import (
    MAX_IDEMPOTENCY_RECORDS,
    IdempotencyCapacityError,
    IdempotencyOutcome,
    RefundIdempotencyStore,
)
from agents.refund.money import (
    CURRENCY_INR,
    MAX_PAISE,
    PAISE_PER_INR,
    Money,
    RefundContractError,
    money_from_inr_decimal,
)
from agents.refund.orchestrator import RefundOrchestrator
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
    "ExecutionFailureCode",
    "IDEMPOTENCY_KEY_MAX_LENGTH",
    "IDEMPOTENCY_KEY_MAX_UTF8_BYTES",
    "MAX_IDEMPOTENCY_RECORDS",
    "IdempotencyKey",
    "IdempotencyCapacityError",
    "IdempotencyOutcome",
    "MAX_ORDER_SNAPSHOTS",
    "MAX_PAISE",
    "MAX_REFUND_RECORDS",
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
    "RefundExecutionEngine",
    "RefundExecutionResult",
    "RefundExecutionStatus",
    "RefundExecutionView",
    "RefundInfrastructureError",
    "RefundIdempotencyStore",
    "RefundOrchestrator",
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
    "REFUND_PROMPT",
    "REFUND_TOOLS",
    "RefundGatewayError",
    "RefundGatewayExecutor",
    "RefundGatewayRequest",
    "RefundGatewayResult",
    "register_refund_prompt",
    "build_refund_evaluation_dataset",
    "money_from_inr_decimal",
    "validate_context_order",
    "validate_request_order",
]
