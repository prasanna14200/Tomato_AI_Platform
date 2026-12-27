"""Deterministic orchestration boundary for synthetic refund execution."""

from agents.refund.contracts import RefundRequest, TrustedContext
from agents.refund.execution import RefundExecutionEngine, RefundExecutionResult
from agents.refund.money import RefundContractError


class RefundOrchestrator:
    """Validate boundary contracts and delegate all policy to the engine."""

    def __init__(self, execution: RefundExecutionEngine) -> None:
        if type(execution) is not RefundExecutionEngine:
            raise ValueError("Invalid refund execution engine.")
        self._execution = execution

    def execute(
        self,
        context: TrustedContext,
        request: RefundRequest,
    ) -> RefundExecutionResult:
        if type(context) is not TrustedContext or type(request) is not RefundRequest:
            raise RefundContractError("invalid_contract")
        context.__post_init__()
        request.__post_init__()
        return self._execution.execute(context, request)
