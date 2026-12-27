"""Fixed diagnostics for pure evaluation contracts."""

from typing import Literal

EvaluationErrorReason = Literal[
    "invalid_identity",
    "invalid_case",
    "invalid_evaluator",
    "invalid_expectation",
    "invalid_dataset",
    "invalid_digest",
    "invalid_run",
    "invalid_evidence",
    "invalid_metrics",
    "invalid_result",
    "resource_limit",
]


class EvaluationContractError(ValueError):
    """Never include caller content in an exception message or representation."""

    def __init__(self, reason: EvaluationErrorReason) -> None:
        if type(reason) is not str or reason not in {
            "invalid_identity",
            "invalid_case",
            "invalid_evaluator",
            "invalid_expectation",
            "invalid_dataset",
            "invalid_digest",
            "invalid_run",
            "invalid_evidence",
            "invalid_metrics",
            "invalid_result",
            "resource_limit",
        }:
            reason = "invalid_result"
        self.reason = reason
        super().__init__("Invalid evaluation contract.")
