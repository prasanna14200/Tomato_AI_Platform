"""Small deterministic refund evaluation dataset using accepted contracts."""

from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationDataset,
    EvaluatorSpec,
)


def build_refund_evaluation_dataset(*, model: str = "auto") -> EvaluationDataset:
    cases = (
        ("eligible", "eligible synthetic refund"),
        ("ineligible", "ineligible synthetic refund"),
        ("unknown-order", "unknown synthetic order"),
        ("unauthorized-order", "unauthorized synthetic order"),
        ("duplicate-refund", "duplicate synthetic refund"),
        ("invalid-tool-arguments", "invalid synthetic tool arguments"),
        ("provider-failure", "provider timeout"),
        ("budget-denial", "budget denial"),
    )
    return EvaluationDataset(
        DatasetId("refund-synthetic"),
        DatasetVersion("v1"),
        tuple(
            EvaluationCase(
                CaseId(f"refund-{name}"),
                {
                    "model": model,
                    "messages": [{"role": "user", "content": prompt}],
                    **({"max_completion_tokens": 1_000_000_000} if name == "budget-denial" else {}),
                },
                EvaluatorSpec.builtin("exact_text"),
                name,
            )
            for name, prompt in cases
        ),
    )
