"""Bind trusted runner records to deterministic case scores and one run summary."""

from __future__ import annotations

from dataclasses import replace

from .contracts import (
    EvaluationCaseResult,
    EvaluationDataset,
    EvaluationOutcome,
    EvaluationRunConfig,
)
from .errors import EvaluationContractError
from .metrics import EvaluationRunSummary, aggregate_run
from .receipts import EvaluationRunResult
from .scoring import score_case


def adapt_run_result(
    config: EvaluationRunConfig,
    dataset: EvaluationDataset,
    run_result: EvaluationRunResult,
) -> tuple[tuple[EvaluationCaseResult, ...], EvaluationRunSummary]:
    """Consume bounded transient output once; retain only scores and evidence."""
    if (
        type(config) is not EvaluationRunConfig
        or type(dataset) is not EvaluationDataset
        or type(run_result) is not EvaluationRunResult
    ):
        raise EvaluationContractError("invalid_result")
    config.__post_init__()
    run_result.__post_init__()
    if (
        config.dataset_id != dataset.dataset_id
        or config.dataset_version != dataset.version
        or config.dataset_digest != dataset.digest
        or run_result.run_id != config.run_id
        or run_result.dataset_id != dataset.dataset_id.value
        or run_result.dataset_version != dataset.version.value
        or run_result.dataset_digest != dataset.digest
        or len(run_result.cases) != len(dataset.cases)
        or any(
            item.record.case_id != case.case_id.value or item.record.run_id != config.run_id
            for item, case in zip(run_result.cases, dataset.cases, strict=True)
        )
    ):
        raise EvaluationContractError("invalid_result")
    results: list[EvaluationCaseResult] = []
    partial_settled = partial_pending = 0
    for item, case in zip(run_result.cases, dataset.cases, strict=True):
        record = item.record
        receipt = record.receipt
        if receipt is not None:
            if receipt.team_id != config.team.team_id:
                raise EvaluationContractError("invalid_result")
            receipt.__post_init__()
            if receipt.financial.status == "incomplete":
                for attempt in receipt.financial.attempts or ():
                    partial_settled += attempt.settled_units or 0
                    partial_pending += attempt.pending_units or 0
            evidence = receipt.evidence
            metrics = receipt.metrics
            if receipt.usage_provenance == "cache_response":
                if evidence.cache_outcome != "hit" or evidence.attempts not in (None, ()):
                    raise EvaluationContractError("invalid_result")
            elif receipt.usage_provenance == "provider_response":
                if evidence.attempts is None or not evidence.attempts:
                    raise EvaluationContractError("invalid_result")
            metrics = replace(metrics, usage_provenance=receipt.usage_provenance)
            if receipt.usage_provenance == "unknown":
                metrics = replace(metrics, input_tokens=None, output_tokens=None, total_tokens=None)
        else:
            evidence = None
            metrics = None
        if record.outcome == "executed":
            output = item.scoring_input
            if output is None:
                raise EvaluationContractError("invalid_result")
            calls = (
                [
                    {"name": call.name, "arguments": call.arguments_json}
                    for call in output.tool_calls
                ]
                if output.tool_calls is not None
                else None
            )
            results.append(
                score_case(
                    config.run_id,
                    case,
                    text=output.assistant_text,
                    tool_calls=calls,
                    evidence=evidence,
                    metrics=metrics,
                )
            )
        else:
            outcome = {
                "infrastructure_error": EvaluationOutcome.INFRASTRUCTURE_ERROR,
                "cancelled": EvaluationOutcome.CANCELLED,
                "not_executed": EvaluationOutcome.NOT_EXECUTED,
            }[record.outcome]
            results.append(
                score_case(
                    config.run_id,
                    case,
                    evidence=evidence,
                    metrics=metrics,
                    execution_outcome=outcome,
                    failure_category=record.failure_category,
                )
            )
    summary = aggregate_run(config, dataset, results)
    return tuple(results), replace(
        summary,
        confirmed_settled_expenditure_units=(
            summary.confirmed_settled_expenditure_units + partial_settled
        ),
        confirmed_pending_liability_units=(
            summary.confirmed_pending_liability_units + partial_pending
        ),
    )
