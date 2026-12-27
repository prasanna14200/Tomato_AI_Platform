"""Deterministic comparison of compatible persisted evaluation runs."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from services.evaluation.persistence import (
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)


class EvaluationRegressionError(ValueError):
    def __init__(self, reason: str = "comparison_error") -> None:
        allowed = {
            "comparison_error",
            "incompatible_tenant",
            "incompatible_dataset",
            "incompatible_evaluator",
            "incompatible_case_coverage",
            "incompatible_cache_mode",
            "mixed_configuration",
            "insufficient_evidence",
        }
        if reason not in allowed:
            reason = "comparison_error"
        super().__init__("Evaluation regression comparison failed.")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class RegressionThresholds:
    quality_drop_basis_points: int = 100
    p95_latency_increase_ms: int = 500
    cost_increase_units: int = 0
    infrastructure_failure_increase_basis_points: int = 100
    retry_increase: int = 0
    fallback_increase: int = 0

    def __post_init__(self) -> None:
        for value in (
            self.quality_drop_basis_points,
            self.p95_latency_increase_ms,
            self.cost_increase_units,
            self.infrastructure_failure_increase_basis_points,
            self.retry_increase,
            self.fallback_increase,
        ):
            if type(value) is not int or value < 0:
                raise EvaluationRegressionError("comparison_error")


@dataclass(frozen=True, slots=True)
class EvaluationRegressionComparison:
    compatible: bool
    status: Literal[
        "compatible",
        "incompatible_tenant",
        "incompatible_dataset",
        "incompatible_evaluator",
        "incompatible_case_coverage",
        "incompatible_cache_mode",
        "mixed_configuration",
        "insufficient_evidence",
    ]
    mixed_configuration: bool
    quality_pass_rate_change: int | None
    p50_latency_change_ms: int | None
    p95_latency_change_ms: int | None
    confirmed_expenditure_change_units: int | None
    infrastructure_failure_rate_change: int | None
    retry_count_change: int | None
    fallback_count_change: int | None
    regression_detected: bool


def _cases_by_id(run: PersistedEvaluationRun) -> dict[str, PersistedEvaluationCase]:
    return {case.result.case_id.value: case for case in run.cases}


def _rate(numerator: int, denominator: int) -> int:
    if denominator == 0:
        return 0
    return (numerator * 10_000) // denominator


def _percentile(values: list[int], percentile: int) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = (percentile * len(ordered) + 99) // 100
    return ordered[min(len(ordered), max(1, rank)) - 1]


def _mixed(run: PersistedEvaluationRun) -> bool:
    revisions: set[tuple[str | None, str | None]] = set()
    for case in run.cases:
        evidence = case.result.evidence
        if evidence is not None and evidence.captured_revision is not None:
            revisions.add(
                (
                    evidence.captured_revision,
                    evidence.captured_digest.value
                    if evidence.captured_digest is not None
                    else None,
                )
            )
    return len(revisions) > 1


def _confirmed_cost(run: PersistedEvaluationRun) -> int | None:
    total = 0
    for case in run.cases:
        if case.financial_status != "complete":
            return None
        metrics = case.result.metrics
        if metrics is None or metrics.settled_expenditure_units is None:
            return None
        total += metrics.settled_expenditure_units
    return total


def compare_evaluation_runs(
    team_id: str,
    baseline: PersistedEvaluationRun,
    candidate: PersistedEvaluationRun,
    *,
    thresholds: RegressionThresholds | None = None,
) -> EvaluationRegressionComparison:
    thresholds = thresholds if thresholds is not None else RegressionThresholds()
    if type(team_id) is not str or not team_id:
        raise EvaluationRegressionError("comparison_error")
    if type(thresholds) is not RegressionThresholds:
        raise EvaluationRegressionError("comparison_error")
    try:
        thresholds.__post_init__()
        if (
            type(baseline) is not PersistedEvaluationRun
            or type(candidate) is not PersistedEvaluationRun
        ):
            raise EvaluationRegressionError("comparison_error")
        baseline.__post_init__()
        candidate.__post_init__()
    except EvaluationRegressionError:
        raise
    except Exception as error:
        raise EvaluationRegressionError("comparison_error") from error

    baseline_team = team_id if baseline.tenant_id is None else baseline.tenant_id
    candidate_team = team_id if candidate.tenant_id is None else candidate.tenant_id
    if baseline_team != team_id or candidate_team != team_id:
        return EvaluationRegressionComparison(
            False,
            "incompatible_tenant",
            False,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            False,
        )

    if (
        baseline.dataset_id != candidate.dataset_id
        or baseline.dataset_version != candidate.dataset_version
        or baseline.dataset_digest != candidate.dataset_digest
    ):
        return EvaluationRegressionComparison(
            False,
            "incompatible_dataset",
            _mixed(baseline) or _mixed(candidate),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            False,
        )
    if baseline.cache_mode != candidate.cache_mode:
        return EvaluationRegressionComparison(
            False,
            "incompatible_cache_mode",
            _mixed(baseline) or _mixed(candidate),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            False,
        )

    baseline_cases = _cases_by_id(baseline)
    candidate_cases = _cases_by_id(candidate)
    if set(baseline_cases) != set(candidate_cases):
        return EvaluationRegressionComparison(
            False,
            "incompatible_case_coverage",
            _mixed(baseline) or _mixed(candidate),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            False,
        )
    for case_id in baseline_cases:
        baseline_case = baseline_cases[case_id]
        candidate_case = candidate_cases[case_id]
        if (
            baseline_case.result.evaluator_id != candidate_case.result.evaluator_id
            or baseline_case.result.evaluator_version != candidate_case.result.evaluator_version
        ):
            return EvaluationRegressionComparison(
                False,
                "incompatible_evaluator",
                _mixed(baseline) or _mixed(candidate),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                False,
            )

    mixed = _mixed(baseline) or _mixed(candidate)
    if mixed:
        return EvaluationRegressionComparison(
            False,
            "mixed_configuration",
            True,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            False,
        )

    if baseline.summary is not None and candidate.summary is not None:
        baseline_summary = baseline.summary
        candidate_summary = candidate.summary
        if (
            baseline_summary.mixed_configuration_revisions
            or candidate_summary.mixed_configuration_revisions
            or not baseline_summary.homogeneous_benchmark
            or not candidate_summary.homogeneous_benchmark
            or not baseline_summary.configuration_revision_complete
            or not candidate_summary.configuration_revision_complete
        ):
            return EvaluationRegressionComparison(
                False,
                "mixed_configuration",
                True,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                False,
            )
        baseline_configurations = tuple(
            (
                item.case_id.value,
                item.evaluator_id.value,
                item.evaluator_version.value,
            )
            for item in baseline_summary.case_configurations
        )
        candidate_configurations = tuple(
            (
                item.case_id.value,
                item.evaluator_id.value,
                item.evaluator_version.value,
            )
            for item in candidate_summary.case_configurations
        )
        if baseline_configurations != candidate_configurations:
            return EvaluationRegressionComparison(
                False,
                "incompatible_case_coverage",
                False,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                False,
            )
        quality_change = (
            candidate_summary.pass_rate_basis_points - baseline_summary.pass_rate_basis_points
            if baseline_summary.pass_rate_basis_points is not None
            and candidate_summary.pass_rate_basis_points is not None
            else None
        )
        p50_change = (
            candidate_summary.p50_request_latency_ms - baseline_summary.p50_request_latency_ms
            if baseline_summary.p50_request_latency_ms is not None
            and candidate_summary.p50_request_latency_ms is not None
            and baseline_summary.latency_observations == baseline_summary.executed_cases
            and candidate_summary.latency_observations == candidate_summary.executed_cases
            else None
        )
        p95_change = (
            candidate_summary.p95_request_latency_ms - baseline_summary.p95_request_latency_ms
            if baseline_summary.p95_request_latency_ms is not None
            and candidate_summary.p95_request_latency_ms is not None
            and baseline_summary.latency_observations == baseline_summary.executed_cases
            and candidate_summary.latency_observations == candidate_summary.executed_cases
            else None
        )
        if (
            baseline_summary.financial_evidence_complete
            and candidate_summary.financial_evidence_complete
        ):
            cost_change = (
                candidate_summary.settled_expenditure_units
                - baseline_summary.settled_expenditure_units
                if candidate_summary.settled_expenditure_units is not None
                and baseline_summary.settled_expenditure_units is not None
                else None
            )
        else:
            cost_change = None
        infra_change = (
            candidate_summary.infrastructure_failure_rate_basis_points
            - baseline_summary.infrastructure_failure_rate_basis_points
            if baseline_summary.infrastructure_failure_rate_basis_points is not None
            and candidate_summary.infrastructure_failure_rate_basis_points is not None
            else None
        )
        retry_change = (
            candidate_summary.retry_count - baseline_summary.retry_count
            if baseline_summary.retry_count is not None
            and candidate_summary.retry_count is not None
            else None
        )
        fallback_change = (
            candidate_summary.fallback_count - baseline_summary.fallback_count
            if baseline_summary.fallback_count is not None
            and candidate_summary.fallback_count is not None
            else None
        )
        regression_detected = (
            (quality_change is not None and quality_change < -thresholds.quality_drop_basis_points)
            or (p95_change is not None and p95_change > thresholds.p95_latency_increase_ms)
            or (cost_change is not None and cost_change > thresholds.cost_increase_units)
            or (
                infra_change is not None
                and infra_change > thresholds.infrastructure_failure_increase_basis_points
            )
            or (retry_change is not None and retry_change > thresholds.retry_increase)
            or (fallback_change is not None and fallback_change > thresholds.fallback_increase)
        )
        return EvaluationRegressionComparison(
            True,
            "compatible",
            False,
            quality_change,
            p50_change,
            p95_change,
            cost_change,
            infra_change,
            retry_change,
            fallback_change,
            regression_detected,
        )

    baseline_cases_list = tuple(baseline_cases.values())
    candidate_cases_list = tuple(candidate_cases.values())
    baseline_passes = sum(case.result.outcome.value == "passed" for case in baseline_cases_list)
    candidate_passes = sum(case.result.outcome.value == "passed" for case in candidate_cases_list)
    baseline_quality = _rate(baseline_passes, len(baseline_cases_list))
    candidate_quality = _rate(candidate_passes, len(candidate_cases_list))
    quality_change = candidate_quality - baseline_quality

    baseline_latencies = [
        case.result.metrics.request_duration_ms
        for case in baseline_cases_list
        if case.result.metrics is not None and case.result.metrics.request_duration_ms is not None
    ]
    candidate_latencies = [
        case.result.metrics.request_duration_ms
        for case in candidate_cases_list
        if case.result.metrics is not None and case.result.metrics.request_duration_ms is not None
    ]
    p50_change = p95_change = None
    if len(baseline_latencies) == len(baseline_cases_list) and len(candidate_latencies) == len(
        candidate_cases_list
    ):
        baseline_p50 = _percentile(baseline_latencies, 50)
        candidate_p50 = _percentile(candidate_latencies, 50)
        baseline_p95 = _percentile(baseline_latencies, 95)
        candidate_p95 = _percentile(candidate_latencies, 95)
        p50_change = (
            candidate_p50 - baseline_p50
            if baseline_p50 is not None and candidate_p50 is not None
            else None
        )
        p95_change = (
            candidate_p95 - baseline_p95
            if baseline_p95 is not None and candidate_p95 is not None
            else None
        )

    baseline_cost = _confirmed_cost(baseline)
    candidate_cost = _confirmed_cost(candidate)
    cost_change = (
        candidate_cost - baseline_cost
        if baseline_cost is not None and candidate_cost is not None
        else None
    )

    baseline_infra = sum(
        case.result.outcome.value == "infrastructure_error" for case in baseline_cases_list
    )
    candidate_infra = sum(
        case.result.outcome.value == "infrastructure_error" for case in candidate_cases_list
    )
    infra_change = _rate(candidate_infra, len(candidate_cases_list)) - _rate(
        baseline_infra, len(baseline_cases_list)
    )

    def count_change(metric: Literal["retry", "fallback"]) -> int | None:
        baseline_values = []
        candidate_values = []
        for baseline_case, candidate_case in zip(
            baseline_cases_list,
            candidate_cases_list,
            strict=False,
        ):
            baseline_metrics = baseline_case.result.metrics
            candidate_metrics = candidate_case.result.metrics
            if baseline_metrics is None or candidate_metrics is None:
                return None
            baseline_value = (
                baseline_metrics.retry_count
                if metric == "retry"
                else baseline_metrics.fallback_count
            )
            candidate_value = (
                candidate_metrics.retry_count
                if metric == "retry"
                else candidate_metrics.fallback_count
            )
            if baseline_value is None or candidate_value is None:
                return None
            baseline_values.append(baseline_value)
            candidate_values.append(candidate_value)
        return sum(candidate_values) - sum(baseline_values)

    retry_change = count_change("retry")
    fallback_change = count_change("fallback")

    regression_detected = (
        quality_change < -thresholds.quality_drop_basis_points
        or (p95_change is not None and p95_change > thresholds.p95_latency_increase_ms)
        or (cost_change is not None and cost_change > thresholds.cost_increase_units)
        or infra_change > thresholds.infrastructure_failure_increase_basis_points
        or (retry_change is not None and retry_change > thresholds.retry_increase)
        or (fallback_change is not None and fallback_change > thresholds.fallback_increase)
    )
    return EvaluationRegressionComparison(
        True,
        "compatible",
        False,
        quality_change,
        p50_change,
        p95_change,
        cost_change,
        infra_change,
        retry_change,
        fallback_change,
        regression_detected,
    )
