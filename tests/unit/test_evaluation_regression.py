"""Deterministic persistence-backed regression comparison tests."""

from __future__ import annotations

from dataclasses import replace

import pytest

from services.control_plane.contracts import RevisionDigest
from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCaseResult,
    EvaluationExecutionEvidence,
    EvaluationMetrics,
    EvaluationOutcome,
    EvaluatorId,
    EvaluatorVersion,
    RunId,
)
from services.evaluation.persistence import (
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)
from services.evaluation.regression import (
    RegressionThresholds,
    compare_evaluation_runs,
)


def _digest(value: str) -> RevisionDigest:
    return RevisionDigest.from_canonical_bytes(
        value.encode("utf-8"),
        domain=b"tomato:test-dataset:v1\x00",
    )


def _run(
    *,
    run_id: RunId,
    outcomes: tuple[EvaluationOutcome, ...],
    latencies: tuple[int, ...],
    costs: tuple[int | None, ...],
    retries: tuple[int, ...] | None = None,
    fallbacks: tuple[int, ...] | None = None,
    revisions: tuple[str, ...] | None = None,
    dataset_digest: RevisionDigest | None = None,
    cache_mode: str = "normal",
) -> PersistedEvaluationRun:
    retries = retries or (0,) * len(outcomes)
    fallbacks = fallbacks or (0,) * len(outcomes)
    revisions = revisions or ("snapshot-v1",) * len(outcomes)
    cases = []
    for index, outcome in enumerate(outcomes, 1):
        evidence = EvaluationExecutionEvidence(
            captured_revision=revisions[index - 1],
            captured_digest=_digest(revisions[index - 1]),
            cache_outcome="miss",
        )
        metrics = EvaluationMetrics(
            request_duration_ms=latencies[index - 1],
            actual_attempt_count=1,
            retry_count=retries[index - 1],
            fallback_count=fallbacks[index - 1],
            settled_expenditure_units=costs[index - 1],
            pending_liability_units=0,
        )
        result = EvaluationCaseResult(
            run_id=run_id,
            case_id=CaseId(f"case-{index}"),
            evaluator_id=EvaluatorId("exact_text"),
            evaluator_version=EvaluatorVersion("v1"),
            outcome=outcome,
            score_basis_points=10_000
            if outcome is EvaluationOutcome.PASSED
            else (0 if outcome is EvaluationOutcome.FAILED else None),
            evidence=evidence,
            metrics=metrics,
            failure_category=(
                "transport" if outcome is EvaluationOutcome.INFRASTRUCTURE_ERROR else None
            ),
        )
        cases.append(
            PersistedEvaluationCase(
                index,
                result,
                "complete" if costs[index - 1] is not None else "incomplete",
            )
        )
    return PersistedEvaluationRun(
        run_id,
        DatasetId("dataset-1"),
        DatasetVersion("v1"),
        dataset_digest or _digest("dataset-1"),
        "completed",
        cache_mode,
        tuple(cases),
        tenant_id="team-1",
    )


def test_compatible_quality_latency_cost_and_retry_fallback_comparison() -> None:
    baseline = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED, EvaluationOutcome.PASSED),
        latencies=(100, 200),
        costs=(100, 200),
        retries=(0, 0),
        fallbacks=(0, 0),
    )
    candidate = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED, EvaluationOutcome.FAILED),
        latencies=(150, 300),
        costs=(150, 250),
        retries=(1, 0),
        fallbacks=(0, 1),
    )
    comparison = compare_evaluation_runs(
        "team-1",
        baseline,
        candidate,
        thresholds=RegressionThresholds(
            quality_drop_basis_points=4000,
            p95_latency_increase_ms=100,
            cost_increase_units=99,
            infrastructure_failure_increase_basis_points=100,
            retry_increase=0,
            fallback_increase=0,
        ),
    )
    assert comparison.compatible
    assert comparison.status == "compatible"
    assert comparison.quality_pass_rate_change == -5000
    assert comparison.p50_latency_change_ms == 50
    assert comparison.p95_latency_change_ms == 100
    assert comparison.confirmed_expenditure_change_units == 100
    assert comparison.retry_count_change == 1
    assert comparison.fallback_count_change == 1
    assert comparison.regression_detected


@pytest.mark.parametrize(
    ("candidate_mutation", "reason"),
    [
        ("dataset_digest", "incompatible_dataset"),
        ("evaluator_version", "incompatible_evaluator"),
        ("case_coverage", "incompatible_case_coverage"),
        ("cache_mode", "incompatible_cache_mode"),
        ("tenant", "incompatible_tenant"),
        ("mixed", "mixed_configuration"),
    ],
)
def test_compatibility_rejections_and_mixed_configuration(
    candidate_mutation: str, reason: str
) -> None:
    baseline = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED,),
        latencies=(100,),
        costs=(10,),
    )
    candidate = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED,),
        latencies=(100,),
        costs=(10,),
    )
    if candidate_mutation == "dataset_digest":
        candidate = replace(candidate, dataset_digest=_digest("other-dataset"))
    elif candidate_mutation == "evaluator_version":
        old = candidate.cases[0]
        candidate = PersistedEvaluationRun(
            candidate.run_id,
            candidate.dataset_id,
            candidate.dataset_version,
            candidate.dataset_digest,
            candidate.status,
            candidate.cache_mode,
            (
                replace(
                    old,
                    result=replace(
                        old.result,
                        evaluator_version=EvaluatorVersion("v2"),
                    ),
                ),
            ),
            tenant_id=candidate.tenant_id,
        )
    elif candidate_mutation == "case_coverage":
        candidate = replace(
            candidate,
            cases=(
                PersistedEvaluationCase(
                    1,
                    replace(candidate.cases[0].result, case_id=CaseId("different")),
                ),
            ),
        )
    elif candidate_mutation == "cache_mode":
        candidate = replace(candidate, cache_mode="unknown")
    elif candidate_mutation == "tenant":
        candidate = replace(candidate, tenant_id="team-2")
    elif candidate_mutation == "mixed":
        baseline = _run(
            run_id=baseline.run_id,
            outcomes=(EvaluationOutcome.PASSED, EvaluationOutcome.PASSED),
            latencies=(100, 100),
            costs=(10, 10),
            revisions=("snapshot-v1", "snapshot-v1"),
        )
        candidate = _run(
            run_id=RunId.new(),
            outcomes=(EvaluationOutcome.PASSED, EvaluationOutcome.PASSED),
            latencies=(100, 100),
            costs=(10, 10),
            revisions=("snapshot-v1", "snapshot-v2"),
        )
    comparison = compare_evaluation_runs("team-1", baseline, candidate)
    assert not comparison.compatible
    assert comparison.status == reason
    assert all(
        value is None
        for value in (
            comparison.quality_pass_rate_change,
            comparison.p50_latency_change_ms,
            comparison.p95_latency_change_ms,
            comparison.confirmed_expenditure_change_units,
            comparison.retry_count_change,
            comparison.fallback_count_change,
        )
    )


def test_zero_baseline_missing_financial_and_infrastructure_threshold() -> None:
    baseline = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED,),
        latencies=(100,),
        costs=(0,),
    )
    candidate = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.INFRASTRUCTURE_ERROR,),
        latencies=(100,),
        costs=(None,),
    )
    comparison = compare_evaluation_runs(
        "team-1",
        baseline,
        candidate,
        thresholds=RegressionThresholds(
            infrastructure_failure_increase_basis_points=0,
        ),
    )
    assert comparison.compatible
    assert comparison.confirmed_expenditure_change_units is None
    assert comparison.infrastructure_failure_rate_change == 10_000
    assert comparison.regression_detected


def test_missing_latency_retry_and_fallback_remain_unknown() -> None:
    baseline = _run(
        run_id=RunId.new(),
        outcomes=(EvaluationOutcome.PASSED,),
        latencies=(100,),
        costs=(10,),
    )
    candidate_run_id = RunId.new()
    missing_metrics_case = PersistedEvaluationCase(
        1,
        replace(
            baseline.cases[0].result,
            run_id=candidate_run_id,
            metrics=None,
        ),
    )
    candidate = PersistedEvaluationRun(
        candidate_run_id,
        baseline.dataset_id,
        baseline.dataset_version,
        baseline.dataset_digest,
        "completed",
        baseline.cache_mode,
        (missing_metrics_case,),
        tenant_id="team-1",
    )
    comparison = compare_evaluation_runs("team-1", baseline, candidate)
    assert comparison.compatible
    assert comparison.p50_latency_change_ms is None
    assert comparison.p95_latency_change_ms is None
    assert comparison.retry_count_change is None
    assert comparison.fallback_count_change is None
