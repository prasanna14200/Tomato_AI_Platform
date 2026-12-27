"""Deterministic synthetic evaluation CI gate; no external providers."""

from services.control_plane.contracts import RevisionDigest
from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationCaseResult,
    EvaluationDataset,
    EvaluationMetrics,
    EvaluationOutcome,
    EvaluationRunConfig,
    EvaluatorSpec,
    RunId,
)
from services.evaluation.metrics import aggregate_run
from services.gateway.auth.models import AuthenticatedTeam


def _digest(value: bytes) -> RevisionDigest:
    return RevisionDigest.from_canonical_bytes(
        value,
        domain=b"tomato:ci-evaluation:v1\x00",
    )


def test_synthetic_evaluation_gate_requires_pass_threshold() -> None:
    cases = tuple(
        EvaluationCase(
            CaseId(f"ci-case-{index}"),
            {
                "model": "synthetic",
                "messages": [{"role": "user", "content": "fixed synthetic prompt"}],
            },
            EvaluatorSpec.builtin("exact_text"),
            "expected",
        )
        for index in (1, 2)
    )
    dataset = EvaluationDataset(DatasetId("ci-dataset"), DatasetVersion("v1"), cases)
    run_id = RunId.new()
    team = AuthenticatedTeam("ci-team", "Synthetic CI team", "ci-key")
    config = EvaluationRunConfig(
        run_id,
        team,
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
    )
    results = tuple(
        EvaluationCaseResult(
            run_id=run_id,
            case_id=case.case_id,
            evaluator_id=case.evaluator.evaluator_id,
            evaluator_version=case.evaluator.version,
            outcome=EvaluationOutcome.PASSED,
            score_basis_points=10_000,
            metrics=EvaluationMetrics(
                request_duration_ms=1,
                actual_attempt_count=1,
                retry_count=0,
                fallback_count=0,
                settled_expenditure_units=0,
                pending_liability_units=0,
            ),
        )
        for case in cases
    )
    summary = aggregate_run(config, dataset, results)
    assert summary.pass_rate_basis_points == 10_000
    assert summary.infrastructure_errors == 0
    assert summary.financial_evidence_complete
