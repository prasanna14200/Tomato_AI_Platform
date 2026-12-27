"""Synthetic run-summary acceptance tests."""

import socket
import sqlite3
from dataclasses import FrozenInstanceError

import pytest

from services.control_plane.contracts import RevisionDigest
from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationCaseResult,
    EvaluationDataset,
    EvaluationExecutionEvidence,
    EvaluationMetrics,
    EvaluationOutcome,
    EvaluationRunConfig,
    EvaluatorSpec,
    RunId,
)
from services.evaluation.metrics import aggregate_run
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.attempts import ActualAttemptEvidence, ActualAttemptId


def setup(count: int = 2) -> tuple[EvaluationDataset, EvaluationRunConfig]:
    cases = [
        EvaluationCase(
            CaseId(f"case-{index}"),
            {"model": "test-model", "messages": [{"role": "user", "content": "synthetic"}]},
            EvaluatorSpec.builtin("exact_text"),
            "ok",
        )
        for index in range(count)
    ]
    dataset = EvaluationDataset(DatasetId("sample"), DatasetVersion("v1"), cases)
    config = EvaluationRunConfig(
        RunId.new(),
        AuthenticatedTeam("team-1", "Team", "key-1"),
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
    )
    return dataset, config


def result(
    dataset: EvaluationDataset,
    config: EvaluationRunConfig,
    index: int,
    outcome: EvaluationOutcome,
    *,
    metrics: EvaluationMetrics | None = None,
    evidence: EvaluationExecutionEvidence | None = None,
) -> EvaluationCaseResult:
    case = dataset.cases[index]
    return EvaluationCaseResult(
        config.run_id,
        case.case_id,
        case.evaluator.evaluator_id,
        case.evaluator.version,
        outcome,
        score_basis_points={EvaluationOutcome.PASSED: 10000, EvaluationOutcome.FAILED: 0}.get(
            outcome
        ),
        failure_category={
            EvaluationOutcome.INFRASTRUCTURE_ERROR: "provider",
            EvaluationOutcome.EVALUATION_ERROR: "scorer",
            EvaluationOutcome.CANCELLED: "cancelled",
            EvaluationOutcome.NOT_EXECUTED: "not_executed",
        }.get(outcome),
        metrics=metrics,
        evidence=evidence,
    )


def test_quality_denominators_and_unknown_empty_scored() -> None:
    dataset, config = setup(4)
    summary = aggregate_run(
        config,
        dataset,
        [
            result(dataset, config, 0, EvaluationOutcome.PASSED),
            result(dataset, config, 1, EvaluationOutcome.FAILED),
            result(dataset, config, 2, EvaluationOutcome.INFRASTRUCTURE_ERROR),
        ],
    )
    assert (summary.scheduled_cases, summary.executed_cases, summary.not_executed_cases) == (
        4,
        3,
        1,
    )
    assert summary.pass_rate_basis_points == 5000
    assert summary.completion_rate_basis_points == 7500
    assert summary.infrastructure_failure_rate_basis_points == 3333
    empty = aggregate_run(config, dataset, [])
    assert empty.pass_rate_basis_points is None
    assert empty.completion_rate_basis_points == 0
    assert empty.p50_request_latency_ms is None


def test_percentiles_financial_usage_and_retries() -> None:
    dataset, config = setup(4)
    rows = [
        result(
            dataset,
            config,
            index,
            EvaluationOutcome.PASSED,
            metrics=EvaluationMetrics(
                request_duration_ms=duration,
                input_tokens=2,
                output_tokens=3,
                total_tokens=5,
                settled_expenditure_units=7,
                pending_liability_units=11,
                actual_attempt_count=2,
                retry_count=1,
                fallback_count=1,
            ),
        )
        for index, duration in enumerate((10, 20, 30, 40))
    ]
    summary = aggregate_run(config, dataset, rows)
    assert (summary.p50_request_latency_ms, summary.p95_request_latency_ms) == (20, 40)
    assert summary.latency_observations == 4
    assert (summary.settled_expenditure_units, summary.pending_liability_units) == (28, 44)
    assert summary.financial_evidence_complete
    assert (summary.input_tokens, summary.output_tokens, summary.total_tokens) == (8, 12, 20)
    assert summary.usage_coverage_basis_points == 10000
    assert (summary.actual_provider_attempt_count, summary.retry_count, summary.fallback_count) == (
        8,
        4,
        4,
    )
    with pytest.raises(FrozenInstanceError):
        summary.passed_cases = 0


def test_missing_evidence_and_historical_cache_are_distinct() -> None:
    dataset, config = setup()
    rows = [
        result(
            dataset,
            config,
            0,
            EvaluationOutcome.PASSED,
            metrics=EvaluationMetrics(
                input_tokens=2,
                output_tokens=3,
                total_tokens=5,
                settled_expenditure_units=9,
                pending_liability_units=0,
                actual_attempt_count=1,
                retry_count=0,
                fallback_count=0,
            ),
        ),
        result(
            dataset,
            config,
            1,
            EvaluationOutcome.PASSED,
            evidence=EvaluationExecutionEvidence(cache_outcome="hit"),
            metrics=EvaluationMetrics(input_tokens=20, output_tokens=30, total_tokens=50),
        ),
    ]
    summary = aggregate_run(config, dataset, rows)
    assert summary.confirmed_settled_expenditure_units == 9
    assert summary.settled_expenditure_units == 9
    assert summary.confirmed_total_tokens == 5
    assert summary.historical_cached_total_tokens == 50
    assert summary.total_tokens == 5
    assert summary.cache_outcome_counts[0] == ("hit", 1)
    assert summary.usage_observations == 2

    missing = aggregate_run(
        config,
        dataset,
        [
            result(
                dataset,
                config,
                0,
                EvaluationOutcome.PASSED,
                metrics=EvaluationMetrics(settled_expenditure_units=4),
            )
        ],
    )
    assert missing.confirmed_settled_expenditure_units == 4
    assert missing.settled_expenditure_units is None
    assert not missing.financial_evidence_complete


def test_mixed_configuration_and_no_external_io(monkeypatch: pytest.MonkeyPatch) -> None:
    dataset, config = setup()
    digests = (RevisionDigest("sha256:" + "a" * 64), RevisionDigest("sha256:" + "b" * 64))
    rows = [
        result(
            dataset,
            config,
            index,
            EvaluationOutcome.PASSED,
            evidence=EvaluationExecutionEvidence(
                captured_revision=f"v{index + 1}", captured_digest=digests[index]
            ),
        )
        for index in range(2)
    ]

    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("external IO")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    summary = aggregate_run(config, dataset, rows)
    assert summary.mixed_configuration_revisions
    assert not summary.homogeneous_benchmark
    assert len(summary.case_configurations) == 2


def test_actual_attempt_evidence_supplies_counts() -> None:
    dataset, config = setup()
    attempt = ActualAttemptEvidence(
        ActualAttemptId.new(),
        ResolvedTarget("provider", "model"),
        sequence=1,
        retry=False,
        fallback=False,
    )
    row = result(
        dataset,
        config,
        0,
        EvaluationOutcome.INFRASTRUCTURE_ERROR,
        evidence=EvaluationExecutionEvidence(attempts=(attempt,)),
    )
    summary = aggregate_run(config, dataset, [row])
    assert summary.actual_provider_attempt_count == 1
    assert summary.confirmed_provider_attempt_count == 1
    assert summary.confirmed_retry_count == 0
    assert summary.confirmed_fallback_count == 0
