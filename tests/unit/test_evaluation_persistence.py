"""SQLite persistence safety tests using temporary databases."""

from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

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
    EvaluatorId,
    EvaluatorSpec,
    EvaluatorVersion,
    RunId,
)
from services.evaluation.metrics import aggregate_run
from services.evaluation.persistence import (
    SCHEMA_VERSION,
    EvaluationPersistenceError,
    EvaluationPersistenceStore,
    PersistedEvaluationCase,
    PersistedEvaluationRun,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.observability.correlation import RequestId, TraceId


def _digest(value: str = "snapshot") -> RevisionDigest:
    return RevisionDigest.from_canonical_bytes(
        value.encode("utf-8"),
        domain=b"tomato:test-snapshot:v1\x00",
    )


def _result(
    run_id: RunId,
    case_id: str,
    *,
    outcome: EvaluationOutcome = EvaluationOutcome.PASSED,
    settled: int | None = None,
    pending: int | None = None,
    revision: str | None = None,
    request_id: RequestId | None = None,
    trace_id: TraceId | None = None,
) -> EvaluationCaseResult:
    evidence = None
    if revision is not None:
        evidence = EvaluationExecutionEvidence(
            captured_revision=revision,
            captured_digest=_digest(revision),
            cache_outcome="miss",
            request_id=request_id,
            trace_id=trace_id,
        )
    return EvaluationCaseResult(
        run_id=run_id,
        case_id=CaseId(case_id),
        evaluator_id=EvaluatorId("exact_text"),
        evaluator_version=EvaluatorVersion("v1"),
        outcome=outcome,
        score_basis_points=10_000
        if outcome is EvaluationOutcome.PASSED
        else (0 if outcome is EvaluationOutcome.FAILED else None),
        evidence=evidence,
        metrics=EvaluationMetrics(
            request_duration_ms=25,
            actual_attempt_count=1,
            retry_count=0,
            fallback_count=0,
            settled_expenditure_units=settled,
            pending_liability_units=pending,
        ),
        failure_category=(
            "transport" if outcome is EvaluationOutcome.INFRASTRUCTURE_ERROR else None
        ),
    )


def _run(
    *,
    run_id: RunId | None = None,
    case_count: int = 2,
    statuses: tuple[EvaluationOutcome, ...] | None = None,
    revisions: tuple[str, ...] | None = None,
    request_id: RequestId | None = None,
    trace_id: TraceId | None = None,
) -> PersistedEvaluationRun:
    run_id = run_id or RunId.new()
    statuses = statuses or (EvaluationOutcome.PASSED,) * case_count
    revisions = revisions or ("snapshot-v1",) * case_count
    cases = tuple(
        PersistedEvaluationCase(
            index,
            _result(
                run_id,
                f"case-{index}",
                outcome=statuses[index - 1],
                settled=10,
                pending=0,
                revision=revisions[index - 1],
                request_id=request_id,
                trace_id=trace_id,
            ),
            "complete",
        )
        for index in range(1, case_count + 1)
    )
    return PersistedEvaluationRun(
        run_id,
        DatasetId("dataset-1"),
        DatasetVersion("v1"),
        _digest("dataset"),
        "completed",
        "normal",
        cases,
    )


def test_schema_initialization_duplicate_protection_and_bounded_list(tmp_path: Path) -> None:
    database = tmp_path / "evaluation.sqlite"
    store = EvaluationPersistenceStore(database)
    store.initialize()
    assert store._connection is not None
    row = store._connection.execute(
        "SELECT value FROM evaluation_schema_meta WHERE key = ?",
        ("schema_version",),
    ).fetchone()
    assert row["value"] == str(SCHEMA_VERSION)
    run = _run()
    store.save_run("team-1", run)
    with pytest.raises(EvaluationPersistenceError) as duplicate:
        store.save_run("team-1", run)
    assert duplicate.value.reason == "duplicate_run"
    assert store.list_runs("team-1", limit=1) == (run.run_id,)
    with pytest.raises(EvaluationPersistenceError) as bounded:
        store.list_runs("team-1", limit=1001)
    assert bounded.value.reason == "invalid_record"
    store.close()
    assert store._connection is None


def test_trace_references_round_trip_and_legacy_schema_migrates(tmp_path: Path) -> None:
    database = tmp_path / "evaluation-trace-refs.sqlite"
    store = EvaluationPersistenceStore(database)
    store.initialize()
    request_id = RequestId.new()
    trace_id = TraceId.new()
    run = _run(case_count=1, request_id=request_id, trace_id=trace_id)
    store.save_run("team-1", run)
    loaded = store.get_run("team-1", run.run_id)
    assert loaded.cases[0].result.evidence is not None
    assert loaded.cases[0].result.evidence.request_id == request_id
    assert loaded.cases[0].result.evidence.trace_id == trace_id
    store.close()

    legacy_database = tmp_path / "evaluation-v2.sqlite"
    with sqlite3.connect(legacy_database) as connection:
        connection.execute(
            "CREATE TABLE evaluation_schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        connection.execute(
            "INSERT INTO evaluation_schema_meta(key, value) VALUES ('schema_version', '2')"
        )
        connection.execute(
            "CREATE TABLE evaluation_cases (run_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL)"
        )
        connection.execute(
            "INSERT INTO evaluation_cases(run_id, tenant_id) VALUES ('existing-run', 'team-1')"
        )
    migrated = EvaluationPersistenceStore(legacy_database)
    migrated.initialize()
    assert migrated._connection is not None
    columns = {
        row["name"] for row in migrated._connection.execute("PRAGMA table_info(evaluation_cases)")
    }
    version = migrated._connection.execute(
        "SELECT value FROM evaluation_schema_meta WHERE key='schema_version'"
    ).fetchone()["value"]
    assert {"request_id", "trace_id"} <= columns
    assert version == str(SCHEMA_VERSION)
    assert (
        migrated._connection.execute(
            "SELECT tenant_id FROM evaluation_cases WHERE run_id='existing-run'"
        ).fetchone()["tenant_id"]
        == "team-1"
    )
    migrated.close()


def test_round_trip_case_order_and_exact_large_financial_value(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation.sqlite")
    store.initialize()
    run_id = RunId.new()
    large = 10**30 + 123
    run = PersistedEvaluationRun(
        run_id,
        DatasetId("dataset-large"),
        DatasetVersion("v1"),
        _digest("large-dataset"),
        "completed",
        "normal",
        (
            PersistedEvaluationCase(
                1,
                _result(run_id, "case-b", settled=large, pending=0, revision="snapshot-v1"),
                "complete",
            ),
            PersistedEvaluationCase(
                2,
                _result(run_id, "case-a", settled=0, pending=large, revision="snapshot-v1"),
                "complete",
            ),
        ),
    )
    store.save_run("team-1", run)
    loaded = store.get_run("team-1", run_id)
    assert [case.order for case in loaded.cases] == [1, 2]
    assert [case.result.case_id.value for case in loaded.cases] == ["case-b", "case-a"]
    assert loaded.cases[0].result.metrics.settled_expenditure_units == large
    assert loaded.cases[1].result.metrics.pending_liability_units == large
    store.close()


def test_tenant_isolation_and_cross_tenant_write_rejection(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation.sqlite")
    store.initialize()
    run = _run()
    store.save_run("team-a", run)
    assert store.get_run("team-a", run.run_id).run_id == run.run_id
    with pytest.raises(EvaluationPersistenceError) as foreign:
        store.get_run("team-b", run.run_id)
    assert foreign.value.reason == "not_found"
    with pytest.raises(EvaluationPersistenceError) as overwrite:
        store.save_run("team-b", run)
    assert overwrite.value.reason == "cross_tenant"
    store.close()


def test_duplicate_case_and_mixed_revision_preservation(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation.sqlite")
    store.initialize()
    run_id = RunId.new()
    with pytest.raises(EvaluationPersistenceError):
        PersistedEvaluationRun(
            run_id,
            DatasetId("dataset-1"),
            DatasetVersion("v1"),
            _digest("dataset"),
            "completed",
            "normal",
            (
                PersistedEvaluationCase(1, _result(run_id, "same")),
                PersistedEvaluationCase(2, _result(run_id, "same")),
            ),
        )

    mixed = _run(run_id=run_id, case_count=2, revisions=("snapshot-v1", "snapshot-v2"))
    store.save_run("team-1", mixed)
    loaded = store.get_run("team-1", run_id)
    revisions = {
        case.result.evidence.captured_revision
        for case in loaded.cases
        if case.result.evidence is not None
    }
    assert revisions == {"snapshot-v1", "snapshot-v2"}
    assert (
        sqlite3.connect(tmp_path / "evaluation.sqlite")
        .execute(
            "SELECT mixed_configuration FROM evaluation_runs WHERE run_id = ?",
            (run_id.value,),
        )
        .fetchone()[0]
        == 1
    )
    store.close()


def test_authoritative_run_summary_round_trip(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation-summary.sqlite")
    store.initialize()
    run_id = RunId.new()
    dataset = EvaluationDataset(
        DatasetId("summary-dataset"),
        DatasetVersion("v1"),
        [
            EvaluationCase(
                CaseId("summary-case"),
                {
                    "model": "synthetic",
                    "messages": [{"role": "user", "content": "fixed"}],
                },
                EvaluatorSpec.builtin("exact_text"),
                "expected",
            )
        ],
    )
    team = AuthenticatedTeam("team-summary", "Summary team", "summary-key")
    config = EvaluationRunConfig(
        run_id,
        team,
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
    )
    result = EvaluationCaseResult(
        run_id=run_id,
        case_id=CaseId("summary-case"),
        evaluator_id=dataset.cases[0].evaluator.evaluator_id,
        evaluator_version=dataset.cases[0].evaluator.version,
        outcome=EvaluationOutcome.PASSED,
        score_basis_points=10_000,
        evidence=EvaluationExecutionEvidence(
            captured_revision="snapshot-v1",
            captured_digest=_digest("snapshot-v1"),
            cache_outcome="miss",
        ),
        metrics=EvaluationMetrics(
            request_duration_ms=25,
            actual_attempt_count=1,
            retry_count=0,
            fallback_count=0,
            settled_expenditure_units=10,
            pending_liability_units=0,
            usage_provenance="provider_response",
        ),
    )
    summary = aggregate_run(config, dataset, (result,))
    run = PersistedEvaluationRun(
        run_id,
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
        "completed",
        "normal",
        (PersistedEvaluationCase(1, result, "complete"),),
        team.team_id,
        summary,
    )
    store.save_run(team.team_id, run)
    loaded = store.get_run(team.team_id, run_id)
    assert loaded.summary is not None
    assert loaded.summary.pass_rate_basis_points == 10_000
    assert loaded.summary.confirmed_settled_expenditure_units == 10
    assert loaded.summary.case_configurations[0].captured_revision == "snapshot-v1"
    assert loaded.cases[0].result.metrics.usage_provenance == "provider_response"
    store.close()


def test_unknown_zero_and_raw_output_or_credentials_are_not_persisted(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation.sqlite")
    store.initialize()
    run_id = RunId.new()
    unknown_case = PersistedEvaluationCase(
        1,
        EvaluationCaseResult(
            run_id=run_id,
            case_id=CaseId("unknown"),
            evaluator_id=EvaluatorId("exact_text"),
            evaluator_version=EvaluatorVersion("v1"),
            outcome=EvaluationOutcome.PASSED,
            score_basis_points=10_000,
            evidence=EvaluationExecutionEvidence(
                captured_revision="snapshot-v1",
                captured_digest=_digest("snapshot-v1"),
                cache_outcome="unavailable",
            ),
            metrics=EvaluationMetrics(
                request_duration_ms=10,
                actual_attempt_count=None,
                settled_expenditure_units=None,
                pending_liability_units=None,
            ),
        ),
        "incomplete",
    )
    unknown_run = PersistedEvaluationRun(
        run_id,
        DatasetId("dataset-sensitive"),
        DatasetVersion("v1"),
        _digest("dataset-sensitive"),
        "completed",
        "normal",
        (unknown_case,),
    )
    store.save_run("team-1", unknown_run)
    loaded = store.get_run("team-1", run_id)
    assert loaded.cases[0].result.metrics.settled_expenditure_units is None
    assert loaded.cases[0].result.metrics.pending_liability_units is None
    assert loaded.cases[0].financial_status == "incomplete"

    zero_run_id = RunId.new()
    zero_case = PersistedEvaluationCase(
        1,
        _result(zero_run_id, "zero", settled=0, pending=0, revision="snapshot-v1"),
        "complete",
    )
    zero_run = _run(run_id=zero_run_id, case_count=1)
    zero_run = PersistedEvaluationRun(
        zero_run.run_id,
        DatasetId("dataset-zero"),
        DatasetVersion("v1"),
        _digest("dataset-zero"),
        "completed",
        "normal",
        (zero_case,),
    )
    store.save_run("team-2", zero_run)
    zero_loaded = store.get_run("team-2", zero_run.run_id)
    assert zero_loaded.cases[0].result.metrics.settled_expenditure_units == 0

    connection = sqlite3.connect(tmp_path / "evaluation.sqlite")
    row = connection.execute(
        "SELECT * FROM evaluation_cases WHERE case_id = ?",
        ("unknown",),
    ).fetchone()
    serialized = repr(tuple(row))
    assert "PROMPT_CONTENT" not in serialized
    assert "ASSISTANT_SECRET" not in serialized
    assert "tomato_" not in serialized
    connection.close()
    store.close()


def test_atomic_rollback_and_parameterized_sql(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation.sqlite")
    store.initialize()
    connection = store._connection
    assert connection is not None
    connection.execute(
        "CREATE TRIGGER fail_evaluation_case "
        "BEFORE INSERT ON evaluation_cases "
        "BEGIN SELECT RAISE(ABORT, 'forced rollback'); END"
    )
    run = _run()
    with pytest.raises(EvaluationPersistenceError) as forced:
        store.save_run("team-1", run)
    assert forced.value.reason == "persistence_error"
    assert (
        connection.execute(
            "SELECT COUNT(*) FROM evaluation_runs WHERE run_id = ?",
            (run.run_id.value,),
        ).fetchone()[0]
        == 0
    )
    assert (
        connection.execute(
            "SELECT COUNT(*) FROM evaluation_cases WHERE run_id = ?",
            (run.run_id.value,),
        ).fetchone()[0]
        == 0
    )
    store.close()

    with pytest.raises(EvaluationPersistenceError):
        EvaluationPersistenceStore(tmp_path / "invalid.sqlite").list_runs(
            "team-1'); DROP TABLE evaluation_runs; --"
        )


def test_concurrent_threaded_run_persistence_and_reads(tmp_path: Path) -> None:
    store = EvaluationPersistenceStore(tmp_path / "evaluation-concurrent.sqlite")
    store.initialize()
    run_ids = tuple(RunId.new() for _ in range(8))
    barrier = threading.Barrier(len(run_ids))

    def persist_and_read(run_id: RunId) -> RunId:
        barrier.wait()
        store.save_run("team-concurrent", _run(run_id=run_id, case_count=1))
        assert store.get_run("team-concurrent", run_id).run_id == run_id
        assert run_id in store.list_runs("team-concurrent")
        return run_id

    try:
        with ThreadPoolExecutor(max_workers=len(run_ids)) as executor:
            futures = [executor.submit(persist_and_read, run_id) for run_id in run_ids]
            assert {future.result() for future in futures} == set(run_ids)
        assert set(store.list_runs("team-concurrent")) == set(run_ids)
    finally:
        store.close()
