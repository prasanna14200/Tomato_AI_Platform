"""Tenant-scoped SQLite persistence for accepted evaluation case results."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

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
from services.evaluation.metrics import CaseConfiguration, EvaluationRunSummary
from services.evaluation.validation import require_identity
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.correlation import RequestId, TraceId

SCHEMA_VERSION = 3
MAX_RETRIEVE_RUNS = 1_000


class EvaluationPersistenceError(ValueError):
    def __init__(self, reason: str = "persistence_error") -> None:
        allowed = {
            "persistence_error",
            "invalid_record",
            "not_found",
            "duplicate_run",
            "duplicate_case",
            "cross_tenant",
            "unsupported_schema",
            "database_closed",
        }
        if reason not in allowed:
            reason = "persistence_error"
        super().__init__("Evaluation persistence operation failed.")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class PersistedEvaluationCase:
    order: int
    result: EvaluationCaseResult
    financial_status: Literal["unknown", "not_required", "complete", "incomplete"] = "unknown"

    def __post_init__(self) -> None:
        if type(self.order) is not int or not 1 <= self.order <= 100:
            raise EvaluationPersistenceError("invalid_record")
        if type(self.result) is not EvaluationCaseResult:
            raise EvaluationPersistenceError("invalid_record")
        try:
            self.result.__post_init__()
        except Exception as error:
            raise EvaluationPersistenceError("invalid_record") from error
        if self.financial_status not in {"unknown", "not_required", "complete", "incomplete"}:
            raise EvaluationPersistenceError("invalid_record")


@dataclass(frozen=True, slots=True)
class PersistedEvaluationRun:
    run_id: RunId
    dataset_id: DatasetId
    dataset_version: DatasetVersion
    dataset_digest: RevisionDigest
    status: Literal["completed", "partial", "cancelled"]
    cache_mode: Literal["unknown", "normal", "evaluation_bypass"]
    cases: tuple[PersistedEvaluationCase, ...]
    tenant_id: str | None = field(default=None, repr=False, compare=False)
    summary: EvaluationRunSummary | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        for identity in (self.run_id, self.dataset_id, self.dataset_version, self.dataset_digest):
            try:
                identity.__post_init__()
            except Exception as error:
                raise EvaluationPersistenceError("invalid_record") from error
        if self.status not in {"completed", "partial", "cancelled"}:
            raise EvaluationPersistenceError("invalid_record")
        if self.cache_mode not in {"unknown", "normal", "evaluation_bypass"}:
            raise EvaluationPersistenceError("invalid_record")
        if self.tenant_id is not None:
            try:
                require_identity(self.tenant_id)
            except Exception as error:
                raise EvaluationPersistenceError("invalid_record") from error
        if self.summary is not None:
            if type(self.summary) is not EvaluationRunSummary:
                raise EvaluationPersistenceError("invalid_record")
            try:
                self.summary.__post_init__()
            except Exception as error:
                raise EvaluationPersistenceError("invalid_record") from error
        if type(self.cases) not in (tuple, list) or not 1 <= len(self.cases) <= 100:
            raise EvaluationPersistenceError("invalid_record")
        copied = tuple(self.cases)
        if any(type(item) is not PersistedEvaluationCase for item in copied):
            raise EvaluationPersistenceError("invalid_record")
        if tuple(item.order for item in copied) != tuple(range(1, len(copied) + 1)):
            raise EvaluationPersistenceError("invalid_record")
        if len({item.result.case_id.value for item in copied}) != len(copied):
            raise EvaluationPersistenceError("invalid_record")
        if any(item.result.run_id != self.run_id for item in copied):
            raise EvaluationPersistenceError("invalid_record")
        object.__setattr__(self, "cases", copied)


def _decimal_units(value: int | None) -> str | None:
    if value is None:
        return None
    if type(value) is not int or value < 0 or value.bit_length() > 256:
        raise EvaluationPersistenceError("invalid_record")
    return str(value)


def _parse_decimal_units(value: str | None) -> int | None:
    if value is None:
        return None
    if type(value) is not str or not value.isascii() or not value.isdigit():
        raise EvaluationPersistenceError("invalid_record")
    if len(value) > 78 or (len(value) > 1 and value.startswith("0")):
        raise EvaluationPersistenceError("invalid_record")
    return int(value)


def _target_text(target: ResolvedTarget | None) -> str | None:
    if target is None:
        return None
    return f"{target.provider}/{target.model}"


def _parse_target(value: str | None) -> ResolvedTarget | None:
    if value is None:
        return None
    parts = value.split("/", 1)
    if len(parts) != 2:
        raise EvaluationPersistenceError("invalid_record")
    try:
        return ResolvedTarget(parts[0], parts[1])
    except (ValueError, TypeError) as error:
        raise EvaluationPersistenceError("invalid_record") from error


def _summary_payload(summary: EvaluationRunSummary) -> str:
    if type(summary) is not EvaluationRunSummary:
        raise EvaluationPersistenceError("invalid_record")
    try:
        summary.__post_init__()
    except Exception as error:
        raise EvaluationPersistenceError("invalid_record") from error

    configurations = []
    for item in summary.case_configurations:
        configurations.append(
            {
                "case_id": item.case_id.value,
                "evaluator_id": item.evaluator_id.value,
                "evaluator_version": item.evaluator_version.value,
                "requested_target": _target_text(item.requested_target),
                "actual_successful_target": _target_text(item.actual_successful_target),
                "prompt_id": item.resolved_prompt.prompt_id if item.resolved_prompt else None,
                "prompt_version": item.resolved_prompt.version if item.resolved_prompt else None,
                "captured_revision": item.captured_revision,
                "captured_digest": item.captured_digest.value if item.captured_digest else None,
            }
        )
    payload = {
        "run_id": summary.run_id.value,
        "dataset_id": summary.dataset_id.value,
        "dataset_version": summary.dataset_version.value,
        "dataset_digest": summary.dataset_digest.value,
        "scheduled_cases": summary.scheduled_cases,
        "executed_cases": summary.executed_cases,
        "passed_cases": summary.passed_cases,
        "failed_cases": summary.failed_cases,
        "infrastructure_errors": summary.infrastructure_errors,
        "evaluation_errors": summary.evaluation_errors,
        "cancelled_cases": summary.cancelled_cases,
        "not_executed_cases": summary.not_executed_cases,
        "pass_rate_basis_points": summary.pass_rate_basis_points,
        "completion_rate_basis_points": summary.completion_rate_basis_points,
        "p50_request_latency_ms": summary.p50_request_latency_ms,
        "p95_request_latency_ms": summary.p95_request_latency_ms,
        "latency_observations": summary.latency_observations,
        "confirmed_settled_expenditure_units": summary.confirmed_settled_expenditure_units,
        "confirmed_pending_liability_units": summary.confirmed_pending_liability_units,
        "settled_expenditure_units": summary.settled_expenditure_units,
        "pending_liability_units": summary.pending_liability_units,
        "financial_evidence_complete": summary.financial_evidence_complete,
        "input_tokens": summary.input_tokens,
        "output_tokens": summary.output_tokens,
        "total_tokens": summary.total_tokens,
        "confirmed_input_tokens": summary.confirmed_input_tokens,
        "confirmed_output_tokens": summary.confirmed_output_tokens,
        "confirmed_total_tokens": summary.confirmed_total_tokens,
        "historical_cached_input_tokens": summary.historical_cached_input_tokens,
        "historical_cached_output_tokens": summary.historical_cached_output_tokens,
        "historical_cached_total_tokens": summary.historical_cached_total_tokens,
        "usage_observations": summary.usage_observations,
        "usage_coverage_basis_points": summary.usage_coverage_basis_points,
        "actual_provider_attempt_count": summary.actual_provider_attempt_count,
        "confirmed_provider_attempt_count": summary.confirmed_provider_attempt_count,
        "retry_count": summary.retry_count,
        "confirmed_retry_count": summary.confirmed_retry_count,
        "fallback_count": summary.fallback_count,
        "confirmed_fallback_count": summary.confirmed_fallback_count,
        "infrastructure_failure_rate_basis_points": (
            summary.infrastructure_failure_rate_basis_points
        ),
        "cache_outcome_counts": list(summary.cache_outcome_counts),
        "cache_outcome_observations": summary.cache_outcome_observations,
        "case_configurations": configurations,
        "mixed_configuration_revisions": summary.mixed_configuration_revisions,
        "configuration_revision_complete": summary.configuration_revision_complete,
        "homogeneous_benchmark": summary.homogeneous_benchmark,
    }
    try:
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
            "utf-8"
        )
    except (TypeError, ValueError, UnicodeError) as error:
        raise EvaluationPersistenceError("invalid_record") from error
    if len(raw) > 1_048_576:
        raise EvaluationPersistenceError("invalid_record")
    return raw.decode("ascii")


def _summary_from_json(raw: str) -> EvaluationRunSummary:
    if type(raw) is not str or not raw or len(raw) > 1_048_576:
        raise EvaluationPersistenceError("invalid_record")
    try:
        payload = json.loads(raw)
        if type(payload) is not dict:
            raise EvaluationPersistenceError("invalid_record")
    except (json.JSONDecodeError, UnicodeError, TypeError, ValueError) as error:
        raise EvaluationPersistenceError("invalid_record") from error

    required = {
        "run_id",
        "dataset_id",
        "dataset_version",
        "dataset_digest",
        "scheduled_cases",
        "executed_cases",
        "passed_cases",
        "failed_cases",
        "infrastructure_errors",
        "evaluation_errors",
        "cancelled_cases",
        "not_executed_cases",
        "pass_rate_basis_points",
        "completion_rate_basis_points",
        "p50_request_latency_ms",
        "p95_request_latency_ms",
        "latency_observations",
        "confirmed_settled_expenditure_units",
        "confirmed_pending_liability_units",
        "settled_expenditure_units",
        "pending_liability_units",
        "financial_evidence_complete",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "confirmed_input_tokens",
        "confirmed_output_tokens",
        "confirmed_total_tokens",
        "historical_cached_input_tokens",
        "historical_cached_output_tokens",
        "historical_cached_total_tokens",
        "usage_observations",
        "usage_coverage_basis_points",
        "actual_provider_attempt_count",
        "confirmed_provider_attempt_count",
        "retry_count",
        "confirmed_retry_count",
        "fallback_count",
        "confirmed_fallback_count",
        "infrastructure_failure_rate_basis_points",
        "cache_outcome_counts",
        "cache_outcome_observations",
        "case_configurations",
        "mixed_configuration_revisions",
        "configuration_revision_complete",
        "homogeneous_benchmark",
    }
    if set(payload) != required:
        raise EvaluationPersistenceError("invalid_record")
    configurations = []
    if type(payload["case_configurations"]) is not list:
        raise EvaluationPersistenceError("invalid_record")
    for item in payload["case_configurations"]:
        if type(item) is not dict or set(item) != {
            "case_id",
            "evaluator_id",
            "evaluator_version",
            "requested_target",
            "actual_successful_target",
            "prompt_id",
            "prompt_version",
            "captured_revision",
            "captured_digest",
        }:
            raise EvaluationPersistenceError("invalid_record")
        prompt = None
        if item["prompt_id"] is not None:
            prompt = PromptIdentity(item["prompt_id"], item["prompt_version"])
        configurations.append(
            CaseConfiguration(
                CaseId(item["case_id"]),
                EvaluatorId(item["evaluator_id"]),
                EvaluatorVersion(item["evaluator_version"]),
                _parse_target(item["requested_target"]),
                _parse_target(item["actual_successful_target"]),
                prompt,
                item["captured_revision"],
                RevisionDigest(item["captured_digest"])
                if item["captured_digest"] is not None
                else None,
            )
        )
    cache_counts = tuple(tuple(pair) for pair in payload["cache_outcome_counts"])
    try:
        summary = EvaluationRunSummary(
            RunId(payload["run_id"]),
            DatasetId(payload["dataset_id"]),
            DatasetVersion(payload["dataset_version"]),
            RevisionDigest(payload["dataset_digest"]),
            payload["scheduled_cases"],
            payload["executed_cases"],
            payload["passed_cases"],
            payload["failed_cases"],
            payload["infrastructure_errors"],
            payload["evaluation_errors"],
            payload["cancelled_cases"],
            payload["not_executed_cases"],
            payload["pass_rate_basis_points"],
            payload["completion_rate_basis_points"],
            payload["p50_request_latency_ms"],
            payload["p95_request_latency_ms"],
            payload["latency_observations"],
            payload["confirmed_settled_expenditure_units"],
            payload["confirmed_pending_liability_units"],
            payload["settled_expenditure_units"],
            payload["pending_liability_units"],
            payload["financial_evidence_complete"],
            payload["input_tokens"],
            payload["output_tokens"],
            payload["total_tokens"],
            payload["confirmed_input_tokens"],
            payload["confirmed_output_tokens"],
            payload["confirmed_total_tokens"],
            payload["historical_cached_input_tokens"],
            payload["historical_cached_output_tokens"],
            payload["historical_cached_total_tokens"],
            payload["usage_observations"],
            payload["usage_coverage_basis_points"],
            payload["actual_provider_attempt_count"],
            payload["confirmed_provider_attempt_count"],
            payload["retry_count"],
            payload["confirmed_retry_count"],
            payload["fallback_count"],
            payload["confirmed_fallback_count"],
            payload["infrastructure_failure_rate_basis_points"],
            tuple(cache_counts),
            payload["cache_outcome_observations"],
            tuple(configurations),
            payload["mixed_configuration_revisions"],
            payload["configuration_revision_complete"],
            payload["homogeneous_benchmark"],
        )
        summary.__post_init__()
    except Exception as error:
        raise EvaluationPersistenceError("invalid_record") from error
    return summary


class EvaluationPersistenceStore:
    """Explicitly owned, tenant-scoped SQLite evaluation store."""

    def __init__(self, database_path: str | os.PathLike[str]) -> None:
        if isinstance(database_path, bytes) or not isinstance(database_path, (str, os.PathLike)):
            raise EvaluationPersistenceError("invalid_record")
        path = os.fspath(database_path)
        if type(path) is not str or not path:
            raise EvaluationPersistenceError("invalid_record")
        self._path = Path(path)
        self._connection: sqlite3.Connection | None = None
        self._lock = threading.RLock()

    def __enter__(self) -> EvaluationPersistenceStore:
        self.initialize()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _open(self) -> sqlite3.Connection:
        if self._connection is None:
            try:
                self._connection = sqlite3.connect(
                    str(self._path),
                    timeout=5.0,
                    isolation_level=None,
                    check_same_thread=False,
                )
                self._connection.row_factory = sqlite3.Row
                self._connection.execute("PRAGMA foreign_keys = ON")
                self._connection.execute("PRAGMA busy_timeout = 5000")
            except sqlite3.Error as error:
                raise EvaluationPersistenceError("persistence_error") from error
        return self._connection

    def initialize(self) -> None:
        connection = self._open()
        try:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS evaluation_schema_meta "
                "(key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS evaluation_runs ("
                "run_id TEXT PRIMARY KEY,"
                "tenant_id TEXT NOT NULL,"
                "dataset_id TEXT NOT NULL,"
                "dataset_version TEXT NOT NULL,"
                "dataset_digest TEXT NOT NULL,"
                "status TEXT NOT NULL,"
                "cache_mode TEXT NOT NULL,"
                "mixed_configuration INTEGER NOT NULL,"
                "case_count INTEGER NOT NULL"
                ")"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS evaluation_cases ("
                "run_id TEXT NOT NULL,"
                "tenant_id TEXT NOT NULL,"
                "case_order INTEGER NOT NULL,"
                "case_id TEXT NOT NULL,"
                "evaluator_id TEXT NOT NULL,"
                "evaluator_version TEXT NOT NULL,"
                "outcome TEXT NOT NULL,"
                "score_basis_points INTEGER,"
                "failure_category TEXT,"
                "request_duration_ms INTEGER,"
                "input_tokens INTEGER,"
                "output_tokens INTEGER,"
                "total_tokens INTEGER,"
                "actual_attempt_count INTEGER,"
                "retry_count INTEGER,"
                "fallback_count INTEGER,"
                "settled_units TEXT,"
                "pending_units TEXT,"
                "financial_status TEXT NOT NULL,"
                "requested_target TEXT,"
                "actual_target TEXT,"
                "prompt_id TEXT,"
                "prompt_version TEXT,"
                "captured_revision TEXT,"
                "captured_digest TEXT,"
                "cache_outcome TEXT,"
                "request_id TEXT,"
                "trace_id TEXT,"
                "usage_provenance TEXT,"
                "PRIMARY KEY(run_id, case_id),"
                "UNIQUE(run_id, case_order),"
                "FOREIGN KEY(run_id) REFERENCES evaluation_runs(run_id) ON DELETE RESTRICT"
                ")"
            )
            case_columns = {
                row["name"] for row in connection.execute("PRAGMA table_info(evaluation_cases)")
            }
            for column in ("request_id", "trace_id"):
                if column not in case_columns:
                    connection.execute(f"ALTER TABLE evaluation_cases ADD COLUMN {column} TEXT")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS evaluation_run_summaries ("
                "run_id TEXT PRIMARY KEY,"
                "tenant_id TEXT NOT NULL,"
                "schema_version INTEGER NOT NULL,"
                "summary_json TEXT NOT NULL,"
                "FOREIGN KEY(run_id) REFERENCES evaluation_runs(run_id) ON DELETE RESTRICT"
                ")"
            )
            existing = connection.execute(
                "SELECT value FROM evaluation_schema_meta WHERE key = ?",
                ("schema_version",),
            ).fetchone()
            if existing is None:
                connection.execute(
                    "INSERT INTO evaluation_schema_meta(key, value) VALUES (?, ?)",
                    ("schema_version", str(SCHEMA_VERSION)),
                )
            elif existing["value"] in {"1", "2", "3"}:
                if existing["value"] != str(SCHEMA_VERSION):
                    connection.execute(
                        "UPDATE evaluation_run_summaries SET schema_version=? "
                        "WHERE schema_version IN (?, ?)",
                        (SCHEMA_VERSION, 1, 2),
                    )
                    connection.execute(
                        "UPDATE evaluation_schema_meta SET value=? WHERE key=?",
                        (str(SCHEMA_VERSION), "schema_version"),
                    )
            else:
                raise EvaluationPersistenceError("unsupported_schema")
            connection.execute("COMMIT")
        except EvaluationPersistenceError:
            connection.execute("ROLLBACK")
            raise
        except sqlite3.Error as error:
            connection.execute("ROLLBACK")
            raise EvaluationPersistenceError("persistence_error") from error

    def save_run(
        self,
        team_id: str,
        run: PersistedEvaluationRun,
        summary: EvaluationRunSummary | None = None,
    ) -> None:
        with self._lock:
            self._save_run(team_id, run, summary)

    def _save_run(
        self,
        team_id: str,
        run: PersistedEvaluationRun,
        summary: EvaluationRunSummary | None = None,
    ) -> None:
        try:
            require_identity(team_id)
        except Exception as error:
            raise EvaluationPersistenceError("invalid_record") from error
        if type(run) is not PersistedEvaluationRun:
            raise EvaluationPersistenceError("invalid_record")
        try:
            run.__post_init__()
        except EvaluationPersistenceError:
            raise
        if run.tenant_id is not None and run.tenant_id != team_id:
            raise EvaluationPersistenceError("cross_tenant")
        summary = run.summary if summary is None else summary
        if summary is not None:
            if type(summary) is not EvaluationRunSummary:
                raise EvaluationPersistenceError("invalid_record")
            summary.__post_init__()
            if summary.run_id != run.run_id:
                raise EvaluationPersistenceError("invalid_record")

        revision_keys: set[tuple[str | None, str | None]] = set()
        for case in run.cases:
            evidence = case.result.evidence
            if evidence is not None and evidence.captured_revision is not None:
                revision_keys.add((evidence.captured_revision, evidence.captured_digest.value))

        mixed = len(revision_keys) > 1
        connection = self._open()
        try:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT tenant_id FROM evaluation_runs WHERE run_id = ?",
                (run.run_id.value,),
            ).fetchone()
            if existing is not None:
                if existing["tenant_id"] != team_id:
                    raise EvaluationPersistenceError("cross_tenant")
                raise EvaluationPersistenceError("duplicate_run")

            connection.execute(
                "INSERT INTO evaluation_runs("
                "run_id,tenant_id,dataset_id,dataset_version,dataset_digest,status,"
                "cache_mode,mixed_configuration,case_count"
                ") VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    run.run_id.value,
                    team_id,
                    run.dataset_id.value,
                    run.dataset_version.value,
                    run.dataset_digest.value,
                    run.status,
                    run.cache_mode,
                    1 if mixed else 0,
                    len(run.cases),
                ),
            )
            for case in run.cases:
                result = case.result
                metrics = result.metrics
                evidence = result.evidence
                requested = evidence.requested_target if evidence is not None else None
                actual = evidence.actual_successful_target if evidence is not None else None
                prompt = evidence.resolved_prompt if evidence is not None else None
                revision = evidence.captured_revision if evidence is not None else None
                digest = (
                    evidence.captured_digest.value
                    if evidence is not None and evidence.captured_digest is not None
                    else None
                )
                cache = evidence.cache_outcome if evidence is not None else None
                request_id = (
                    evidence.request_id.value
                    if evidence is not None and evidence.request_id
                    else None
                )
                trace_id = (
                    evidence.trace_id.value if evidence is not None and evidence.trace_id else None
                )
                usage = metrics.usage_provenance if metrics is not None else None
                connection.execute(
                    "INSERT INTO evaluation_cases("
                    "run_id,tenant_id,case_order,case_id,evaluator_id,evaluator_version,"
                    "outcome,score_basis_points,failure_category,request_duration_ms,"
                    "input_tokens,output_tokens,total_tokens,actual_attempt_count,retry_count,"
                    "fallback_count,settled_units,pending_units,financial_status,"
                    "requested_target,actual_target,prompt_id,prompt_version,"
                    "captured_revision,captured_digest,cache_outcome,request_id,trace_id,"
                    "usage_provenance"
                    ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        run.run_id.value,
                        team_id,
                        case.order,
                        result.case_id.value,
                        result.evaluator_id.value,
                        result.evaluator_version.value,
                        result.outcome.value,
                        result.score_basis_points,
                        result.failure_category,
                        metrics.request_duration_ms if metrics is not None else None,
                        metrics.input_tokens if metrics is not None else None,
                        metrics.output_tokens if metrics is not None else None,
                        metrics.total_tokens if metrics is not None else None,
                        metrics.actual_attempt_count if metrics is not None else None,
                        metrics.retry_count if metrics is not None else None,
                        metrics.fallback_count if metrics is not None else None,
                        _decimal_units(metrics.settled_expenditure_units)
                        if metrics is not None
                        else None,
                        _decimal_units(metrics.pending_liability_units)
                        if metrics is not None
                        else None,
                        case.financial_status,
                        _target_text(requested),
                        _target_text(actual),
                        prompt.prompt_id if prompt is not None else None,
                        prompt.version if prompt is not None else None,
                        revision,
                        digest,
                        cache,
                        request_id,
                        trace_id,
                        usage,
                    ),
                )
            if summary is not None:
                connection.execute(
                    "INSERT INTO evaluation_run_summaries("
                    "run_id,tenant_id,schema_version,summary_json"
                    ") VALUES (?,?,?,?)",
                    (
                        run.run_id.value,
                        team_id,
                        SCHEMA_VERSION,
                        _summary_payload(summary),
                    ),
                )
            connection.execute("COMMIT")
        except EvaluationPersistenceError as error:
            connection.execute("ROLLBACK")
            raise error
        except sqlite3.IntegrityError as error:
            connection.execute("ROLLBACK")
            message = str(error)
            if (
                "UNIQUE constraint failed: evaluation_cases.run_id" in message
                or "UNIQUE constraint failed: evaluation_cases.case_id" in message
                or "UNIQUE constraint failed: evaluation_cases.case_order" in message
            ):
                raise EvaluationPersistenceError("duplicate_case") from error
            raise EvaluationPersistenceError("persistence_error") from error
        except sqlite3.Error as error:
            connection.execute("ROLLBACK")
            raise EvaluationPersistenceError("persistence_error") from error

    def get_run(self, team_id: str, run_id: RunId) -> PersistedEvaluationRun:
        with self._lock:
            return self._get_run(team_id, run_id)

    def _get_run(self, team_id: str, run_id: RunId) -> PersistedEvaluationRun:
        try:
            require_identity(team_id)
            if type(run_id) is not RunId:
                raise EvaluationPersistenceError("invalid_record")
            run_id.__post_init__()
        except EvaluationPersistenceError:
            raise
        except Exception as error:
            raise EvaluationPersistenceError("invalid_record") from error
        connection = self._open()
        try:
            row = connection.execute(
                "SELECT * FROM evaluation_runs WHERE run_id = ?",
                (run_id.value,),
            ).fetchone()
            if row is None or row["tenant_id"] != team_id:
                raise EvaluationPersistenceError("not_found")
            case_rows = connection.execute(
                "SELECT * FROM evaluation_cases "
                "WHERE run_id = ? AND tenant_id = ? "
                "ORDER BY case_order ASC LIMIT ?",
                (run_id.value, team_id, 100),
            ).fetchall()
            if len(case_rows) != row["case_count"]:
                raise EvaluationPersistenceError("persistence_error")
            cases = tuple(self._decode_case(row_case) for row_case in case_rows)
            summary_row = connection.execute(
                "SELECT tenant_id,schema_version,summary_json "
                "FROM evaluation_run_summaries WHERE run_id = ?",
                (run_id.value,),
            ).fetchone()
            summary = None
            if summary_row is not None:
                if (
                    summary_row["tenant_id"] != team_id
                    or summary_row["schema_version"] != SCHEMA_VERSION
                ):
                    raise EvaluationPersistenceError("persistence_error")
                summary = _summary_from_json(summary_row["summary_json"])
            return PersistedEvaluationRun(
                RunId(row["run_id"]),
                DatasetId(row["dataset_id"]),
                DatasetVersion(row["dataset_version"]),
                RevisionDigest(row["dataset_digest"]),
                row["status"],
                row["cache_mode"],
                cases,
                team_id,
                summary,
            )
        except EvaluationPersistenceError:
            raise
        except sqlite3.Error as error:
            raise EvaluationPersistenceError("persistence_error") from error

    def list_runs(
        self,
        team_id: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[RunId, ...]:
        with self._lock:
            return self._list_runs(team_id, limit=limit, offset=offset)

    def _list_runs(
        self,
        team_id: str,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[RunId, ...]:
        try:
            require_identity(team_id)
            if type(limit) is not int or type(offset) is not int:
                raise EvaluationPersistenceError("invalid_record")
            if not 1 <= limit <= MAX_RETRIEVE_RUNS or not 0 <= offset <= 10_000:
                raise EvaluationPersistenceError("invalid_record")
        except EvaluationPersistenceError:
            raise
        except Exception as error:
            raise EvaluationPersistenceError("invalid_record") from error
        connection = self._open()
        try:
            rows = connection.execute(
                "SELECT run_id FROM evaluation_runs "
                "WHERE tenant_id = ? ORDER BY run_id ASC LIMIT ? OFFSET ?",
                (team_id, limit, offset),
            ).fetchall()
            return tuple(RunId(row["run_id"]) for row in rows)
        except sqlite3.Error as error:
            raise EvaluationPersistenceError("persistence_error") from error

    def get_run_summary(
        self,
        team_id: str,
        run_id: RunId,
    ) -> EvaluationRunSummary:
        run = self.get_run(team_id, run_id)
        if run.summary is None:
            raise EvaluationPersistenceError("not_found")
        return run.summary

    def _decode_case(self, row: sqlite3.Row) -> PersistedEvaluationCase:
        evidence = None
        if any(
            row[name] is not None
            for name in (
                "requested_target",
                "actual_target",
                "prompt_id",
                "captured_revision",
                "captured_digest",
                "cache_outcome",
                "request_id",
                "trace_id",
            )
        ):
            evidence = EvaluationExecutionEvidence(
                requested_target=_parse_target(row["requested_target"]),
                actual_successful_target=_parse_target(row["actual_target"]),
                attempts=() if row["cache_outcome"] == "hit" else None,
                captured_revision=row["captured_revision"],
                captured_digest=(
                    RevisionDigest(row["captured_digest"])
                    if row["captured_digest"] is not None
                    else None
                ),
                resolved_prompt=(
                    PromptIdentity(row["prompt_id"], row["prompt_version"])
                    if row["prompt_id"] is not None
                    else None
                ),
                request_id=RequestId(row["request_id"]) if row["request_id"] is not None else None,
                trace_id=TraceId(row["trace_id"]) if row["trace_id"] is not None else None,
                cache_outcome=row["cache_outcome"],
            )
        metrics = EvaluationMetrics(
            request_duration_ms=row["request_duration_ms"],
            input_tokens=row["input_tokens"],
            output_tokens=row["output_tokens"],
            total_tokens=row["total_tokens"],
            actual_attempt_count=row["actual_attempt_count"],
            retry_count=row["retry_count"],
            fallback_count=row["fallback_count"],
            settled_expenditure_units=_parse_decimal_units(row["settled_units"]),
            pending_liability_units=_parse_decimal_units(row["pending_units"]),
            usage_provenance=row["usage_provenance"],
        )
        outcome = EvaluationOutcome(row["outcome"])
        result = EvaluationCaseResult(
            run_id=RunId(row["run_id"]),
            case_id=CaseId(row["case_id"]),
            evaluator_id=EvaluatorId(row["evaluator_id"]),
            evaluator_version=EvaluatorVersion(row["evaluator_version"]),
            outcome=outcome,
            score_basis_points=row["score_basis_points"],
            evidence=evidence,
            metrics=metrics,
            failure_category=row["failure_category"],
        )
        return PersistedEvaluationCase(
            order=row["case_order"],
            result=result,
            financial_status=row["financial_status"],
        )
