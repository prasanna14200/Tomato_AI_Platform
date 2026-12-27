"""Bounded, immutable summaries of validated evaluation case results.

Percentiles use nearest rank: sorted observation at ceil(p * n), one based.
Rates are integer basis points, rounded down. Unknown aggregates remain None.
"""

from __future__ import annotations

from dataclasses import dataclass, fields

from services.control_plane.contracts import RevisionDigest
from services.gateway.accounting.pricing import MAX_ACTUAL_TOTAL_TOKENS
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity

from .contracts import (
    MAX_CASE_MONETARY_UNITS,
    MAX_REQUEST_DURATION_MS,
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCaseResult,
    EvaluationDataset,
    EvaluationOutcome,
    EvaluationRunConfig,
    EvaluatorId,
    EvaluatorVersion,
    RunId,
)
from .errors import EvaluationContractError
from .validation import MAX_CASES


@dataclass(frozen=True, slots=True)
class CaseConfiguration:
    case_id: CaseId
    evaluator_id: EvaluatorId
    evaluator_version: EvaluatorVersion
    requested_target: ResolvedTarget | None
    actual_successful_target: ResolvedTarget | None
    resolved_prompt: PromptIdentity | None
    captured_revision: str | None
    captured_digest: RevisionDigest | None


@dataclass(frozen=True, slots=True)
class EvaluationRunSummary:
    run_id: RunId
    dataset_id: DatasetId
    dataset_version: DatasetVersion
    dataset_digest: RevisionDigest
    scheduled_cases: int
    executed_cases: int
    passed_cases: int
    failed_cases: int
    infrastructure_errors: int
    evaluation_errors: int
    cancelled_cases: int
    not_executed_cases: int
    pass_rate_basis_points: int | None
    completion_rate_basis_points: int
    p50_request_latency_ms: int | None
    p95_request_latency_ms: int | None
    latency_observations: int
    confirmed_settled_expenditure_units: int
    confirmed_pending_liability_units: int
    settled_expenditure_units: int | None
    pending_liability_units: int | None
    financial_evidence_complete: bool
    input_tokens: int | None
    output_tokens: int | None
    total_tokens: int | None
    confirmed_input_tokens: int
    confirmed_output_tokens: int
    confirmed_total_tokens: int
    historical_cached_input_tokens: int
    historical_cached_output_tokens: int
    historical_cached_total_tokens: int
    usage_observations: int
    usage_coverage_basis_points: int | None
    actual_provider_attempt_count: int | None
    confirmed_provider_attempt_count: int
    retry_count: int | None
    confirmed_retry_count: int
    fallback_count: int | None
    confirmed_fallback_count: int
    infrastructure_failure_rate_basis_points: int | None
    cache_outcome_counts: tuple[tuple[str, int], ...]
    cache_outcome_observations: int
    case_configurations: tuple[CaseConfiguration, ...]
    mixed_configuration_revisions: bool
    configuration_revision_complete: bool
    homogeneous_benchmark: bool

    def __post_init__(self) -> None:
        if (
            type(self.run_id) is not RunId
            or type(self.dataset_id) is not DatasetId
            or type(self.dataset_version) is not DatasetVersion
            or type(self.dataset_digest) is not RevisionDigest
            or type(self.case_configurations) is not tuple
            or len(self.case_configurations) > MAX_CASES
            or any(type(item) is not CaseConfiguration for item in self.case_configurations)
            or type(self.cache_outcome_counts) is not tuple
            or len(self.cache_outcome_counts) != 5
        ):
            raise EvaluationContractError("invalid_result")
        maximum = MAX_CASES * max(MAX_CASE_MONETARY_UNITS, MAX_ACTUAL_TOTAL_TOKENS)
        for field in fields(self):
            value = getattr(self, field.name)
            if field.name in {
                "financial_evidence_complete",
                "mixed_configuration_revisions",
                "configuration_revision_complete",
                "homogeneous_benchmark",
            }:
                if type(value) is not bool:
                    raise EvaluationContractError("invalid_result")
            elif field.name.endswith("_cases") or field.name.endswith("_observations"):
                if type(value) is not int or not 0 <= value <= MAX_CASES:
                    raise EvaluationContractError("invalid_result")
            elif field.name.endswith("_basis_points"):
                if value is not None and (type(value) is not int or not 0 <= value <= 10_000):
                    raise EvaluationContractError("invalid_result")
            elif field.name.endswith("_latency_ms"):
                if value is not None and (
                    type(value) is not int or not 0 <= value <= MAX_REQUEST_DURATION_MS
                ):
                    raise EvaluationContractError("invalid_result")
            elif field.name.endswith(("_units", "_tokens", "_count")):
                if value is not None and (type(value) is not int or not 0 <= value <= maximum):
                    raise EvaluationContractError("invalid_result")
        if (
            self.scheduled_cases < 1
            or any(
                type(value) is not int or value < 0 or value > MAX_CASES
                for value in (
                    self.infrastructure_errors,
                    self.evaluation_errors,
                    self.cancelled_cases,
                    self.not_executed_cases,
                )
            )
            or self.executed_cases + self.not_executed_cases != self.scheduled_cases
            or sum(
                (
                    self.passed_cases,
                    self.failed_cases,
                    self.infrastructure_errors,
                    self.evaluation_errors,
                    self.cancelled_cases,
                )
            )
            != self.executed_cases
            or self.cache_outcome_observations
            != sum(value for _, value in self.cache_outcome_counts)
            or len(self.case_configurations) != self.executed_cases
            or self.pass_rate_basis_points
            != _rate(self.passed_cases, self.passed_cases + self.failed_cases)
            or any(
                type(name) is not str or type(value) is not int or value < 0
                for name, value in self.cache_outcome_counts
            )
        ):
            raise EvaluationContractError("invalid_result")


def _percentile(sorted_values: list[int], numerator: int, denominator: int) -> int | None:
    if not sorted_values:
        return None
    return sorted_values[(numerator * len(sorted_values) + denominator - 1) // denominator - 1]


def _rate(numerator: int, denominator: int) -> int | None:
    return 10_000 * numerator // denominator if denominator else None


def aggregate_run(
    config: EvaluationRunConfig,
    dataset: EvaluationDataset,
    results: tuple[EvaluationCaseResult, ...] | list[EvaluationCaseResult],
) -> EvaluationRunSummary:
    """Aggregate a run; missing case results count as not executed.

    Cached hits represent historical usage. Their tokens are kept separately and
    their financial amounts are never counted as current expenditure.
    """
    if (
        type(config) is not EvaluationRunConfig
        or type(dataset) is not EvaluationDataset
        or type(results) not in (tuple, list)
        or len(results) > MAX_CASES
    ):
        raise EvaluationContractError("invalid_result")
    config.__post_init__()
    if (config.dataset_id, config.dataset_version, config.dataset_digest) != (
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
    ):
        raise EvaluationContractError("invalid_result")
    cases = {case.case_id: case for case in dataset.cases}
    by_case: dict[CaseId, EvaluationCaseResult] = {}
    for result in results:
        if type(result) is not EvaluationCaseResult:
            raise EvaluationContractError("invalid_result")
        result.__post_init__()
        case = cases.get(result.case_id)
        if (
            case is None
            or result.case_id in by_case
            or result.run_id != config.run_id
            or result.evaluator_id != case.evaluator.evaluator_id
            or result.evaluator_version != case.evaluator.version
        ):
            raise EvaluationContractError("invalid_result")
        by_case[result.case_id] = result
    ordered = [by_case.get(case.case_id) for case in dataset.cases]

    def count(outcome: EvaluationOutcome) -> int:
        return sum(r is not None and r.outcome is outcome for r in ordered)

    passed, failed = count(EvaluationOutcome.PASSED), count(EvaluationOutcome.FAILED)
    infrastructure = count(EvaluationOutcome.INFRASTRUCTURE_ERROR)
    evaluation = count(EvaluationOutcome.EVALUATION_ERROR)
    cancelled = count(EvaluationOutcome.CANCELLED)
    not_executed = len(dataset.cases) - len(by_case) + count(EvaluationOutcome.NOT_EXECUTED)
    executed = passed + failed + infrastructure + evaluation + cancelled
    active = [
        r for r in ordered if r is not None and r.outcome is not EvaluationOutcome.NOT_EXECUTED
    ]
    latencies = sorted(
        r.metrics.request_duration_ms
        for r in active
        if r.metrics is not None and r.metrics.request_duration_ms is not None
    )
    noncached = [r for r in active if r.evidence is None or r.evidence.cache_outcome != "hit"]
    cached = [r for r in active if r.evidence is not None and r.evidence.cache_outcome == "hit"]
    financial_complete = all(
        r.metrics is not None
        and r.metrics.settled_expenditure_units is not None
        and r.metrics.pending_liability_units is not None
        for r in noncached
    )

    def observed(r: EvaluationCaseResult, field: str) -> int | None:
        if (
            field in {"input_tokens", "output_tokens", "total_tokens"}
            and r.metrics is not None
            and r.metrics.usage_provenance == "unknown"
        ):
            return None
        if field in {"actual_attempt_count", "retry_count", "fallback_count"}:
            attempts = r.evidence.attempts if r.evidence is not None else None
            if attempts is not None:
                if field == "actual_attempt_count":
                    return len(attempts)
                if field == "retry_count":
                    return sum(item.retry for item in attempts)
                return sum(item.fallback for item in attempts)
        return getattr(r.metrics, field) if r.metrics is not None else None

    def confirmed(rows: list[EvaluationCaseResult], field: str) -> int:
        return sum(value for r in rows if (value := observed(r, field)) is not None)

    def complete(rows: list[EvaluationCaseResult], field: str) -> bool:
        return all(observed(r, field) is not None for r in rows)

    usage_observations = sum(
        r.metrics is not None
        and r.metrics.usage_provenance != "unknown"
        and all(
            getattr(r.metrics, field) is not None
            for field in ("input_tokens", "output_tokens", "total_tokens")
        )
        for r in active
    )
    attempts_complete = complete(noncached, "actual_attempt_count")
    retry_complete = complete(noncached, "retry_count")
    fallback_complete = complete(noncached, "fallback_count")
    cache_counts = tuple(
        (
            outcome,
            sum(r.evidence is not None and r.evidence.cache_outcome == outcome for r in active),
        )
        for outcome in ("hit", "miss", "bypass", "unavailable", "unsafe")
    )
    configurations = tuple(
        CaseConfiguration(
            r.case_id,
            r.evaluator_id,
            r.evaluator_version,
            r.evidence.requested_target if r.evidence else config.requested_target,
            r.evidence.actual_successful_target if r.evidence else None,
            r.evidence.resolved_prompt if r.evidence else config.requested_prompt,
            r.evidence.captured_revision if r.evidence else None,
            r.evidence.captured_digest if r.evidence else None,
        )
        for r in active
    )
    revisions = {
        (c.captured_revision, c.captured_digest)
        for c in configurations
        if c.captured_revision is not None
    }
    revision_complete = all(c.captured_revision is not None for c in configurations)
    mixed = len(revisions) > 1
    settled = confirmed(noncached, "settled_expenditure_units")
    pending = confirmed(noncached, "pending_liability_units")
    financial_complete = financial_complete and all(
        r.metrics is None
        or (
            r.metrics.settled_expenditure_units in (None, 0)
            and r.metrics.pending_liability_units in (None, 0)
        )
        for r in cached
    )
    return EvaluationRunSummary(
        run_id=config.run_id,
        dataset_id=dataset.dataset_id,
        dataset_version=dataset.version,
        dataset_digest=dataset.digest,
        scheduled_cases=len(dataset.cases),
        executed_cases=executed,
        passed_cases=passed,
        failed_cases=failed,
        infrastructure_errors=infrastructure,
        evaluation_errors=evaluation,
        cancelled_cases=cancelled,
        not_executed_cases=not_executed,
        pass_rate_basis_points=_rate(passed, passed + failed),
        completion_rate_basis_points=_rate(executed, len(dataset.cases)) or 0,
        p50_request_latency_ms=_percentile(latencies, 50, 100),
        p95_request_latency_ms=_percentile(latencies, 95, 100),
        latency_observations=len(latencies),
        confirmed_settled_expenditure_units=settled,
        confirmed_pending_liability_units=pending,
        settled_expenditure_units=settled if financial_complete else None,
        pending_liability_units=pending if financial_complete else None,
        financial_evidence_complete=financial_complete,
        input_tokens=confirmed(noncached, "input_tokens")
        if complete(noncached, "input_tokens")
        else None,
        output_tokens=confirmed(noncached, "output_tokens")
        if complete(noncached, "output_tokens")
        else None,
        total_tokens=confirmed(noncached, "total_tokens")
        if complete(noncached, "total_tokens")
        else None,
        confirmed_input_tokens=confirmed(noncached, "input_tokens"),
        confirmed_output_tokens=confirmed(noncached, "output_tokens"),
        confirmed_total_tokens=confirmed(noncached, "total_tokens"),
        historical_cached_input_tokens=confirmed(cached, "input_tokens"),
        historical_cached_output_tokens=confirmed(cached, "output_tokens"),
        historical_cached_total_tokens=confirmed(cached, "total_tokens"),
        usage_observations=usage_observations,
        usage_coverage_basis_points=_rate(usage_observations, executed),
        actual_provider_attempt_count=confirmed(noncached, "actual_attempt_count")
        if attempts_complete
        else None,
        confirmed_provider_attempt_count=confirmed(noncached, "actual_attempt_count"),
        retry_count=confirmed(noncached, "retry_count") if retry_complete else None,
        confirmed_retry_count=confirmed(noncached, "retry_count"),
        fallback_count=confirmed(noncached, "fallback_count") if fallback_complete else None,
        confirmed_fallback_count=confirmed(noncached, "fallback_count"),
        infrastructure_failure_rate_basis_points=_rate(infrastructure, executed),
        cache_outcome_counts=cache_counts,
        cache_outcome_observations=sum(value for _, value in cache_counts),
        case_configurations=configurations,
        mixed_configuration_revisions=mixed,
        configuration_revision_complete=revision_complete,
        homogeneous_benchmark=revision_complete and not mixed,
    )
