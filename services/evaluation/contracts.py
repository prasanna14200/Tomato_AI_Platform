"""Immutable, structural evaluation contracts; no execution or trust issuance.

Dataset digest input is canonical UTF-8 JSON of schema_version, dataset_id,
dataset_version and ordered case documents, excluding digest itself, with the
domain prefix b"tomato:evaluation-dataset:v1\\0". Object keys sort; list and
text order are retained. A digest identifies content, not its author or owner.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Literal
from uuid import UUID, uuid4

from pydantic import ValidationError

from services.control_plane.contracts import RevisionDigest
from services.control_plane.errors import ControlPlaneError
from services.control_plane.validation import require_target, require_version
from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS
from services.gateway.accounting.pricing import MAX_ACTUAL_TOKENS_PER_FIELD, MAX_ACTUAL_TOTAL_TOKENS
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import RequestId, TraceId

from .errors import EvaluationContractError
from .validation import (
    MAX_CASE_BYTES,
    MAX_CASES,
    MAX_DATASET_BYTES,
    bounded_json_bytes,
    require_identity,
    require_strict_int,
)

DATASET_SCHEMA_VERSION = 1
DATASET_DIGEST_DOMAIN = b"tomato:evaluation-dataset:v1\0"
MAX_CASE_MONETARY_UNITS = 32 * MAX_ATTEMPT_COST_UNITS
MAX_REQUEST_DURATION_MS = 3_600_000
_EVALUATORS = frozenset(
    {
        "exact_text",
        "normalized_text",
        "required_substring",
        "json_shape",
        "tool_name",
        "tool_arguments",
    }
)
_JSON_TYPES = frozenset({"string", "integer", "number", "boolean", "object", "array", "null"})
_FAILURE_CATEGORIES = frozenset(
    {
        "transport",
        "timeout",
        "provider",
        "policy",
        "accounting",
        "scorer",
        "cancelled",
        "not_executed",
    }
)


@dataclass(frozen=True, slots=True)
class DatasetId:
    value: str

    def __post_init__(self) -> None:
        require_identity(self.value)


@dataclass(frozen=True, slots=True)
class DatasetVersion:
    value: str

    def __post_init__(self) -> None:
        require_identity(self.value, version=True)


@dataclass(frozen=True, slots=True)
class CaseId:
    value: str

    def __post_init__(self) -> None:
        require_identity(self.value)


@dataclass(frozen=True, slots=True)
class EvaluatorId:
    value: str

    def __post_init__(self) -> None:
        require_identity(self.value)


@dataclass(frozen=True, slots=True)
class EvaluatorVersion:
    value: str

    def __post_init__(self) -> None:
        require_identity(self.value, version=True)


@dataclass(frozen=True, slots=True)
class RunId:
    value: str

    def __post_init__(self) -> None:
        if type(self.value) is not str or len(self.value) != 32:
            raise EvaluationContractError("invalid_identity")
        try:
            if UUID(hex=self.value).version != 4 or self.value != self.value.lower():
                raise ValueError
        except ValueError:
            raise EvaluationContractError("invalid_identity") from None

    @classmethod
    def new(cls) -> RunId:
        return cls(uuid4().hex)


@dataclass(frozen=True, slots=True)
class EvaluatorSpec:
    kind: Literal[
        "exact_text",
        "normalized_text",
        "required_substring",
        "json_shape",
        "tool_name",
        "tool_arguments",
    ]
    evaluator_id: EvaluatorId
    version: EvaluatorVersion

    def __post_init__(self) -> None:
        if (
            type(self.kind) is not str
            or self.kind not in _EVALUATORS
            or type(self.evaluator_id) is not EvaluatorId
            or type(self.version) is not EvaluatorVersion
            or self.evaluator_id.value != self.kind
            or self.version.value != "v1"
        ):
            raise EvaluationContractError("invalid_evaluator")
        self.evaluator_id.__post_init__()
        self.version.__post_init__()

    @classmethod
    def builtin(cls, kind: str) -> EvaluatorSpec:
        if type(kind) is not str or kind not in _EVALUATORS:
            raise EvaluationContractError("invalid_evaluator")
        return cls(kind, EvaluatorId(kind), EvaluatorVersion("v1"))


def _expected_bytes(kind: str, expected: object) -> bytes:
    if kind in {"exact_text", "normalized_text", "required_substring", "tool_name"}:
        if type(expected) is not str or len(expected) > 8192:
            raise EvaluationContractError("invalid_expectation")
        if kind in {"required_substring", "tool_name"} and not expected:
            raise EvaluationContractError("invalid_expectation")
    elif kind == "json_shape":
        if type(expected) is not dict or set(expected) != {"required_keys", "field_types"}:
            raise EvaluationContractError("invalid_expectation")
        required, field_types = expected["required_keys"], expected["field_types"]
        if (
            type(required) is not list
            or type(field_types) is not dict
            or len(required) > 64
            or len(field_types) > 64
        ):
            raise EvaluationContractError("invalid_expectation")
        if any(type(key) is not str or not key or len(key) > 128 for key in required):
            raise EvaluationContractError("invalid_expectation")
        if len(set(required)) != len(required) or not set(required).issubset(field_types):
            raise EvaluationContractError("invalid_expectation")
        if any(
            type(key) is not str
            or not key
            or len(key) > 128
            or type(value) is not str
            or value not in _JSON_TYPES
            for key, value in field_types.items()
        ):
            raise EvaluationContractError("invalid_expectation")
    elif kind == "tool_arguments":
        if type(expected) is not dict or set(expected) != {"tool_name", "arguments"}:
            raise EvaluationContractError("invalid_expectation")
        name, arguments = expected["tool_name"], expected["arguments"]
        if type(name) is not str or not name or len(name) > 128 or type(arguments) is not dict:
            raise EvaluationContractError("invalid_expectation")
    else:
        raise EvaluationContractError("invalid_evaluator")
    return bounded_json_bytes(expected, maximum=MAX_CASE_BYTES, reason="invalid_expectation")


@dataclass(frozen=True, slots=True, init=False, repr=False)
class EvaluationCase:
    case_id: CaseId
    evaluator: EvaluatorSpec
    tags: tuple[str, ...]
    _request_bytes: bytes = field(repr=False)
    _expected_bytes: bytes = field(repr=False)
    _canonical_bytes: bytes = field(repr=False)

    def __init__(
        self,
        case_id: CaseId,
        request: ChatCompletionRequest | dict[str, object],
        evaluator: EvaluatorSpec,
        expected: object,
        tags: tuple[str, ...] | list[str] = (),
    ) -> None:
        if type(case_id) is not CaseId or type(evaluator) is not EvaluatorSpec:
            raise EvaluationContractError("invalid_case")
        case_id.__post_init__()
        evaluator.__post_init__()
        if type(tags) not in (tuple, list) or len(tags) > 16:
            raise EvaluationContractError("invalid_case")
        frozen_tags = tuple(tags)
        if any(type(tag) is not str or not tag or len(tag) > 64 for tag in frozen_tags):
            raise EvaluationContractError("invalid_case")
        if len(set(frozen_tags)) != len(frozen_tags):
            raise EvaluationContractError("invalid_case")
        try:
            document = (
                request.model_dump(mode="python", by_alias=True, exclude_unset=True)
                if type(request) is ChatCompletionRequest
                else request
            )
            if type(document) is not dict:
                raise EvaluationContractError("invalid_case")
            request_bytes = bounded_json_bytes(
                document, maximum=MAX_CASE_BYTES, reason="invalid_case"
            )
            validated = ChatCompletionRequest.model_validate(json.loads(request_bytes))
            if validated.stream:
                raise EvaluationContractError("invalid_case")
            expected_bytes = _expected_bytes(evaluator.kind, expected)
            canonical = bounded_json_bytes(
                {
                    "case_id": case_id.value,
                    "request": json.loads(request_bytes),
                    "evaluator": {"kind": evaluator.kind, "version": evaluator.version.value},
                    "expected": json.loads(expected_bytes),
                    "tags": list(frozen_tags),
                },
                maximum=MAX_CASE_BYTES,
                reason="invalid_case",
            )
        except EvaluationContractError:
            raise
        except (ValidationError, TypeError, ValueError, UnicodeError, RecursionError):
            raise EvaluationContractError("invalid_case") from None
        object.__setattr__(self, "case_id", case_id)
        object.__setattr__(self, "evaluator", evaluator)
        object.__setattr__(self, "tags", frozen_tags)
        object.__setattr__(self, "_request_bytes", request_bytes)
        object.__setattr__(self, "_expected_bytes", expected_bytes)
        object.__setattr__(self, "_canonical_bytes", canonical)

    def request_copy(self) -> ChatCompletionRequest:
        return ChatCompletionRequest.model_validate(json.loads(self._request_bytes))

    def expected_copy(self) -> object:
        return json.loads(self._expected_bytes)

    def canonical_bytes(self) -> bytes:
        return self._canonical_bytes


@dataclass(frozen=True, slots=True, init=False, repr=False)
class EvaluationDataset:
    dataset_id: DatasetId
    version: DatasetVersion
    schema_version: int
    cases: tuple[EvaluationCase, ...]
    digest: RevisionDigest
    _canonical_bytes: bytes = field(repr=False)

    def __init__(
        self,
        dataset_id: DatasetId,
        version: DatasetVersion,
        cases: tuple[EvaluationCase, ...] | list[EvaluationCase],
        *,
        schema_version: int = DATASET_SCHEMA_VERSION,
        digest: RevisionDigest | None = None,
    ) -> None:
        if type(dataset_id) is not DatasetId or type(version) is not DatasetVersion:
            raise EvaluationContractError("invalid_dataset")
        dataset_id.__post_init__()
        version.__post_init__()
        if type(schema_version) is not int or schema_version != DATASET_SCHEMA_VERSION:
            raise EvaluationContractError("invalid_dataset")
        if type(cases) not in (tuple, list) or not 1 <= len(cases) <= MAX_CASES:
            raise EvaluationContractError("invalid_dataset")
        validated_cases: list[EvaluationCase] = []
        for case in cases:
            if type(case) is not EvaluationCase:
                raise EvaluationContractError("invalid_dataset")
            try:
                if any(
                    type(value) is not bytes or len(value) > MAX_CASE_BYTES
                    for value in (case._request_bytes, case._expected_bytes, case._canonical_bytes)
                ):
                    raise EvaluationContractError("invalid_dataset")
                copied = EvaluationCase(
                    case.case_id,
                    json.loads(case._request_bytes),
                    case.evaluator,
                    json.loads(case._expected_bytes),
                    case.tags,
                )
                if copied.canonical_bytes() != case._canonical_bytes:
                    raise EvaluationContractError("invalid_dataset")
            except (AttributeError, TypeError, ValueError, UnicodeError, RecursionError):
                raise EvaluationContractError("invalid_dataset") from None
            validated_cases.append(copied)
        frozen_cases = tuple(validated_cases)
        if len({case.case_id for case in frozen_cases}) != len(frozen_cases):
            raise EvaluationContractError("invalid_dataset")
        canonical = bounded_json_bytes(
            {
                "schema_version": schema_version,
                "dataset_id": dataset_id.value,
                "dataset_version": version.value,
                "cases": [json.loads(case.canonical_bytes()) for case in frozen_cases],
            },
            maximum=MAX_DATASET_BYTES,
            reason="invalid_dataset",
        )
        computed = RevisionDigest.from_canonical_bytes(canonical, domain=DATASET_DIGEST_DOMAIN)
        if digest is not None:
            if type(digest) is not RevisionDigest:
                raise EvaluationContractError("invalid_digest")
            try:
                digest.__post_init__()
            except ControlPlaneError:
                raise EvaluationContractError("invalid_digest") from None
            if digest != computed:
                raise EvaluationContractError("invalid_digest")
        object.__setattr__(self, "dataset_id", dataset_id)
        object.__setattr__(self, "version", version)
        object.__setattr__(self, "schema_version", schema_version)
        object.__setattr__(self, "cases", frozen_cases)
        object.__setattr__(self, "digest", computed)
        object.__setattr__(self, "_canonical_bytes", canonical)

    def canonical_bytes(self) -> bytes:
        return self._canonical_bytes


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationRunConfig:
    run_id: RunId
    team: AuthenticatedTeam = field(repr=False)
    dataset_id: DatasetId
    dataset_version: DatasetVersion
    dataset_digest: RevisionDigest
    requested_target: ResolvedTarget | None = None
    requested_prompt: PromptIdentity | None = None
    concurrency: int = 1
    case_deadline_seconds: int = 60
    run_deadline_seconds: int = 1800
    cache_mode: Literal["unknown", "normal", "evaluation_bypass"] = "unknown"
    runner_retries: int = 0

    def __post_init__(self) -> None:
        if (
            type(self.run_id) is not RunId
            or type(self.team) is not AuthenticatedTeam
            or type(self.dataset_id) is not DatasetId
            or type(self.dataset_version) is not DatasetVersion
            or type(self.dataset_digest) is not RevisionDigest
        ):
            raise EvaluationContractError("invalid_run")
        try:
            self.run_id.__post_init__()
            self.team.__post_init__()
            self.dataset_id.__post_init__()
            self.dataset_version.__post_init__()
            self.dataset_digest.__post_init__()
            if self.requested_target is not None:
                require_target(self.requested_target, reason="invalid_run")
            if self.requested_prompt is not None:
                if type(self.requested_prompt) is not PromptIdentity:
                    raise EvaluationContractError("invalid_run")
                self.requested_prompt.__post_init__()
        except (ControlPlaneError, ValueError, TypeError):
            raise EvaluationContractError("invalid_run") from None
        require_strict_int(self.concurrency, minimum=1, maximum=2, reason="invalid_run")
        require_strict_int(self.case_deadline_seconds, minimum=1, maximum=300, reason="invalid_run")
        require_strict_int(self.run_deadline_seconds, minimum=1, maximum=3600, reason="invalid_run")
        if self.run_deadline_seconds < self.case_deadline_seconds:
            raise EvaluationContractError("invalid_run")
        if type(self.cache_mode) is not str or self.cache_mode not in {
            "unknown",
            "normal",
            "evaluation_bypass",
        }:
            raise EvaluationContractError("invalid_run")
        require_strict_int(self.runner_retries, minimum=0, maximum=0, reason="invalid_run")


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationExecutionEvidence:
    requested_target: ResolvedTarget | None = None
    actual_successful_target: ResolvedTarget | None = None
    attempts: tuple[ActualAttemptEvidence, ...] | None = None
    captured_revision: str | None = None
    captured_digest: RevisionDigest | None = None
    resolved_prompt: PromptIdentity | None = None
    request_id: RequestId | None = None
    trace_id: TraceId | None = None
    cache_outcome: Literal["hit", "miss", "bypass", "unavailable", "unsafe"] | None = None

    def __post_init__(self) -> None:
        try:
            if self.requested_target is not None:
                require_target(self.requested_target, reason="invalid_evidence")
            if self.actual_successful_target is not None:
                require_target(self.actual_successful_target, reason="invalid_evidence")
            if self.resolved_prompt is not None:
                if type(self.resolved_prompt) is not PromptIdentity:
                    raise EvaluationContractError("invalid_evidence")
                self.resolved_prompt.__post_init__()
            if (self.captured_revision is None) != (self.captured_digest is None):
                raise EvaluationContractError("invalid_evidence")
            if self.captured_revision is not None:
                require_version(self.captured_revision, reason="invalid_evidence")
                if type(self.captured_digest) is not RevisionDigest:
                    raise EvaluationContractError("invalid_evidence")
                self.captured_digest.__post_init__()
            if (self.request_id is None) != (self.trace_id is None):
                raise EvaluationContractError("invalid_evidence")
            if self.request_id is not None:
                if type(self.request_id) is not RequestId or type(self.trace_id) is not TraceId:
                    raise EvaluationContractError("invalid_evidence")
                self.request_id.__post_init__()
                self.trace_id.__post_init__()
        except (ControlPlaneError, ValueError, TypeError):
            raise EvaluationContractError("invalid_evidence") from None
        if self.attempts is not None:
            if type(self.attempts) not in (tuple, list) or len(self.attempts) > 32:
                raise EvaluationContractError("invalid_evidence")
            copied = tuple(self.attempts)
            if any(type(item) is not ActualAttemptEvidence for item in copied):
                raise EvaluationContractError("invalid_evidence")
            try:
                for item in copied:
                    item.__post_init__()
                    item.attempt_id.__post_init__()
                    require_target(item.target, reason="invalid_evidence")
                    if item.request_id is not None:
                        item.request_id.__post_init__()
                        item.trace_id.__post_init__()
            except (ControlPlaneError, ValueError, TypeError):
                raise EvaluationContractError("invalid_evidence") from None
            if len({item.attempt_id for item in copied}) != len(copied):
                raise EvaluationContractError("invalid_evidence")
            if tuple(item.sequence for item in copied) != tuple(range(1, len(copied) + 1)):
                raise EvaluationContractError("invalid_evidence")
            if self.actual_successful_target is not None and self.actual_successful_target not in {
                item.target for item in copied
            }:
                raise EvaluationContractError("invalid_evidence")
            if self.request_id is not None and any(
                item.request_id != self.request_id or item.trace_id != self.trace_id
                for item in copied
            ):
                raise EvaluationContractError("invalid_evidence")
            object.__setattr__(self, "attempts", copied)
        if self.cache_outcome is not None and (
            type(self.cache_outcome) is not str
            or self.cache_outcome not in {"hit", "miss", "bypass", "unavailable", "unsafe"}
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.cache_outcome == "hit" and (
            self.actual_successful_target is not None or self.attempts not in (None, ())
        ):
            raise EvaluationContractError("invalid_evidence")


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationMetrics:
    request_duration_ms: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    actual_attempt_count: int | None = None
    retry_count: int | None = None
    fallback_count: int | None = None
    settled_expenditure_units: int | None = None
    pending_liability_units: int | None = None
    usage_provenance: Literal["provider_response", "cache_response", "unknown"] | None = None

    def __post_init__(self) -> None:
        for value, maximum in (
            (self.request_duration_ms, MAX_REQUEST_DURATION_MS),
            (self.input_tokens, MAX_ACTUAL_TOKENS_PER_FIELD),
            (self.output_tokens, MAX_ACTUAL_TOKENS_PER_FIELD),
            (self.total_tokens, MAX_ACTUAL_TOTAL_TOKENS),
            (self.actual_attempt_count, 32),
            (self.retry_count, 32),
            (self.fallback_count, 32),
            (self.settled_expenditure_units, MAX_CASE_MONETARY_UNITS),
            (self.pending_liability_units, MAX_CASE_MONETARY_UNITS),
        ):
            if value is not None:
                require_strict_int(value, minimum=0, maximum=maximum, reason="invalid_metrics")
        if (
            self.input_tokens is not None
            and self.output_tokens is not None
            and self.total_tokens is not None
            and self.total_tokens != self.input_tokens + self.output_tokens
        ):
            raise EvaluationContractError("invalid_metrics")
        if self.usage_provenance is not None and (
            type(self.usage_provenance) is not str
            or self.usage_provenance
            not in {
                "provider_response",
                "cache_response",
                "unknown",
            }
        ):
            raise EvaluationContractError("invalid_metrics")
        if self.actual_attempt_count is not None and any(
            value is not None and value > self.actual_attempt_count
            for value in (self.retry_count, self.fallback_count)
        ):
            raise EvaluationContractError("invalid_metrics")


class EvaluationOutcome(StrEnum):
    PASSED = "passed"
    FAILED = "failed"
    INFRASTRUCTURE_ERROR = "infrastructure_error"
    EVALUATION_ERROR = "evaluation_error"
    CANCELLED = "cancelled"
    NOT_EXECUTED = "not_executed"


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationCaseResult:
    run_id: RunId
    case_id: CaseId
    evaluator_id: EvaluatorId
    evaluator_version: EvaluatorVersion
    outcome: EvaluationOutcome
    score_basis_points: int | None = None
    evidence: EvaluationExecutionEvidence | None = None
    metrics: EvaluationMetrics | None = None
    failure_category: str | None = None

    def __post_init__(self) -> None:
        if (
            type(self.run_id) is not RunId
            or type(self.case_id) is not CaseId
            or type(self.evaluator_id) is not EvaluatorId
            or type(self.evaluator_version) is not EvaluatorVersion
            or type(self.outcome) is not EvaluationOutcome
            or (
                self.evidence is not None and type(self.evidence) is not EvaluationExecutionEvidence
            )
            or (self.metrics is not None and type(self.metrics) is not EvaluationMetrics)
        ):
            raise EvaluationContractError("invalid_result")
        for item in (self.run_id, self.case_id, self.evaluator_id, self.evaluator_version):
            item.__post_init__()
        if self.evidence is not None:
            self.evidence.__post_init__()
        if self.metrics is not None:
            self.metrics.__post_init__()
        if (
            self.evidence is not None
            and self.evidence.attempts is not None
            and self.metrics is not None
        ):
            for count, actual in (
                (self.metrics.actual_attempt_count, len(self.evidence.attempts)),
                (self.metrics.retry_count, sum(item.retry for item in self.evidence.attempts)),
                (
                    self.metrics.fallback_count,
                    sum(item.fallback for item in self.evidence.attempts),
                ),
            ):
                if count is not None and count != actual:
                    raise EvaluationContractError("invalid_result")
        expected_score = {
            EvaluationOutcome.PASSED: 10_000,
            EvaluationOutcome.FAILED: 0,
        }.get(self.outcome)
        if expected_score is None:
            if self.score_basis_points is not None:
                raise EvaluationContractError("invalid_result")
        elif type(self.score_basis_points) is not int or self.score_basis_points != expected_score:
            raise EvaluationContractError("invalid_result")
        if self.failure_category is not None and (
            type(self.failure_category) is not str
            or self.failure_category not in _FAILURE_CATEGORIES
        ):
            raise EvaluationContractError("invalid_result")
        category_allowed = {
            EvaluationOutcome.PASSED: {None},
            EvaluationOutcome.FAILED: {None},
            EvaluationOutcome.INFRASTRUCTURE_ERROR: {
                "transport",
                "timeout",
                "provider",
                "policy",
                "accounting",
            },
            EvaluationOutcome.EVALUATION_ERROR: {"scorer"},
            EvaluationOutcome.CANCELLED: {"cancelled"},
            EvaluationOutcome.NOT_EXECUTED: {"not_executed"},
        }
        if self.failure_category not in category_allowed[self.outcome]:
            raise EvaluationContractError("invalid_result")
        if self.outcome is EvaluationOutcome.NOT_EXECUTED and (
            self.evidence is not None or self.metrics is not None
        ):
            raise EvaluationContractError("invalid_result")
