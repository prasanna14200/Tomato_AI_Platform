"""Bounded, request-bound execution receipts for trusted evaluation runs."""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from fastapi import Request
from fastapi.responses import Response

from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS
from services.gateway.api.schemas import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    ErrorDetail,
    ErrorResponse,
)
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.attempts import (
    ActualAttemptEvidence,
    ActualAttemptId,
)
from services.gateway.observability.correlation import RequestId, TraceId

from .contracts import (
    MAX_CASE_MONETARY_UNITS,
    EvaluationExecutionEvidence,
    EvaluationMetrics,
    RunId,
)
from .errors import EvaluationContractError
from .validation import MAX_JSON_DEPTH, MAX_JSON_NODES, require_identity, require_strict_int

if TYPE_CHECKING:
    from services.control_plane.contracts import RevisionDigest
    from services.gateway.guardrails.cache_identity import PromptIdentity


def _control_plane_dependencies():
    from services.control_plane.contracts import RevisionDigest
    from services.control_plane.validation import canonical_json_bytes, require_target

    return RevisionDigest, canonical_json_bytes, require_target


def _revision_digest_type():
    return _control_plane_dependencies()[0]


def _prompt_identity_type():
    from services.gateway.guardrails.cache_identity import PromptIdentity

    return PromptIdentity


EVALUATION_MEDIA_TYPE = "application/vnd.tomato.evaluation+json;version=1"
EVALUATION_SCHEMA_VERSION = 1
MAX_RECEIPT_BYTES = 16_384
MAX_EVALUATION_RESPONSE_BYTES = 1_048_576
MAX_EVALUATION_METADATA_BYTES = 2_048
MAX_SCORING_INPUT_BYTES = MAX_EVALUATION_RESPONSE_BYTES
MAX_RUN_TRANSIENT_OUTPUT_BYTES = 8 * 1024 * 1024
MAX_TOOL_CALLS = 128
MAX_FINANCIAL_OBSERVATIONS = 64
EVALUATION_REQUEST_DIGEST_DOMAIN = b"tomato:evaluation-request:v1\x00"

_ENVELOPE_FIELDS = frozenset({"schema_version", "completion", "error", "execution_receipt"})
_RECEIPT_FIELDS = frozenset(
    {
        "schema_version",
        "run_id",
        "case_id",
        "team_id",
        "submitted_request_digest",
        "requested_target",
        "requested_prompt",
        "cache_mode",
        "evidence",
        "successful_attempt_id",
        "metrics",
        "financial",
        "usage_provenance",
        "cache_population_outcome",
    }
)
_EVIDENCE_FIELDS = frozenset(
    {
        "requested_target",
        "actual_successful_target",
        "attempts",
        "captured_revision",
        "captured_digest",
        "resolved_prompt",
        "request_id",
        "trace_id",
        "cache_outcome",
    }
)
_ACTUAL_ATTEMPT_FIELDS = frozenset(
    {
        "attempt_id",
        "target",
        "sequence",
        "retry",
        "fallback",
        "request_id",
        "trace_id",
        "team_id",
    }
)
_METRIC_FIELDS = frozenset(
    {
        "request_duration_ms",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "actual_attempt_count",
        "retry_count",
        "fallback_count",
        "settled_expenditure_units",
        "pending_liability_units",
    }
)
_FINANCIAL_FIELDS = frozenset(
    {
        "status",
        "settled_expenditure_units",
        "pending_liability_units",
        "attempts",
    }
)
_FINANCIAL_ATTEMPT_FIELDS = frozenset(
    {
        "attempt_id",
        "attempt_sequence",
        "target",
        "ledger_generation",
        "reservation_id",
        "status",
        "settled_units",
        "pending_units",
    }
)
_TARGET_FIELDS = frozenset({"provider", "model"})
_PROMPT_FIELDS = frozenset({"prompt_id", "version"})
_REQUEST_METADATA_FIELDS = frozenset(
    {
        "schema_version",
        "run_id",
        "case_id",
        "cache_mode",
        "requested_target",
        "requested_prompt",
    }
)
_CACHE_LOOKUP = frozenset(
    {"hit", "miss", "bypass", "unavailable", "unsafe", "not_attempted", "unknown"}
)
_CACHE_POPULATION = frozenset(
    {"stored", "not_stored", "uncertain", "bypass", "not_attempted", "unknown"}
)
_FINANCIAL_STATUSES = frozenset({"settled", "pending", "denied", "unknown"})
_ACCOUNTING_DECISION_STATUSES = frozenset(
    {"AUTHORIZED", "DENIED", "INSUFFICIENT", "AMBIGUOUS", "UNAVAILABLE"}
)
_RECONCILIATION_STATUSES = frozenset(
    {
        "SETTLED",
        "UNCERTAIN",
        "EXISTING",
        "CONFLICT",
        "MISSING",
        "CORRUPTED",
        "CONTENTION",
        "VERSION_EXHAUSTED",
        "BOUNDS",
        "UNAVAILABLE",
        "AMBIGUOUS",
    }
)


class EvaluationReceiptError(ValueError):
    """Sanitized failure to build, encode, or validate an evaluation receipt."""

    def __init__(self, reason: str = "invalid_receipt") -> None:
        if reason not in {
            "invalid_receipt",
            "invalid_metadata",
            "receipt_too_large",
            "response_too_large",
            "invalid_response",
            "duplicate_field",
        }:
            reason = "invalid_receipt"
        self.reason = reason
        super().__init__("Evaluation response validation failed.")


class EvaluationAuthorizationError(PermissionError):
    def __init__(self) -> None:
        super().__init__("Evaluation request is not authorized.")


def _require_exact_fields(value: object, fields: frozenset[str]) -> dict[str, object]:
    if type(value) is not dict or set(value) != fields:
        raise EvaluationReceiptError
    return value


def _require_optional_exact_fields(
    value: object, fields: frozenset[str]
) -> dict[str, object] | None:
    if value is None:
        return None
    return _require_exact_fields(value, fields)


def _require_text(value: object, *, maximum: int) -> str:
    if type(value) is not str or not value or len(value) > maximum:
        raise EvaluationReceiptError
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeError:
        raise EvaluationReceiptError from None
    return value


def _strict_json_tree(value: object) -> None:
    stack: list[tuple[object, int]] = [(value, 1)]
    nodes = 0
    while stack:
        item, depth = stack.pop()
        nodes += 1
        if nodes > MAX_JSON_NODES or depth > MAX_JSON_DEPTH:
            raise EvaluationReceiptError
        if type(item) is dict:
            for key, nested in item.items():
                if type(key) is not str:
                    raise EvaluationReceiptError
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeError:
                    raise EvaluationReceiptError from None
                stack.append((nested, depth + 1))
        elif type(item) is list:
            stack.extend((nested, depth + 1) for nested in item)
        elif type(item) is str:
            try:
                item.encode("utf-8", errors="strict")
            except UnicodeError:
                raise EvaluationReceiptError from None
        elif type(item) is float:
            if not math.isfinite(item):
                raise EvaluationReceiptError
        elif type(item) is int:
            if item.bit_length() > 256:
                raise EvaluationReceiptError
        elif type(item) not in (bool, type(None)):
            raise EvaluationReceiptError


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise EvaluationReceiptError("duplicate_field")
        result[key] = value
    return result


def _parse_int(token: str) -> int:
    if len(token) > 79:
        raise EvaluationReceiptError
    value = int(token)
    if value.bit_length() > 256:
        raise EvaluationReceiptError
    return value


def _parse_float(token: str) -> float:
    if len(token) > 128:
        raise EvaluationReceiptError
    value = float(token)
    if not math.isfinite(value):
        raise EvaluationReceiptError
    return value


def _reject_constant(_token: str) -> None:
    raise EvaluationReceiptError


def strict_json_loads(raw: bytes, *, maximum: int) -> object:
    if type(raw) is not bytes or not raw or len(raw) > maximum:
        raise EvaluationReceiptError(
            "response_too_large" if type(raw) is bytes else "invalid_response"
        )
    try:
        decoded = raw.decode("utf-8", errors="strict")
        value = json.loads(
            decoded,
            object_pairs_hook=_no_duplicate_keys,
            parse_int=_parse_int,
            parse_float=_parse_float,
            parse_constant=_reject_constant,
        )
        _strict_json_tree(value)
        return value
    except EvaluationReceiptError:
        raise
    except (UnicodeError, ValueError, RecursionError, OverflowError):
        raise EvaluationReceiptError("invalid_response") from None


def _bounded_encode(value: object, *, maximum: int, reason: str) -> bytes:
    _strict_json_tree(value)
    encoder = json.JSONEncoder(
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    output = bytearray()
    try:
        for part in encoder.iterencode(value):
            if type(part) is str and len(part) > maximum:
                raise EvaluationReceiptError(reason)
            encoded = part.encode("utf-8", errors="strict")
            if len(output) + len(encoded) > maximum:
                raise EvaluationReceiptError(reason)
            output.extend(encoded)
    except EvaluationReceiptError:
        raise
    except (TypeError, ValueError, UnicodeError, RecursionError):
        raise EvaluationReceiptError("invalid_response") from None
    return bytes(output)


def _target_payload(target: ResolvedTarget | None) -> dict[str, str] | None:
    return None if target is None else {"provider": target.provider, "model": target.model}


def _prompt_payload(prompt: PromptIdentity | None) -> dict[str, str] | None:
    return None if prompt is None else {"prompt_id": prompt.prompt_id, "version": prompt.version}


def _parse_target(value: object) -> ResolvedTarget | None:
    raw = _require_optional_exact_fields(value, _TARGET_FIELDS)
    if raw is None:
        return None
    try:
        target = ResolvedTarget(raw["provider"], raw["model"])
        _, _, require_target = _control_plane_dependencies()
        require_target(target, reason="invalid_receipt")
        return target
    except (TypeError, ValueError):
        raise EvaluationReceiptError from None


def _parse_prompt(value: object) -> PromptIdentity | None:
    raw = _require_optional_exact_fields(value, _PROMPT_FIELDS)
    if raw is None:
        return None
    try:
        PromptIdentity = _prompt_identity_type()
        prompt = PromptIdentity(raw["prompt_id"], raw["version"])
        prompt.__post_init__()
        return prompt
    except (AttributeError, TypeError, ValueError):
        raise EvaluationReceiptError from None


def canonical_request_digest(request: ChatCompletionRequest) -> RevisionDigest:
    if type(request) is not ChatCompletionRequest:
        raise EvaluationReceiptError("invalid_metadata")
    try:
        RevisionDigest, canonical_json_bytes, _ = _control_plane_dependencies()
        payload = request.model_dump(mode="json", by_alias=True, exclude_unset=True)
        encoded = canonical_json_bytes(payload)
        if len(encoded) > 65_536:
            raise EvaluationReceiptError("invalid_metadata")
        return RevisionDigest.from_canonical_bytes(
            encoded,
            domain=EVALUATION_REQUEST_DIGEST_DOMAIN,
        )
    except EvaluationReceiptError:
        raise
    except (AttributeError, RecursionError, TypeError, ValueError):
        raise EvaluationReceiptError("invalid_metadata") from None


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationRequestMetadata:
    run_id: RunId
    case_id: str
    cache_mode: Literal["normal", "evaluation_bypass", "unknown"]
    requested_target: ResolvedTarget | None = None
    requested_prompt: PromptIdentity | None = None

    def __post_init__(self) -> None:
        if type(self.run_id) is not RunId:
            raise EvaluationReceiptError("invalid_metadata")
        try:
            self.run_id.__post_init__()
            require_identity(self.case_id)
            if self.cache_mode not in {"normal", "evaluation_bypass", "unknown"}:
                raise EvaluationReceiptError("invalid_metadata")
            if self.requested_target is not None:
                _, _, require_target = _control_plane_dependencies()
                require_target(self.requested_target, reason="invalid_metadata")
            if self.requested_prompt is not None:
                if type(self.requested_prompt) is not _prompt_identity_type():
                    raise EvaluationReceiptError("invalid_metadata")
                self.requested_prompt.__post_init__()
        except (EvaluationContractError, AttributeError, TypeError, ValueError):
            raise EvaluationReceiptError("invalid_metadata") from None

    def to_payload(self) -> dict[str, object]:
        return {
            "schema_version": EVALUATION_SCHEMA_VERSION,
            "run_id": self.run_id.value,
            "case_id": self.case_id,
            "cache_mode": self.cache_mode,
            "requested_target": _target_payload(self.requested_target),
            "requested_prompt": _prompt_payload(self.requested_prompt),
        }


def encode_request_metadata(metadata: EvaluationRequestMetadata) -> bytes:
    if type(metadata) is not EvaluationRequestMetadata:
        raise EvaluationReceiptError("invalid_metadata")
    metadata.__post_init__()
    return _bounded_encode(
        metadata.to_payload(),
        maximum=MAX_EVALUATION_METADATA_BYTES,
        reason="invalid_metadata",
    )


def decode_request_metadata(raw: bytes) -> EvaluationRequestMetadata:
    value = strict_json_loads(raw, maximum=MAX_EVALUATION_METADATA_BYTES)
    document = _require_exact_fields(value, _REQUEST_METADATA_FIELDS)
    if (
        type(document["schema_version"]) is not int
        or document["schema_version"] != EVALUATION_SCHEMA_VERSION
        or type(document["run_id"]) is not str
        or type(document["case_id"]) is not str
        or type(document["cache_mode"]) is not str
    ):
        raise EvaluationReceiptError("invalid_metadata")
    try:
        metadata = EvaluationRequestMetadata(
            RunId(document["run_id"]),
            document["case_id"],
            document["cache_mode"],
            _parse_target(document["requested_target"]),
            _parse_prompt(document["requested_prompt"]),
        )
        metadata.__post_init__()
        return metadata
    except EvaluationReceiptError:
        raise
    except (EvaluationContractError, TypeError, ValueError):
        raise EvaluationReceiptError("invalid_metadata") from None


_AUTHORIZATION_SENTINEL = object()


@dataclass(frozen=True, slots=True, init=False, repr=False)
class AuthorizedEvaluationRequest:
    metadata: EvaluationRequestMetadata
    team_id: str
    request_digest: RevisionDigest
    _seal: object = field(repr=False, compare=False)

    def __init__(self) -> None:
        raise TypeError("AuthorizedEvaluationRequest is gateway-issued.")

    @classmethod
    def _issue(
        cls,
        metadata: EvaluationRequestMetadata,
        team: AuthenticatedTeam,
        request_digest: RevisionDigest,
        *,
        issuer: object,
    ) -> AuthorizedEvaluationRequest:
        if (
            issuer is not _AUTHORIZATION_SENTINEL
            or type(metadata) is not EvaluationRequestMetadata
            or type(team) is not AuthenticatedTeam
            or type(request_digest) is not _revision_digest_type()
        ):
            raise EvaluationReceiptError("invalid_metadata")
        team.__post_init__()
        metadata.__post_init__()
        request_digest.__post_init__()
        instance = object.__new__(cls)
        object.__setattr__(instance, "metadata", metadata)
        object.__setattr__(instance, "team_id", team.team_id)
        object.__setattr__(instance, "request_digest", request_digest)
        object.__setattr__(instance, "_seal", _AUTHORIZATION_SENTINEL)
        return instance

    def is_valid_for(self, team: AuthenticatedTeam) -> bool:
        if (
            self._seal is not _AUTHORIZATION_SENTINEL
            or type(team) is not AuthenticatedTeam
            or self.team_id != team.team_id
        ):
            return False
        try:
            self.metadata.__post_init__()
            self.request_digest.__post_init__()
            team.__post_init__()
        except (AttributeError, TypeError, ValueError):
            return False
        return True

    def __repr__(self) -> str:
        return "AuthorizedEvaluationRequest(authorized=True)"


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationToolCallInput:
    name: str
    arguments_json: str

    def __post_init__(self) -> None:
        if (
            type(self.name) is not str
            or not self.name
            or len(self.name) > 128
            or type(self.arguments_json) is not str
        ):
            raise EvaluationContractError("invalid_result")
        try:
            self.name.encode("utf-8", errors="strict")
            self.arguments_json.encode("utf-8", errors="strict")
        except UnicodeError:
            raise EvaluationContractError("invalid_result") from None

    def __repr__(self) -> str:
        return "EvaluationToolCallInput(name_redacted=True, arguments_redacted=True)"


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationScoringInput:
    """Bounded in-memory output retained only for the caller's current scoring phase."""

    assistant_text: str | None
    tool_calls: tuple[EvaluationToolCallInput, ...] | None

    def __post_init__(self) -> None:
        if (self.assistant_text is not None and type(self.assistant_text) is not str) or (
            self.tool_calls is not None and type(self.tool_calls) not in (tuple, list)
        ):
            raise EvaluationContractError("invalid_result")
        if self.assistant_text is None and not self.tool_calls:
            raise EvaluationContractError("invalid_result")
        if self.tool_calls is not None:
            if len(self.tool_calls) > MAX_TOOL_CALLS or any(
                type(item) is not EvaluationToolCallInput for item in self.tool_calls
            ):
                raise EvaluationContractError("invalid_result")
            for item in self.tool_calls:
                item.__post_init__()
            object.__setattr__(self, "tool_calls", tuple(self.tool_calls))
        payload = self.to_payload()
        _bounded_encode(
            payload,
            maximum=MAX_SCORING_INPUT_BYTES,
            reason="response_too_large",
        )

    def to_payload(self) -> dict[str, object]:
        return {
            "assistant_text": self.assistant_text,
            "tool_calls": (
                None
                if self.tool_calls is None
                else [
                    {"name": item.name, "arguments_json": item.arguments_json}
                    for item in self.tool_calls
                ]
            ),
        }

    def transient_size(self) -> int:
        return len(
            _bounded_encode(
                self.to_payload(),
                maximum=MAX_SCORING_INPUT_BYTES,
                reason="response_too_large",
            )
        )

    def __repr__(self) -> str:
        text_bytes = len(self.assistant_text.encode("utf-8")) if self.assistant_text else 0
        return (
            "EvaluationScoringInput("
            f"assistant_text_bytes={text_bytes}, "
            f"tool_call_count={len(self.tool_calls or ())}, content_redacted=True)"
        )


@dataclass(frozen=True, slots=True, repr=False)
class AttemptFinancialEvidence:
    attempt_id: ActualAttemptId | None
    attempt_sequence: int
    target: ResolvedTarget = field(repr=False)
    ledger_generation: str | None = field(default=None, repr=False)
    reservation_id: str | None = field(default=None, repr=False)
    status: Literal["settled", "pending", "denied", "unknown"] = "unknown"
    settled_units: int | None = None
    pending_units: int | None = None

    def __post_init__(self) -> None:
        if (
            (self.attempt_id is not None and type(self.attempt_id) is not ActualAttemptId)
            or type(self.attempt_sequence) is not int
            or not 1 <= self.attempt_sequence <= 32
            or type(self.target) is not ResolvedTarget
            or type(self.status) is not str
            or self.status not in _FINANCIAL_STATUSES
        ):
            raise EvaluationContractError("invalid_evidence")
        try:
            if self.attempt_id is not None:
                self.attempt_id.__post_init__()
            _, _, require_target = _control_plane_dependencies()
            require_target(self.target, reason="invalid_evidence")
        except (AttributeError, TypeError, ValueError):
            raise EvaluationContractError("invalid_evidence") from None
        if self.ledger_generation is not None and (
            type(self.ledger_generation) is not str
            or len(self.ledger_generation) != 32
            or any(character not in "0123456789abcdef" for character in self.ledger_generation)
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.reservation_id is not None and (
            type(self.reservation_id) is not str
            or len(self.reservation_id) != 32
            or any(character not in "0123456789abcdef" for character in self.reservation_id)
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.status in {"settled", "pending"} and (
            self.reservation_id is None or self.ledger_generation is None
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.status == "settled":
            if (
                self.attempt_id is None
                or self.settled_units is None
                or self.pending_units is not None
            ):
                raise EvaluationContractError("invalid_evidence")
        elif self.status == "pending":
            if self.pending_units is None or self.settled_units is not None:
                raise EvaluationContractError("invalid_evidence")
        elif self.settled_units is not None or self.pending_units is not None:
            raise EvaluationContractError("invalid_evidence")
        for value in (self.settled_units, self.pending_units):
            if value is not None:
                require_strict_int(
                    value,
                    minimum=0,
                    maximum=MAX_ATTEMPT_COST_UNITS,
                    reason="invalid_evidence",
                )


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationFinancialEvidence:
    status: Literal["not_required", "complete", "incomplete"]
    settled_expenditure_units: int | None
    pending_liability_units: int | None
    attempts: tuple[AttemptFinancialEvidence, ...] | None

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {
            "not_required",
            "complete",
            "incomplete",
        }:
            raise EvaluationContractError("invalid_evidence")
        if self.attempts is not None:
            if type(self.attempts) not in (tuple, list) or len(self.attempts) > 64:
                raise EvaluationContractError("invalid_evidence")
            copied = tuple(self.attempts)
            if any(type(item) is not AttemptFinancialEvidence for item in copied):
                raise EvaluationContractError("invalid_evidence")
            for item in copied:
                item.__post_init__()
            identities = [
                (item.reservation_id, item.ledger_generation)
                if item.reservation_id is not None
                else (item.attempt_id, item.attempt_sequence, item.target)
                for item in copied
            ]
            if len(identities) != len(set(identities)):
                raise EvaluationContractError("invalid_evidence")
            object.__setattr__(self, "attempts", copied)
        values = (self.settled_expenditure_units, self.pending_liability_units)
        if self.status == "not_required":
            if values != (None, None) or self.attempts is not None:
                raise EvaluationContractError("invalid_evidence")
            return
        if self.status == "incomplete":
            if values != (None, None):
                raise EvaluationContractError("invalid_evidence")
            return
        if (
            any(value is None for value in values)
            or self.attempts is None
            or any(item.status == "unknown" for item in self.attempts)
        ):
            raise EvaluationContractError("invalid_evidence")
        settled = sum(item.settled_units or 0 for item in self.attempts)
        pending = sum(item.pending_units or 0 for item in self.attempts)
        if (
            self.settled_expenditure_units != settled
            or self.pending_liability_units != pending
            or settled > MAX_CASE_MONETARY_UNITS
            or pending > MAX_CASE_MONETARY_UNITS
        ):
            raise EvaluationContractError("invalid_evidence")


@dataclass(frozen=True, slots=True, repr=False)
class AccountingObservation:
    """Synchronous, request-local projection of an accepted accounting decision."""

    phase: Literal["authorization", "reconciliation", "unknown"]
    status: str
    sequence: int
    target: ResolvedTarget = field(repr=False)
    actual_attempt: ActualAttemptEvidence | None = field(default=None, repr=False)
    reservation_id: str | None = field(default=None, repr=False)
    ledger_generation: str | None = field(default=None, repr=False)
    reserved_units: int | None = None
    reservation_status: str | None = None
    settled_units: int | None = None

    def __post_init__(self) -> None:
        if (
            self.phase not in {"authorization", "reconciliation", "unknown"}
            or type(self.status) is not str
            or self.status not in _ACCOUNTING_DECISION_STATUSES | _RECONCILIATION_STATUSES
            or type(self.sequence) is not int
            or not 1 <= self.sequence <= 32
            or type(self.target) is not ResolvedTarget
            or (
                self.actual_attempt is not None
                and type(self.actual_attempt) is not ActualAttemptEvidence
            )
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.actual_attempt is not None and (
            self.actual_attempt.sequence != self.sequence
            or self.actual_attempt.target != self.target
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.reservation_id is not None and (
            type(self.reservation_id) is not str
            or len(self.reservation_id) != 32
            or any(character not in "0123456789abcdef" for character in self.reservation_id)
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.ledger_generation is not None and (
            type(self.ledger_generation) is not str
            or len(self.ledger_generation) != 32
            or any(character not in "0123456789abcdef" for character in self.ledger_generation)
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.reservation_status is not None and self.reservation_status not in {
            "IN_FLIGHT",
            "SETTLED",
            "UNCERTAIN",
            "RELEASED",
        }:
            raise EvaluationContractError("invalid_evidence")
        for value in (self.reserved_units, self.settled_units):
            if value is not None:
                require_strict_int(
                    value,
                    minimum=0,
                    maximum=MAX_ATTEMPT_COST_UNITS,
                    reason="invalid_evidence",
                )

    @classmethod
    def from_authorization(
        cls, sequence: int, target: ResolvedTarget, decision: object
    ) -> AccountingObservation:
        from services.gateway.accounting.budget import (
            AttemptAccountingAuthorization,
            AttemptAccountingDecision,
        )

        if type(decision) is not AttemptAccountingDecision:
            raise EvaluationContractError("invalid_evidence")
        authorization = decision.authorization
        if authorization is None:
            return cls("authorization", decision.status, sequence, target)
        if type(authorization) is not AttemptAccountingAuthorization:
            raise EvaluationContractError("invalid_evidence")
        record = authorization.record
        return cls(
            "authorization",
            decision.status,
            sequence,
            target,
            reservation_id=record.request.attempt_id.value,
            ledger_generation=record.generation,
            reserved_units=record.request.amount.units,
            reservation_status=record.status,
        )

    @classmethod
    def from_reconciliation(
        cls,
        sequence: int,
        target: ResolvedTarget,
        actual_attempt: ActualAttemptEvidence | None,
        decision: object,
    ) -> AccountingObservation:
        from services.gateway.accounting.budget import (
            ReservationRecord,
            SettlementDecision,
            UncertainDecision,
        )

        if type(decision) not in (SettlementDecision, UncertainDecision):
            raise EvaluationContractError("invalid_evidence")
        record = decision.record
        if record is None:
            return cls(
                "reconciliation",
                decision.status,
                sequence,
                target,
                actual_attempt,
            )
        if (
            type(record) is not ReservationRecord
            or record.request.pricing.target != target
            or (actual_attempt is not None and record.request.team_id != actual_attempt.team_id)
        ):
            raise EvaluationContractError("invalid_evidence")
        return cls(
            "reconciliation",
            decision.status,
            sequence,
            target,
            actual_attempt,
            record.request.attempt_id.value,
            record.generation,
            record.request.amount.units,
            record.status,
            record.actual_cost_units,
        )

    @classmethod
    def from_unknown(
        cls,
        sequence: int,
        target: ResolvedTarget,
        actual_attempt: ActualAttemptEvidence | None,
        authorization: object | None,
    ) -> AccountingObservation:
        from services.gateway.accounting.budget import AttemptAccountingAuthorization

        if authorization is None:
            return cls("unknown", "UNAVAILABLE", sequence, target, actual_attempt)
        if type(authorization) is not AttemptAccountingAuthorization:
            raise EvaluationContractError("invalid_evidence")
        record = authorization.record
        return cls(
            "unknown",
            "UNAVAILABLE",
            sequence,
            target,
            actual_attempt,
            record.request.attempt_id.value,
            record.generation,
            record.request.amount.units,
            record.status,
        )


def financial_evidence_from_observations(
    observations: tuple[AccountingObservation, ...],
    actual_attempts: tuple[ActualAttemptEvidence, ...] | None,
    *,
    accounting_enabled: bool,
) -> EvaluationFinancialEvidence:
    if not accounting_enabled:
        return EvaluationFinancialEvidence("not_required", None, None, None)
    if (
        type(observations) is not tuple
        or len(observations) > MAX_FINANCIAL_OBSERVATIONS
        or any(type(item) is not AccountingObservation for item in observations)
    ):
        return EvaluationFinancialEvidence("incomplete", None, None, None)
    if actual_attempts is not None and type(actual_attempts) is not tuple:
        return EvaluationFinancialEvidence("incomplete", None, None, None)

    grouped: dict[tuple[object, ...], list[AccountingObservation]] = {}
    for observation in observations:
        key: tuple[object, ...] = ("sequence", observation.sequence, observation.target)
        grouped.setdefault(key, []).append(observation)

    evidence: list[AttemptFinancialEvidence] = []
    complete = actual_attempts is not None
    actual_by_sequence = (
        {item.sequence: item for item in actual_attempts} if actual_attempts is not None else {}
    )

    for group in grouped.values():
        first = group[0]
        if any(item.target != first.target or item.sequence != first.sequence for item in group):
            complete = False
            continue
        reconciled = [item for item in group if item.phase == "reconciliation"]
        final = reconciled or [item for item in group if item.phase == "unknown"]
        auth = [item for item in group if item.phase == "authorization"]
        if first.status == "INSUFFICIENT" and len(group) == 1:
            evidence.append(
                AttemptFinancialEvidence(None, first.sequence, first.target, status="denied")
            )
            continue
        if not final:
            complete = False
            evidence.append(
                AttemptFinancialEvidence(
                    actual_by_sequence.get(first.sequence).attempt_id
                    if first.sequence in actual_by_sequence
                    else None,
                    first.sequence,
                    first.target,
                    first.ledger_generation,
                    first.reservation_id,
                    "unknown",
                )
            )
            continue
        identities = {
            (
                item.reservation_status,
                item.reserved_units,
                item.settled_units,
                item.reservation_id,
                item.ledger_generation,
                item.actual_attempt.attempt_id if item.actual_attempt is not None else None,
            )
            for item in final
        }
        if len(identities) != 1:
            complete = False
            chosen = final[-1]
            evidence.append(
                AttemptFinancialEvidence(
                    chosen.actual_attempt.attempt_id if chosen.actual_attempt is not None else None,
                    chosen.sequence,
                    chosen.target,
                    chosen.ledger_generation,
                    chosen.reservation_id,
                    "unknown",
                )
            )
            continue
        disposition = final[-1]
        if auth and any(
            item.reservation_id != disposition.reservation_id
            or item.ledger_generation != disposition.ledger_generation
            or item.reserved_units != disposition.reserved_units
            for item in auth
        ):
            complete = False
        actual = disposition.actual_attempt
        if actual is not None:
            actual_for_sequence = actual_by_sequence.get(disposition.sequence)
            if (
                actual_for_sequence is None
                or actual_for_sequence.attempt_id != actual.attempt_id
                or actual.team_id is None
            ):
                complete = False
        status = "unknown"
        settled = pending = None
        if disposition.reservation_status == "SETTLED" and disposition.settled_units is not None:
            status, settled = "settled", disposition.settled_units
        elif (
            disposition.reservation_status == "UNCERTAIN" and disposition.reserved_units is not None
        ):
            status, pending = "pending", disposition.reserved_units
        else:
            complete = False
        evidence.append(
            AttemptFinancialEvidence(
                actual.attempt_id if actual is not None else None,
                disposition.sequence,
                disposition.target,
                disposition.ledger_generation,
                disposition.reservation_id,
                status,
                settled,
                pending,
            )
        )

    observed_attempt_ids = {item.attempt_id for item in evidence if item.attempt_id is not None}
    if actual_attempts is not None and any(
        item.attempt_id not in observed_attempt_ids for item in actual_attempts
    ):
        complete = False
        for actual in actual_attempts:
            if actual.attempt_id not in observed_attempt_ids:
                evidence.append(
                    AttemptFinancialEvidence(
                        actual.attempt_id,
                        actual.sequence,
                        actual.target,
                        status="unknown",
                    )
                )

    if any(item.status == "unknown" for item in evidence):
        complete = False
    if not complete:
        return EvaluationFinancialEvidence(
            "incomplete",
            None,
            None,
            tuple(evidence) if len(evidence) <= 64 else None,
        )
    settled_total = sum(item.settled_units or 0 for item in evidence)
    pending_total = sum(item.pending_units or 0 for item in evidence)
    return EvaluationFinancialEvidence(
        "complete",
        settled_total,
        pending_total,
        tuple(evidence),
    )


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationExecutionReceipt:
    schema_version: Literal[1]
    run_id: RunId
    case_id: str
    team_id: str
    submitted_request_digest: RevisionDigest
    requested_target: ResolvedTarget | None
    requested_prompt: PromptIdentity | None
    cache_mode: Literal["normal", "evaluation_bypass", "unknown"]
    evidence: EvaluationExecutionEvidence
    successful_attempt_id: ActualAttemptId | None
    metrics: EvaluationMetrics
    financial: EvaluationFinancialEvidence
    usage_provenance: Literal["provider_response", "cache_response", "unknown"]
    cache_population_outcome: Literal[
        "stored", "not_stored", "uncertain", "bypass", "not_attempted", "unknown"
    ]

    def __post_init__(self) -> None:
        if (
            type(self.schema_version) is not int
            or self.schema_version != EVALUATION_SCHEMA_VERSION
            or type(self.run_id) is not RunId
            or type(self.team_id) is not str
            or type(self.submitted_request_digest) is not _revision_digest_type()
            or type(self.evidence) is not EvaluationExecutionEvidence
            or type(self.metrics) is not EvaluationMetrics
            or type(self.financial) is not EvaluationFinancialEvidence
            or (
                self.successful_attempt_id is not None
                and type(self.successful_attempt_id) is not ActualAttemptId
            )
            or type(self.usage_provenance) is not str
            or self.usage_provenance not in {"provider_response", "cache_response", "unknown"}
            or type(self.cache_population_outcome) is not str
            or self.cache_population_outcome not in _CACHE_POPULATION
            or type(self.cache_mode) is not str
            or self.cache_mode not in {"normal", "evaluation_bypass", "unknown"}
        ):
            raise EvaluationContractError("invalid_evidence")
        try:
            self.run_id.__post_init__()
            require_identity(self.case_id)
            validate_identifier(self.team_id)
            self.submitted_request_digest.__post_init__()
            if self.requested_target is not None:
                _, _, require_target = _control_plane_dependencies()
                require_target(self.requested_target, reason="invalid_evidence")
            if self.requested_prompt is not None:
                if type(self.requested_prompt) is not _prompt_identity_type():
                    raise EvaluationContractError("invalid_evidence")
                self.requested_prompt.__post_init__()
            self.evidence.__post_init__()
            self.metrics.__post_init__()
            self.financial.__post_init__()
            if self.successful_attempt_id is not None:
                self.successful_attempt_id.__post_init__()
        except (EvaluationContractError, TypeError, ValueError):
            raise EvaluationContractError("invalid_evidence") from None
        if self.evidence.request_id is None or self.evidence.trace_id is None:
            raise EvaluationContractError("invalid_evidence")
        if self.evidence.requested_target != self.requested_target:
            raise EvaluationContractError("invalid_evidence")
        attempts = self.evidence.attempts
        if attempts is not None:
            if any(
                item.team_id != self.team_id
                or item.request_id != self.evidence.request_id
                or item.trace_id != self.evidence.trace_id
                or item.request_id is None
                for item in attempts
            ):
                raise EvaluationContractError("invalid_evidence")
            if self.metrics.actual_attempt_count != len(attempts):
                raise EvaluationContractError("invalid_evidence")
            if self.metrics.actual_attempt_count is not None and (
                self.metrics.actual_attempt_count != len(attempts)
                or self.metrics.retry_count != sum(item.retry for item in attempts)
                or self.metrics.fallback_count != sum(item.fallback for item in attempts)
            ):
                raise EvaluationContractError("invalid_evidence")
        elif self.metrics.actual_attempt_count is not None:
            raise EvaluationContractError("invalid_evidence")
        if self.financial.status == "complete":
            if attempts is None:
                raise EvaluationContractError("invalid_evidence")
            actual_by_id = {item.attempt_id: item for item in attempts}
            financial_attempt_ids: set[ActualAttemptId] = set()
            financial_sequences: set[int] = set()
            actual_sequences = {item.sequence for item in attempts}
            for item in self.financial.attempts or ():
                if item.attempt_sequence in financial_sequences:
                    raise EvaluationContractError("invalid_evidence")
                financial_sequences.add(item.attempt_sequence)
                if item.attempt_id is None:
                    if item.attempt_sequence in actual_sequences:
                        raise EvaluationContractError("invalid_evidence")
                    continue
                actual = actual_by_id.get(item.attempt_id)
                if (
                    actual is None
                    or actual.sequence != item.attempt_sequence
                    or actual.target != item.target
                    or item.attempt_id in financial_attempt_ids
                ):
                    raise EvaluationContractError("invalid_evidence")
                financial_attempt_ids.add(item.attempt_id)
            if financial_attempt_ids != set(actual_by_id):
                raise EvaluationContractError("invalid_evidence")
        if self.successful_attempt_id is None:
            if self.evidence.actual_successful_target is not None:
                raise EvaluationContractError("invalid_evidence")
        elif (
            attempts is None
            or not any(item.attempt_id == self.successful_attempt_id for item in attempts)
            or self.evidence.actual_successful_target is None
            or not any(
                item.attempt_id == self.successful_attempt_id
                and item.target == self.evidence.actual_successful_target
                for item in attempts
            )
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.usage_provenance == "provider_response" and self.successful_attempt_id is None:
            raise EvaluationContractError("invalid_evidence")
        if self.usage_provenance == "cache_response" and (
            self.evidence.cache_outcome != "hit"
            or attempts != ()
            or self.successful_attempt_id is not None
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.evidence.cache_outcome == "hit" and (
            self.cache_population_outcome != "not_attempted" or attempts != ()
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.cache_mode == "evaluation_bypass" and (
            self.evidence.cache_outcome != "bypass" or self.cache_population_outcome != "bypass"
        ):
            raise EvaluationContractError("invalid_evidence")
        if self.financial.status == "complete":
            if (
                self.metrics.settled_expenditure_units != self.financial.settled_expenditure_units
                or self.metrics.pending_liability_units != self.financial.pending_liability_units
            ):
                raise EvaluationContractError("invalid_evidence")
        elif (
            self.metrics.settled_expenditure_units is not None
            or self.metrics.pending_liability_units is not None
        ):
            raise EvaluationContractError("invalid_evidence")

    def to_payload(self) -> dict[str, object]:
        attempts = self.evidence.attempts
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id.value,
            "case_id": self.case_id,
            "team_id": self.team_id,
            "submitted_request_digest": self.submitted_request_digest.value,
            "requested_target": _target_payload(self.requested_target),
            "requested_prompt": _prompt_payload(self.requested_prompt),
            "cache_mode": self.cache_mode,
            "evidence": {
                "requested_target": _target_payload(self.evidence.requested_target),
                "actual_successful_target": _target_payload(self.evidence.actual_successful_target),
                "attempts": (
                    None
                    if attempts is None
                    else [
                        {
                            "attempt_id": item.attempt_id.value,
                            "target": _target_payload(item.target),
                            "sequence": item.sequence,
                            "retry": item.retry,
                            "fallback": item.fallback,
                            "request_id": item.request_id.value
                            if item.request_id is not None
                            else None,
                            "trace_id": item.trace_id.value if item.trace_id is not None else None,
                            "team_id": item.team_id,
                        }
                        for item in attempts
                    ]
                ),
                "captured_revision": self.evidence.captured_revision,
                "captured_digest": (
                    self.evidence.captured_digest.value
                    if self.evidence.captured_digest is not None
                    else None
                ),
                "resolved_prompt": _prompt_payload(self.evidence.resolved_prompt),
                "request_id": self.evidence.request_id.value
                if self.evidence.request_id is not None
                else None,
                "trace_id": self.evidence.trace_id.value
                if self.evidence.trace_id is not None
                else None,
                "cache_outcome": self.evidence.cache_outcome,
            },
            "successful_attempt_id": (
                self.successful_attempt_id.value if self.successful_attempt_id else None
            ),
            "metrics": {name: getattr(self.metrics, name) for name in _METRIC_FIELDS},
            "financial": {
                "status": self.financial.status,
                "settled_expenditure_units": self.financial.settled_expenditure_units,
                "pending_liability_units": self.financial.pending_liability_units,
                "attempts": (
                    None
                    if self.financial.attempts is None
                    else [
                        {
                            "attempt_id": item.attempt_id.value
                            if item.attempt_id is not None
                            else None,
                            "attempt_sequence": item.attempt_sequence,
                            "target": _target_payload(item.target),
                            "ledger_generation": item.ledger_generation,
                            "reservation_id": item.reservation_id,
                            "status": item.status,
                            "settled_units": item.settled_units,
                            "pending_units": item.pending_units,
                        }
                        for item in self.financial.attempts
                    ]
                ),
            },
            "usage_provenance": self.usage_provenance,
            "cache_population_outcome": self.cache_population_outcome,
        }


def encode_receipt(receipt: EvaluationExecutionReceipt) -> bytes:
    if type(receipt) is not EvaluationExecutionReceipt:
        raise EvaluationReceiptError
    receipt.__post_init__()
    return _bounded_encode(
        receipt.to_payload(),
        maximum=MAX_RECEIPT_BYTES,
        reason="receipt_too_large",
    )


def _parse_attempt(value: object) -> ActualAttemptEvidence:
    raw = _require_exact_fields(value, _ACTUAL_ATTEMPT_FIELDS)
    if (
        type(raw["sequence"]) is not int
        or type(raw["retry"]) is not bool
        or type(raw["fallback"]) is not bool
        or type(raw["attempt_id"]) is not str
        or type(raw["team_id"]) is not str
        or type(raw["request_id"]) is not str
        or type(raw["trace_id"]) is not str
    ):
        raise EvaluationReceiptError
    target = _parse_target(raw["target"])
    if target is None:
        raise EvaluationReceiptError
    try:
        result = ActualAttemptEvidence(
            ActualAttemptId(raw["attempt_id"]),
            target,
            raw["sequence"],
            raw["retry"],
            raw["fallback"],
            RequestId(raw["request_id"]),
            TraceId(raw["trace_id"]),
            raw["team_id"],
        )
        result.__post_init__()
        return result
    except (AttributeError, TypeError, ValueError):
        raise EvaluationReceiptError from None


def _parse_financial(value: object) -> EvaluationFinancialEvidence:
    raw = _require_exact_fields(value, _FINANCIAL_FIELDS)
    if type(raw["status"]) is not str:
        raise EvaluationReceiptError
    attempts_raw = raw["attempts"]
    attempts: tuple[AttemptFinancialEvidence, ...] | None
    if attempts_raw is None:
        attempts = None
    else:
        if type(attempts_raw) is not list or len(attempts_raw) > 64:
            raise EvaluationReceiptError
        parsed: list[AttemptFinancialEvidence] = []
        for item in attempts_raw:
            record = _require_exact_fields(item, _FINANCIAL_ATTEMPT_FIELDS)
            if (
                type(record["attempt_sequence"]) is not int
                or type(record["status"]) is not str
                or (record["attempt_id"] is not None and type(record["attempt_id"]) is not str)
                or (
                    record["ledger_generation"] is not None
                    and type(record["ledger_generation"]) is not str
                )
                or (
                    record["reservation_id"] is not None
                    and type(record["reservation_id"]) is not str
                )
            ):
                raise EvaluationReceiptError
            target = _parse_target(record["target"])
            if target is None:
                raise EvaluationReceiptError
            try:
                parsed.append(
                    AttemptFinancialEvidence(
                        ActualAttemptId(record["attempt_id"])
                        if record["attempt_id"] is not None
                        else None,
                        record["attempt_sequence"],
                        target,
                        record["ledger_generation"],
                        record["reservation_id"],
                        record["status"],
                        record["settled_units"],
                        record["pending_units"],
                    )
                )
            except (EvaluationContractError, TypeError, ValueError):
                raise EvaluationReceiptError from None
        attempts = tuple(parsed)
    try:
        return EvaluationFinancialEvidence(
            raw["status"],
            raw["settled_expenditure_units"],
            raw["pending_liability_units"],
            attempts,
        )
    except (EvaluationContractError, TypeError, ValueError):
        raise EvaluationReceiptError from None


def decode_receipt(raw: bytes) -> EvaluationExecutionReceipt:
    document = _require_exact_fields(
        strict_json_loads(raw, maximum=MAX_RECEIPT_BYTES),
        _RECEIPT_FIELDS,
    )
    if (
        type(document["schema_version"]) is not int
        or document["schema_version"] != EVALUATION_SCHEMA_VERSION
        or type(document["run_id"]) is not str
        or type(document["case_id"]) is not str
        or type(document["team_id"]) is not str
        or type(document["submitted_request_digest"]) is not str
        or type(document["cache_mode"]) is not str
        or type(document["usage_provenance"]) is not str
        or type(document["cache_population_outcome"]) is not str
    ):
        raise EvaluationReceiptError
    raw_evidence = _require_exact_fields(document["evidence"], _EVIDENCE_FIELDS)
    raw_attempts = raw_evidence["attempts"]
    if raw_attempts is None:
        attempts = None
    else:
        if type(raw_attempts) is not list or len(raw_attempts) > 32:
            raise EvaluationReceiptError
        attempts = tuple(_parse_attempt(item) for item in raw_attempts)
    if (
        raw_evidence["captured_revision"] is not None
        and type(raw_evidence["captured_revision"]) is not str
    ):
        raise EvaluationReceiptError
    if (
        raw_evidence["captured_digest"] is not None
        and type(raw_evidence["captured_digest"]) is not str
    ):
        raise EvaluationReceiptError
    if raw_evidence["cache_outcome"] is not None and type(raw_evidence["cache_outcome"]) is not str:
        raise EvaluationReceiptError
    if (raw_evidence["request_id"] is not None and type(raw_evidence["request_id"]) is not str) or (
        raw_evidence["trace_id"] is not None and type(raw_evidence["trace_id"]) is not str
    ):
        raise EvaluationReceiptError
    metrics_raw = _require_exact_fields(document["metrics"], _METRIC_FIELDS)
    try:
        RevisionDigest, _, _ = _control_plane_dependencies()
        evidence = EvaluationExecutionEvidence(
            _parse_target(raw_evidence["requested_target"]),
            _parse_target(raw_evidence["actual_successful_target"]),
            attempts,
            raw_evidence["captured_revision"],
            RevisionDigest(raw_evidence["captured_digest"])
            if raw_evidence["captured_digest"] is not None
            else None,
            _parse_prompt(raw_evidence["resolved_prompt"]),
            RequestId(raw_evidence["request_id"])
            if raw_evidence["request_id"] is not None
            else None,
            TraceId(raw_evidence["trace_id"]) if raw_evidence["trace_id"] is not None else None,
            raw_evidence["cache_outcome"],
        )
        metrics = EvaluationMetrics(**metrics_raw)
        receipt = EvaluationExecutionReceipt(
            EVALUATION_SCHEMA_VERSION,
            RunId(document["run_id"]),
            document["case_id"],
            document["team_id"],
            RevisionDigest(document["submitted_request_digest"]),
            _parse_target(document["requested_target"]),
            _parse_prompt(document["requested_prompt"]),
            document["cache_mode"],
            evidence,
            ActualAttemptId(document["successful_attempt_id"])
            if document["successful_attempt_id"] is not None
            else None,
            metrics,
            _parse_financial(document["financial"]),
            document["usage_provenance"],
            document["cache_population_outcome"],
        )
        receipt.__post_init__()
        return receipt
    except EvaluationReceiptError:
        raise
    except (EvaluationContractError, TypeError, ValueError):
        raise EvaluationReceiptError from None


def encode_evaluation_envelope(
    *,
    completion: ChatCompletionResponse | None,
    error: dict[str, object] | None,
    receipt: EvaluationExecutionReceipt,
) -> bytes:
    if (completion is None) == (error is None):
        raise EvaluationReceiptError
    encode_receipt(receipt)
    if completion is not None:
        if type(completion) is not ChatCompletionResponse:
            raise EvaluationReceiptError
        completion_payload: object = completion.model_dump(
            mode="json",
            by_alias=True,
            exclude_unset=True,
        )
    else:
        completion_payload = None
    if error is not None and type(error) is not dict:
        raise EvaluationReceiptError
    envelope = {
        "schema_version": EVALUATION_SCHEMA_VERSION,
        "completion": completion_payload,
        "error": error,
        "execution_receipt": receipt.to_payload(),
    }
    return _bounded_encode(
        envelope,
        maximum=MAX_EVALUATION_RESPONSE_BYTES,
        reason="response_too_large",
    )


def decode_evaluation_envelope(
    raw: bytes,
) -> tuple[ChatCompletionResponse | None, dict[str, object] | None, EvaluationExecutionReceipt]:
    document = _require_exact_fields(
        strict_json_loads(raw, maximum=MAX_EVALUATION_RESPONSE_BYTES),
        _ENVELOPE_FIELDS,
    )
    if (
        type(document["schema_version"]) is not int
        or document["schema_version"] != EVALUATION_SCHEMA_VERSION
        or (document["completion"] is None) == (document["error"] is None)
    ):
        raise EvaluationReceiptError("invalid_response")
    try:
        completion = (
            ChatCompletionResponse.model_validate(document["completion"])
            if document["completion"] is not None
            else None
        )
        error = (
            ErrorResponse.model_validate(document["error"]).model_dump(
                mode="json",
                by_alias=True,
            )
            if document["error"] is not None
            else None
        )
        receipt_bytes = _bounded_encode(
            document["execution_receipt"],
            maximum=MAX_RECEIPT_BYTES,
            reason="receipt_too_large",
        )
        receipt = decode_receipt(receipt_bytes)
        return completion, error, receipt
    except EvaluationReceiptError:
        raise
    except (TypeError, ValueError):
        raise EvaluationReceiptError("invalid_response") from None


@dataclass(slots=True, repr=False)
class EvaluationExecutionCollector:
    authorized_request: AuthorizedEvaluationRequest
    team_id: str
    accounting_enabled: bool
    started_ns: int = field(default_factory=time.monotonic_ns, repr=False)
    captured_revision: str | None = None
    captured_digest: RevisionDigest | None = field(default=None, repr=False)
    resolved_prompt: PromptIdentity | None = field(default=None, repr=False)
    request_id: RequestId | None = None
    trace_id: TraceId | None = None
    attempts: list[ActualAttemptEvidence] = field(default_factory=list, repr=False)
    financial_observations: list[AccountingObservation] = field(default_factory=list, repr=False)
    cache_lookup: str = "unknown"
    cache_population: str = "unknown"
    successful_attempt_id: ActualAttemptId | None = None
    attempts_complete: bool = True
    cache_observation_complete: bool = True
    accounting_observation_complete: bool = True

    def __post_init__(self) -> None:
        if (
            type(self.authorized_request) is not AuthorizedEvaluationRequest
            or type(self.team_id) is not str
            or self.team_id != self.authorized_request.team_id
            or type(self.accounting_enabled) is not bool
        ):
            raise EvaluationContractError("invalid_evidence")
        try:
            validate_identifier(self.team_id)
        except ValueError:
            raise EvaluationContractError("invalid_evidence") from None

    def capture_context(self, context: object | None) -> None:
        if context is None:
            return
        try:
            self.captured_revision = context.snapshot_version
            self.captured_digest = context.snapshot_digest
            self.resolved_prompt = context.prompt_identity
        except (AttributeError, TypeError, ValueError):
            self.captured_revision = None
            self.captured_digest = None
            self.resolved_prompt = None

    def record_attempt(self, attempt: ActualAttemptEvidence) -> None:
        try:
            if (
                type(attempt) is not ActualAttemptEvidence
                or attempt.team_id != self.team_id
                or attempt.request_id != self.request_id
                or attempt.trace_id != self.trace_id
                or attempt.sequence != len(self.attempts) + 1
            ):
                self.attempts_complete = False
                return
            attempt.__post_init__()
            self.attempts.append(attempt)
        except (AttributeError, TypeError, ValueError):
            self.attempts_complete = False

    def record_attempt_result(self, record: object) -> None:
        try:
            attempt = record.actual_attempt
            if (
                type(attempt) is not ActualAttemptEvidence
                or record.sequence != attempt.sequence
                or record.provider != attempt.target.provider
                or record.model != attempt.target.model
            ):
                self.attempts_complete = False
                return
            if record.outcome == "success":
                if self.successful_attempt_id is not None:
                    self.attempts_complete = False
                self.successful_attempt_id = attempt.attempt_id
        except (AttributeError, TypeError, ValueError):
            self.attempts_complete = False

    def record_execution(self, records: object) -> None:
        try:
            actual = tuple(record.actual_attempt for record in records)
            if actual != tuple(self.attempts):
                self.attempts_complete = False
        except (AttributeError, TypeError, ValueError):
            self.attempts_complete = False

    def record_cache(self, operation: str, outcome: str) -> None:
        if operation == "lookup" and outcome in _CACHE_LOOKUP:
            self.cache_lookup = outcome
        elif operation == "population" and outcome in _CACHE_POPULATION:
            self.cache_population = outcome
        else:
            self.cache_observation_complete = False

    def record_accounting(self, observation: AccountingObservation) -> None:
        if (
            type(observation) is not AccountingObservation
            or len(self.financial_observations) >= MAX_FINANCIAL_OBSERVATIONS
        ):
            self.accounting_observation_complete = False
            return
        try:
            observation.__post_init__()
            if observation.actual_attempt is not None and (
                observation.actual_attempt.team_id != self.team_id
                or observation.actual_attempt.request_id != self.request_id
                or observation.actual_attempt.trace_id != self.trace_id
            ):
                self.accounting_observation_complete = False
                return
            self.financial_observations.append(observation)
        except (AttributeError, TypeError, ValueError):
            self.accounting_observation_complete = False

    def _attempt_tuple(self) -> tuple[ActualAttemptEvidence, ...] | None:
        if not self.attempts_complete:
            return None
        return tuple(self.attempts)

    def build_receipt(
        self,
        *,
        response: ChatCompletionResponse | None = None,
    ) -> EvaluationExecutionReceipt:
        attempts = self._attempt_tuple()
        metadata = self.authorized_request.metadata
        financial = financial_evidence_from_observations(
            tuple(self.financial_observations),
            attempts,
            accounting_enabled=self.accounting_enabled,
        )
        if (
            self.accounting_enabled
            and not self.accounting_observation_complete
            and financial.status != "incomplete"
        ):
            financial = EvaluationFinancialEvidence("incomplete", None, None, financial.attempts)
        cache_lookup = self.cache_lookup
        cache_population = self.cache_population
        if not self.cache_observation_complete:
            cache_lookup = "unknown"
            cache_population = "unknown"
        if cache_lookup not in {"hit", "miss", "bypass", "unavailable", "unsafe"}:
            observed_cache = None
        else:
            observed_cache = cache_lookup
        actual_target = None
        if self.successful_attempt_id is not None and attempts is not None:
            successful = next(
                (item for item in attempts if item.attempt_id == self.successful_attempt_id),
                None,
            )
            if successful is not None:
                actual_target = successful.target

        usage_provenance = "unknown"
        input_tokens = output_tokens = total_tokens = None
        if response is not None and response.usage is not None:
            input_tokens = response.usage.prompt_tokens
            output_tokens = response.usage.completion_tokens
            total_tokens = response.usage.total_tokens
            if observed_cache == "hit":
                usage_provenance = "cache_response"
            elif self.successful_attempt_id is not None:
                usage_provenance = "provider_response"

        elapsed_ms = max(0, (time.monotonic_ns() - self.started_ns) // 1_000_000)
        duration = min(elapsed_ms, 3_600_000)
        metrics = EvaluationMetrics(
            request_duration_ms=duration,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            actual_attempt_count=len(attempts) if attempts is not None else None,
            retry_count=sum(item.retry for item in attempts) if attempts is not None else None,
            fallback_count=sum(item.fallback for item in attempts)
            if attempts is not None
            else None,
            settled_expenditure_units=financial.settled_expenditure_units
            if financial.status == "complete"
            else None,
            pending_liability_units=financial.pending_liability_units
            if financial.status == "complete"
            else None,
        )
        evidence = EvaluationExecutionEvidence(
            requested_target=metadata.requested_target,
            actual_successful_target=actual_target,
            attempts=attempts,
            captured_revision=self.captured_revision,
            captured_digest=self.captured_digest,
            resolved_prompt=self.resolved_prompt,
            request_id=self.request_id,
            trace_id=self.trace_id,
            cache_outcome=observed_cache,
        )
        return EvaluationExecutionReceipt(
            EVALUATION_SCHEMA_VERSION,
            metadata.run_id,
            metadata.case_id,
            self.team_id,
            self.authorized_request.request_digest,
            metadata.requested_target,
            metadata.requested_prompt,
            metadata.cache_mode,
            evidence,
            self.successful_attempt_id if actual_target is not None else None,
            metrics,
            financial,
            usage_provenance,
            cache_population,
        )

    def __repr__(self) -> str:
        return (
            "EvaluationExecutionCollector("
            f"attempt_count={len(self.attempts)}, "
            f"evidence_complete={self.attempts_complete and self.accounting_observation_complete})"
        )


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationExecutionRecord:
    run_id: RunId
    case_id: str
    outcome: Literal["executed", "infrastructure_error", "cancelled", "not_executed"]
    receipt: EvaluationExecutionReceipt | None = None
    failure_category: (
        Literal[
            "transport",
            "timeout",
            "provider",
            "policy",
            "accounting",
            "cancelled",
            "not_executed",
        ]
        | None
    ) = None

    def __post_init__(self) -> None:
        if (
            type(self.run_id) is not RunId
            or type(self.case_id) is not str
            or type(self.outcome) is not str
            or self.outcome not in {"executed", "infrastructure_error", "cancelled", "not_executed"}
            or (self.receipt is not None and type(self.receipt) is not EvaluationExecutionReceipt)
            or (
                self.failure_category is not None
                and (
                    type(self.failure_category) is not str
                    or self.failure_category
                    not in {
                        "transport",
                        "timeout",
                        "provider",
                        "policy",
                        "accounting",
                        "cancelled",
                        "not_executed",
                    }
                )
            )
        ):
            raise EvaluationContractError("invalid_result")
        self.run_id.__post_init__()
        require_identity(self.case_id)
        if self.receipt is not None:
            self.receipt.__post_init__()
            if self.receipt.run_id != self.run_id or self.receipt.case_id != self.case_id:
                raise EvaluationContractError("invalid_result")
        if (self.outcome == "executed" and self.receipt is None) or (
            self.outcome in {"cancelled", "not_executed"} and self.receipt is not None
        ):
            raise EvaluationContractError("invalid_result")
        if self.outcome in {"cancelled", "not_executed"} and self.failure_category != self.outcome:
            raise EvaluationContractError("invalid_result")
        if self.outcome == "executed" and self.failure_category is not None:
            raise EvaluationContractError("invalid_result")
        if self.outcome == "infrastructure_error" and self.failure_category not in {
            "transport",
            "timeout",
            "provider",
            "policy",
            "accounting",
        }:
            raise EvaluationContractError("invalid_result")


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationCaseExecution:
    record: EvaluationExecutionRecord
    scoring_input: EvaluationScoringInput | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if type(self.record) is not EvaluationExecutionRecord or (
            self.scoring_input is not None
            and type(self.scoring_input) is not EvaluationScoringInput
        ):
            raise EvaluationContractError("invalid_result")
        self.record.__post_init__()
        if self.scoring_input is not None:
            self.scoring_input.__post_init__()
        if (self.record.outcome == "executed") != (self.scoring_input is not None):
            raise EvaluationContractError("invalid_result")


@dataclass(frozen=True, slots=True, repr=False)
class EvaluationRunResult:
    run_id: RunId
    dataset_id: str
    dataset_version: str
    dataset_digest: RevisionDigest
    status: Literal["completed", "partial", "cancelled"]
    cases: tuple[EvaluationCaseExecution, ...]
    transient_output_bytes: int

    def __post_init__(self) -> None:
        if (
            type(self.run_id) is not RunId
            or type(self.dataset_id) is not str
            or type(self.dataset_version) is not str
            or type(self.dataset_digest) is not _revision_digest_type()
            or type(self.status) is not str
            or self.status not in {"completed", "partial", "cancelled"}
            or type(self.cases) not in (tuple, list)
            or not 1 <= len(self.cases) <= 100
        ):
            raise EvaluationContractError("invalid_result")
        self.run_id.__post_init__()
        require_identity(self.dataset_id)
        require_identity(self.dataset_version, version=True)
        self.dataset_digest.__post_init__()
        copied = tuple(self.cases)
        if any(type(item) is not EvaluationCaseExecution for item in copied):
            raise EvaluationContractError("invalid_result")
        for item in copied:
            item.__post_init__()
        output_size = sum(
            item.scoring_input.transient_size() for item in copied if item.scoring_input is not None
        )
        if (
            type(self.transient_output_bytes) is not int
            or self.transient_output_bytes != output_size
            or output_size > MAX_RUN_TRANSIENT_OUTPUT_BYTES
        ):
            raise EvaluationContractError("invalid_result")
        object.__setattr__(self, "cases", copied)

    def __repr__(self) -> str:
        return (
            f"EvaluationRunResult(status={self.status!r}, "
            f"case_count={len(self.cases)}, "
            f"transient_output_bytes={self.transient_output_bytes})"
        )


def request_digest_hex(request: ChatCompletionRequest) -> str:
    return canonical_request_digest(request).value


def evaluation_error_response(
    request: Request,
    *,
    status_code: int,
    message: str,
    type_: str,
    code: str,
) -> Response | None:
    state = request.scope.get("state")
    collector = state.get("_tomato_evaluation_collector") if type(state) is dict else None
    if type(collector) is not EvaluationExecutionCollector:
        return None
    try:
        receipt = collector.build_receipt()
        error = ErrorResponse(error=ErrorDetail(message=message, type=type_, code=code)).model_dump(
            mode="json", by_alias=True
        )
        content = encode_evaluation_envelope(
            completion=None,
            error=error,
            receipt=receipt,
        )
    except (EvaluationContractError, EvaluationReceiptError, TypeError, ValueError):
        return None
    return Response(
        content=content,
        status_code=status_code,
        headers={
            "Content-Type": EVALUATION_MEDIA_TYPE,
            "Cache-Control": "no-store",
            "X-Request-ID": receipt.evidence.request_id.value,
            "X-Trace-ID": receipt.evidence.trace_id.value,
        },
    )
