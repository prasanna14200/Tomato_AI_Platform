"""Deterministic scoring over bounded transient assistant output.

Text normalization is Unicode NFKC, casefold, then collapse Unicode whitespace
to single ASCII spaces and strip the ends. Punctuation remains significant.
"""

from __future__ import annotations

import json
import unicodedata

from .contracts import (
    EvaluationCase,
    EvaluationCaseResult,
    EvaluationExecutionEvidence,
    EvaluationMetrics,
    EvaluationOutcome,
    RunId,
)
from .errors import EvaluationContractError
from .validation import MAX_CASE_BYTES, bounded_json_bytes

MAX_OUTPUT_BYTES = MAX_CASE_BYTES
MAX_TOOL_CALLS = 32
_INVALID_JSON = object()


def _reject_duplicate(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate")
        result[key] = value
    return result


def _reject_constant(_value: str) -> None:
    raise ValueError("nonfinite")


def _parse_json(raw: str) -> object:
    try:
        if len(raw.encode("utf-8")) > MAX_OUTPUT_BYTES:
            raise EvaluationContractError("resource_limit")
        value = json.loads(
            raw, object_pairs_hook=_reject_duplicate, parse_constant=_reject_constant
        )
        bounded_json_bytes(value, maximum=MAX_OUTPUT_BYTES, reason="invalid_result")
        return value
    except EvaluationContractError:
        raise
    except (UnicodeError, ValueError, RecursionError):
        raise EvaluationContractError("invalid_result") from None


def _normal(text: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def _equal(left: object, right: object) -> bool:
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(_equal(left[key], right[key]) for key in left)
    if type(left) is list:
        return len(left) == len(right) and all(
            _equal(a, b) for a, b in zip(left, right, strict=True)
        )
    return left == right


def _json_type(value: object) -> str:
    return {
        str: "string",
        int: "integer",
        float: "number",
        bool: "boolean",
        dict: "object",
        list: "array",
        type(None): "null",
    }[type(value)]


def _tool_calls(calls: object) -> tuple[tuple[str, object], ...]:
    if type(calls) not in (tuple, list) or len(calls) > MAX_TOOL_CALLS:
        raise EvaluationContractError("invalid_result")
    validated: list[tuple[str, object]] = []
    size = 0
    for call in calls:
        if type(call) is not dict or set(call) != {"name", "arguments"}:
            raise EvaluationContractError("invalid_result")
        name, arguments = call["name"], call["arguments"]
        if type(name) is not str or not name or len(name) > 128 or type(arguments) is not str:
            raise EvaluationContractError("invalid_result")
        size += len(name.encode("utf-8")) + len(arguments.encode("utf-8"))
        if size > MAX_OUTPUT_BYTES:
            raise EvaluationContractError("resource_limit")
        try:
            parsed = _parse_json(arguments)
        except EvaluationContractError as error:
            if error.reason == "resource_limit":
                raise
            parsed = _INVALID_JSON
        validated.append((name, parsed))
    return tuple(validated)


def score_case(
    run_id: RunId,
    case: EvaluationCase,
    *,
    text: str | None = None,
    tool_calls: list[dict[str, str]] | tuple[dict[str, str], ...] | None = None,
    evidence: EvaluationExecutionEvidence | None = None,
    metrics: EvaluationMetrics | None = None,
    execution_outcome: EvaluationOutcome | None = None,
    failure_category: str | None = None,
) -> EvaluationCaseResult:
    """Score one validated case; malformed output fails, invalid input fails scoring.

    `execution_outcome` may be infrastructure_error, cancelled or not_executed.
    Such results carry no score and never inspect transient assistant output.
    """
    if type(run_id) is not RunId or type(case) is not EvaluationCase:
        raise EvaluationContractError("invalid_result")
    run_id.__post_init__()
    case.evaluator.__post_init__()
    if execution_outcome is not None:
        if execution_outcome not in (
            EvaluationOutcome.INFRASTRUCTURE_ERROR,
            EvaluationOutcome.CANCELLED,
            EvaluationOutcome.NOT_EXECUTED,
        ):
            raise EvaluationContractError("invalid_result")
        return EvaluationCaseResult(
            run_id,
            case.case_id,
            case.evaluator.evaluator_id,
            case.evaluator.version,
            execution_outcome,
            evidence=evidence,
            metrics=metrics,
            failure_category=failure_category,
        )
    if failure_category is not None:
        raise EvaluationContractError("invalid_result")
    try:
        kind = case.evaluator.kind
        expected = case.expected_copy()
        if kind in {"exact_text", "normalized_text", "required_substring", "json_shape"}:
            if type(text) is not str or tool_calls is not None:
                raise EvaluationContractError("invalid_result")
            if len(text.encode("utf-8")) > MAX_OUTPUT_BYTES:
                raise EvaluationContractError("resource_limit")
            if kind == "exact_text":
                passed = text == expected
            elif kind == "normalized_text":
                passed = _normal(text) == _normal(expected)
            elif kind == "required_substring":
                passed = expected in text
            else:
                try:
                    document = _parse_json(text)
                except EvaluationContractError as error:
                    if error.reason == "resource_limit":
                        raise
                    document = None
                passed = (
                    type(document) is dict
                    and all(
                        key in document and _json_type(document[key]) == value
                        for key, value in expected["field_types"].items()
                    )
                    and all(key in document for key in expected["required_keys"])
                )
        else:
            if text is not None or tool_calls is None:
                raise EvaluationContractError("invalid_result")
            calls = _tool_calls(tool_calls)
            if kind == "tool_name":
                passed = any(name == expected for name, _ in calls)
            elif kind == "tool_arguments":
                passed = any(
                    name == expected["tool_name"] and _equal(args, expected["arguments"])
                    for name, args in calls
                )
            else:
                raise EvaluationContractError("invalid_result")
        outcome = EvaluationOutcome.PASSED if passed else EvaluationOutcome.FAILED
    except EvaluationContractError as error:
        if error.reason == "resource_limit":
            outcome = EvaluationOutcome.EVALUATION_ERROR
        elif error.reason == "invalid_result":
            outcome = EvaluationOutcome.EVALUATION_ERROR
        else:
            raise
    except (UnicodeError, ValueError, TypeError, RecursionError):
        outcome = EvaluationOutcome.EVALUATION_ERROR
    return EvaluationCaseResult(
        run_id,
        case.case_id,
        case.evaluator.evaluator_id,
        case.evaluator.version,
        outcome,
        score_basis_points=(10_000 if outcome is EvaluationOutcome.PASSED else 0)
        if outcome in (EvaluationOutcome.PASSED, EvaluationOutcome.FAILED)
        else None,
        evidence=evidence,
        metrics=metrics,
        failure_category="scorer" if outcome is EvaluationOutcome.EVALUATION_ERROR else None,
    )
