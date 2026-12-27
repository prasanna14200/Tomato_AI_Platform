"""Synthetic, pure scoring acceptance tests."""

import socket
import sqlite3

import pytest

from services.evaluation.contracts import (
    CaseId,
    EvaluationCase,
    EvaluationOutcome,
    EvaluatorSpec,
    RunId,
)
from services.evaluation.scoring import score_case


def case(kind: str, expected: object) -> EvaluationCase:
    return EvaluationCase(
        CaseId("case-1"),
        {"model": "test-model", "messages": [{"role": "user", "content": "synthetic"}]},
        EvaluatorSpec.builtin(kind),
        expected,
    )


@pytest.mark.parametrize(
    ("kind", "expected", "text", "outcome"),
    [
        ("exact_text", "Answer", "Answer", EvaluationOutcome.PASSED),
        ("exact_text", "Answer", "answer", EvaluationOutcome.FAILED),
        ("normalized_text", "ＦＯＯ  BAR", "foo\nbar", EvaluationOutcome.PASSED),
        ("normalized_text", "foo!", "foo", EvaluationOutcome.FAILED),
        ("required_substring", "needle", "a needle here", EvaluationOutcome.PASSED),
        ("required_substring", "needle", "Needle", EvaluationOutcome.FAILED),
        (
            "json_shape",
            {"required_keys": ["answer"], "field_types": {"answer": "integer"}},
            '{"answer":1,"extra":true}',
            EvaluationOutcome.PASSED,
        ),
        (
            "json_shape",
            {"required_keys": ["answer"], "field_types": {"answer": "integer"}},
            '{"answer":true}',
            EvaluationOutcome.FAILED,
        ),
        (
            "json_shape",
            {"required_keys": ["answer"], "field_types": {"answer": "integer"}},
            '{"answer":1,"answer":2}',
            EvaluationOutcome.FAILED,
        ),
        (
            "json_shape",
            {"required_keys": ["answer"], "field_types": {"answer": "integer"}},
            "{bad}",
            EvaluationOutcome.FAILED,
        ),
        (
            "json_shape",
            {"required_keys": ["answer"], "field_types": {"answer": "number"}},
            '{"answer":NaN}',
            EvaluationOutcome.FAILED,
        ),
    ],
)
def test_text_and_json(kind: str, expected: object, text: str, outcome: EvaluationOutcome) -> None:
    result = score_case(RunId.new(), case(kind, expected), text=text)
    assert result.outcome is outcome
    assert result.score_basis_points == (10_000 if outcome is EvaluationOutcome.PASSED else 0)


@pytest.mark.parametrize(
    ("kind", "expected", "calls", "outcome"),
    [
        (
            "tool_name",
            "lookup",
            [{"name": "other", "arguments": "{}"}, {"name": "lookup", "arguments": "{}"}],
            EvaluationOutcome.PASSED,
        ),
        ("tool_name", "lookup", [], EvaluationOutcome.FAILED),
        ("tool_name", "lookup", [{"name": "other", "arguments": "{}"}], EvaluationOutcome.FAILED),
        (
            "tool_arguments",
            {"tool_name": "lookup", "arguments": {"id": 2}},
            [{"name": "lookup", "arguments": '{"id":2}'}],
            EvaluationOutcome.PASSED,
        ),
        (
            "tool_arguments",
            {"tool_name": "lookup", "arguments": {"id": 2}},
            [{"name": "lookup", "arguments": '{"id":true}'}],
            EvaluationOutcome.FAILED,
        ),
        (
            "tool_arguments",
            {"tool_name": "lookup", "arguments": {"id": 2}},
            [{"name": "lookup", "arguments": '{"id":2,"id":3}'}],
            EvaluationOutcome.FAILED,
        ),
        (
            "tool_arguments",
            {"tool_name": "lookup", "arguments": {"id": 2}},
            [{"name": "lookup", "arguments": "{broken}"}],
            EvaluationOutcome.FAILED,
        ),
    ],
)
def test_tool_calls(
    kind: str, expected: object, calls: list[dict[str, str]], outcome: EvaluationOutcome
) -> None:
    assert score_case(RunId.new(), case(kind, expected), tool_calls=calls).outcome is outcome


def test_invalid_scoring_input_and_unscored_execution() -> None:
    item = case("exact_text", "ok")
    run = RunId.new()
    assert score_case(run, item).outcome is EvaluationOutcome.EVALUATION_ERROR
    assert score_case(run, item, text="x" * 65537).score_basis_points is None
    assert (
        score_case(run, item, text="ok", tool_calls=[]).outcome
        is EvaluationOutcome.EVALUATION_ERROR
    )
    for outcome, category in (
        (EvaluationOutcome.INFRASTRUCTURE_ERROR, "transport"),
        (EvaluationOutcome.CANCELLED, "cancelled"),
        (EvaluationOutcome.NOT_EXECUTED, "not_executed"),
    ):
        result = score_case(run, item, execution_outcome=outcome, failure_category=category)
        assert result.outcome is outcome and result.score_basis_points is None


def test_no_external_io(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("external IO")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    assert score_case(RunId.new(), case("exact_text", "ok"), text="ok").score_basis_points == 10000
