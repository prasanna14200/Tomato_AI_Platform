"""Pure Stage 8.2 contract acceptance tests; no evaluation execution."""

import json
from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest

from services.control_plane.contracts import RevisionDigest
from services.evaluation.contracts import (
    DATASET_DIGEST_DOMAIN,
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
from services.evaluation.errors import EvaluationContractError
from services.evaluation.validation import MAX_CASE_BYTES, MAX_CASES, MAX_DATASET_BYTES
from services.gateway.accounting.money import MAX_ATTEMPT_COST_UNITS
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.observability.attempts import ActualAttemptEvidence, ActualAttemptId
from services.gateway.observability.correlation import RequestId, TraceId


def _request(content: str = "question") -> dict[str, object]:
    return {"model": "test-model", "messages": [{"role": "user", "content": content}]}


def _case(
    number: int = 1, *, request: object = None, expected: object = "answer"
) -> EvaluationCase:
    return EvaluationCase(
        CaseId(f"case-{number}"),
        _request() if request is None else request,
        EvaluatorSpec.builtin("exact_text"),
        expected,
    )


def _dataset(cases: object = None, **kwargs: object) -> EvaluationDataset:
    return EvaluationDataset(
        DatasetId("dataset-1"),
        DatasetVersion("v1"),
        [_case()] if cases is None else cases,
        **kwargs,
    )


def _run(**kwargs: object) -> EvaluationRunConfig:
    return EvaluationRunConfig(
        RunId.new(),
        AuthenticatedTeam("team-1", "Team", "key-1"),
        DatasetId("dataset-1"),
        DatasetVersion("v1"),
        _dataset().digest,
        **kwargs,
    )


def _result(outcome: EvaluationOutcome, **kwargs: object) -> EvaluationCaseResult:
    return EvaluationCaseResult(
        RunId.new(),
        CaseId("case-1"),
        EvaluatorId("exact_text"),
        EvaluatorVersion("v1"),
        outcome,
        **kwargs,
    )


def test_valid_distinct_identities_and_rejections() -> None:
    assert DatasetId("data_1").value == "data_1"
    assert DatasetVersion("v1") != CaseId("v1")
    assert DatasetId("same") != CaseId("same")
    assert len({DatasetId("a"), DatasetId("a")}) == 1
    assert len(RunId.new().value) == 32
    for constructor in (DatasetId, DatasetVersion, CaseId, EvaluatorId, EvaluatorVersion):
        for bad in ("", " ", "bad\n", "x" * 65, "\ud800", 1, True, None):
            with pytest.raises(EvaluationContractError):
                constructor(bad)
    with pytest.raises(EvaluationContractError):
        RunId("x" * 32)


def test_schema_and_dataset_cardinality_are_strict() -> None:
    for bad in (0, 2, True, "1"):
        with pytest.raises(EvaluationContractError):
            _dataset(schema_version=bad)
    with pytest.raises(EvaluationContractError):
        _dataset([])
    with pytest.raises(EvaluationContractError):
        _dataset([_case(), _case()])
    assert len(_dataset([_case(i) for i in range(1, MAX_CASES + 1)]).cases) == MAX_CASES
    with pytest.raises(EvaluationContractError):
        _dataset([_case(i) for i in range(1, MAX_CASES + 2)])


def test_dataset_snapshots_case_collection() -> None:
    source = [_case(1)]
    dataset = _dataset(source)
    original_digest = dataset.digest
    source.append(_case(2))
    assert len(dataset.cases) == 1
    assert dataset.digest == original_digest
    with pytest.raises(FrozenInstanceError):
        dataset.cases = ()


def test_dataset_revalidates_nested_case_identity() -> None:
    case = _case()
    object.__setattr__(case.case_id, "value", "invalid\ncase")
    with pytest.raises(EvaluationContractError):
        _dataset([case])


def test_gateway_request_semantics_and_stream_rejection() -> None:
    request = ChatCompletionRequest.model_validate(_request())
    assert _case(request=request).request_copy().model == "test-model"
    rich = _request()
    rich["temperature"] = 0.4
    rich["max_completion_tokens"] = 12
    rich["response_format"] = {"type": "json_object"}
    assert _case(request=rich).request_copy().model_dump(exclude_unset=True)["temperature"] == 0.4
    for invalid in ({"model": "", "messages": []}, {**_request(), "api_key": "secret"}):
        with pytest.raises(EvaluationContractError):
            _case(request=invalid)
    with pytest.raises(EvaluationContractError):
        _case(request={**_request(), "stream": True})


def test_gateway_rich_request_aliases_nulls_and_order_survive_snapshot() -> None:
    request = {
        "model": "test-model",
        "messages": [
            {"role": "user", "content": "first"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {"name": "lookup", "arguments": '{"q":1}'},
                    }
                ],
            },
            {"role": "tool", "content": "result", "tool_call_id": "call-1"},
        ],
        "temperature": 1.0,
        "top_p": 0.5,
        "max_completion_tokens": 10,
        "tools": [
            {
                "type": "function",
                "function": {"name": "lookup", "parameters": {"z": 1, "a": [True, None]}},
            }
        ],
        "tool_choice": {"type": "function", "function": {"name": "lookup"}},
        "response_format": {
            "type": "json_schema",
            "json_schema": {
                "name": "reply",
                "schema": {"type": "object", "properties": {"x": {"type": "string"}}},
                "strict": True,
            },
        },
    }
    case = _case(request=request)
    returned = case.request_copy().model_dump(mode="python", by_alias=True, exclude_unset=True)
    assert returned["messages"][0]["content"] == "first"
    assert returned["messages"][1]["content"] is None
    assert returned["messages"][1]["tool_calls"][0]["function"]["arguments"] == '{"q":1}'
    assert returned["messages"][2]["tool_call_id"] == "call-1"
    assert returned["response_format"]["json_schema"]["schema"]["type"] == "object"
    assert returned["tools"][0]["function"]["parameters"]["a"] == [True, None]
    assert returned["tool_choice"]["function"]["name"] == "lookup"
    assert returned["temperature"] == 1.0 and returned["top_p"] == 0.5
    assert returned["max_completion_tokens"] == 10
    assert "temperature" not in _case().request_copy().model_fields_set
    assert (
        "temperature"
        in _case(request={**_request(), "temperature": None}).request_copy().model_fields_set
    )


def test_case_snapshots_request_and_expected_value_without_diagnostics() -> None:
    sensitive = "SENSITIVE_EVALUATION_MARKER"
    request = _request(sensitive)
    expected = {"tool_name": "lookup", "arguments": {"nested": [sensitive]}}
    case = EvaluationCase(
        CaseId("case-1"), request, EvaluatorSpec.builtin("tool_arguments"), expected
    )
    before = case.canonical_bytes()
    request["messages"][0]["content"] = "changed"
    expected["arguments"]["nested"].append("changed")
    assert case.canonical_bytes() == before
    copy = case.request_copy()
    copy.messages[0].content = "changed"
    case.expected_copy()["arguments"]["nested"].append("changed")
    assert case.canonical_bytes() == before
    assert sensitive not in repr(case)
    with pytest.raises(EvaluationContractError) as error:
        _case(expected={"secret": sensitive})
    assert sensitive not in str(error.value)
    with pytest.raises(FrozenInstanceError):
        case.tags = ()


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("exact_text", "answer"),
        ("normalized_text", "answer"),
        ("required_substring", "answer"),
        ("json_shape", {"required_keys": ["answer"], "field_types": {"answer": "string"}}),
        ("tool_name", "lookup"),
        ("tool_arguments", {"tool_name": "lookup", "arguments": {"id": 2}}),
    ],
)
def test_closed_evaluator_kinds_accept_typed_expectations(kind: str, expected: object) -> None:
    assert EvaluationCase(CaseId("c"), _request(), EvaluatorSpec.builtin(kind), expected)


def test_evaluator_rejects_unknown_version_type_and_executable_values() -> None:
    with pytest.raises(EvaluationContractError):
        EvaluatorSpec.builtin("python")
    with pytest.raises(EvaluationContractError):
        EvaluatorSpec("exact_text", EvaluatorId("exact_text"), EvaluatorVersion("v2"))
    for kind, invalid in (
        ("exact_text", 1),
        ("required_substring", ""),
        ("json_shape", {"required_keys": ["x"], "field_types": {"x": "exec"}}),
        ("json_shape", {"required_keys": ["x", "x"], "field_types": {"x": "string"}}),
        ("tool_name", {}),
        ("tool_arguments", {"tool_name": "x", "arguments": lambda: None}),
    ):
        with pytest.raises(EvaluationContractError):
            EvaluationCase(CaseId("c"), _request(), EvaluatorSpec.builtin(kind), invalid)


def test_case_and_dataset_canonical_byte_bounds() -> None:
    assert len(_case().canonical_bytes()) <= MAX_CASE_BYTES
    with pytest.raises(EvaluationContractError) as error:
        _case(request=_request("x" * MAX_CASE_BYTES))
    assert error.value.reason == "resource_limit"
    dataset = _dataset([_case(i) for i in range(1, 101)])
    assert len(dataset.canonical_bytes()) < MAX_DATASET_BYTES
    # 100 cases of <=64 KiB, plus the bounded root envelope, cannot reach 8 MiB.
    assert 100 * MAX_CASE_BYTES + 1024 < MAX_DATASET_BYTES
    with pytest.raises(EvaluationContractError):
        _case(request=_request("界" * MAX_CASE_BYTES))


def test_exact_case_byte_boundary_and_dataset_envelope_proof() -> None:
    empty_size = len(_case(request=_request("")).canonical_bytes())
    assert (
        len(_case(request=_request("x" * (MAX_CASE_BYTES - empty_size))).canonical_bytes())
        == MAX_CASE_BYTES
    )
    with pytest.raises(EvaluationContractError):
        _case(request=_request("x" * (MAX_CASE_BYTES - empty_size + 1)))
    envelope = len(
        json.dumps(
            {"schema_version": 1, "dataset_id": "d" * 64, "dataset_version": "v" * 32, "cases": []},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    )
    assert 100 * MAX_CASE_BYTES + 99 + envelope < MAX_DATASET_BYTES


def test_digest_is_canonical_order_sensitive_and_validated() -> None:
    first = _dataset()
    assert first.digest == RevisionDigest.from_canonical_bytes(
        first.canonical_bytes(), domain=DATASET_DIGEST_DOMAIN
    )
    assert _dataset(digest=first.digest).digest == first.digest
    with pytest.raises(EvaluationContractError):
        _dataset(digest=RevisionDigest.from_canonical_bytes(b"different"))
    left = _request()
    right = {"messages": left["messages"], "model": left["model"]}
    assert _case(request=left).canonical_bytes() == _case(request=right).canonical_bytes()
    assert _dataset([_case(1), _case(2)]).digest != _dataset([_case(2), _case(1)]).digest
    assert _dataset([_case(expected="answer")]).digest != _dataset([_case(expected="other")]).digest


def test_equivalent_dictionary_orders_have_identical_dataset_digest() -> None:
    left = _request()
    left["response_format"] = {
        "type": "json_schema",
        "json_schema": {
            "name": "r",
            "schema": {
                "type": "object",
                "properties": {"a": {"type": "string"}, "b": {"type": "number"}},
            },
        },
    }
    right = {
        "response_format": {
            "json_schema": {
                "schema": {
                    "properties": {"b": {"type": "number"}, "a": {"type": "string"}},
                    "type": "object",
                },
                "name": "r",
            },
            "type": "json_schema",
        },
        "messages": left["messages"],
        "model": left["model"],
    }
    assert _dataset([_case(request=left)]).digest == _dataset([_case(request=right)]).digest


def test_distinct_json_number_and_boolean_values_have_distinct_digests() -> None:
    def dataset_with(value: object) -> EvaluationDataset:
        case = EvaluationCase(
            CaseId("c"),
            _request(),
            EvaluatorSpec.builtin("tool_arguments"),
            {"tool_name": "lookup", "arguments": {"value": value}},
        )
        return _dataset([case])

    assert len({dataset_with(value).digest for value in (1, 1.0, True)}) == 3


def test_nested_json_rejects_cycles_depth_count_unicode_and_nonfinite() -> None:
    cyclic: list[object] = []
    cyclic.append(cyclic)
    deep: object = "leaf"
    for _ in range(40):
        deep = [deep]
    for invalid in (cyclic, deep, list(range(17_000)), "\ud800", float("nan"), float("inf")):
        with pytest.raises(EvaluationContractError):
            EvaluationCase(
                CaseId("c"),
                _request(),
                EvaluatorSpec.builtin("tool_arguments"),
                {"tool_name": "lookup", "arguments": {"value": invalid}},
            )


def test_run_limits_requested_identity_and_no_retries() -> None:
    assert _run().concurrency == 1
    assert _run(concurrency=2).concurrency == 2
    target = ResolvedTarget("provider", "model")
    assert _run(requested_target=target).requested_target == target
    for bad in (0, 3, True, 1.5):
        with pytest.raises(EvaluationContractError):
            _run(concurrency=bad)
    for field, bad in (
        ("case_deadline_seconds", 0),
        ("case_deadline_seconds", True),
        ("case_deadline_seconds", 301),
        ("run_deadline_seconds", float("inf")),
        ("run_deadline_seconds", 3601),
    ):
        with pytest.raises(EvaluationContractError):
            _run(**{field: bad})
    with pytest.raises(EvaluationContractError):
        _run(case_deadline_seconds=120, run_deadline_seconds=60)
    with pytest.raises(EvaluationContractError):
        _run(runner_retries=1)
    with pytest.raises(EvaluationContractError):
        _run(runner_retries=True)


def test_execution_evidence_distinguishes_requested_actual_unknown_and_empty() -> None:
    requested = ResolvedTarget("p1", "m1")
    actual = ResolvedTarget("p2", "m2")
    assert EvaluationExecutionEvidence(requested_target=requested).actual_successful_target is None
    assert EvaluationExecutionEvidence().attempts is None
    assert EvaluationExecutionEvidence(attempts=[]).attempts == ()
    attempt = ActualAttemptEvidence(ActualAttemptId.new(), actual, 1, False, False)
    evidence = EvaluationExecutionEvidence(
        requested_target=requested, actual_successful_target=actual, attempts=[attempt]
    )
    assert evidence.requested_target != evidence.actual_successful_target
    assert evidence.attempts == (attempt,)
    source = [attempt]
    copied = EvaluationExecutionEvidence(attempts=source)
    source.clear()
    assert copied.attempts == (attempt,)
    with pytest.raises(FrozenInstanceError):
        copied.attempts = ()


def test_execution_evidence_rejects_inconsistent_combinations() -> None:
    target = ResolvedTarget("p", "m")
    attempt = ActualAttemptEvidence(ActualAttemptId.new(), target, 1, False, False)
    for kwargs in (
        {"attempts": [attempt, attempt]},
        {"attempts": [], "actual_successful_target": target},
        {"attempts": [attempt], "actual_successful_target": ResolvedTarget("q", "n")},
        {"cache_outcome": "hit", "attempts": [attempt]},
        {"cache_outcome": "hit", "actual_successful_target": target},
        {"request_id": RequestId.new()},
        {"trace_id": TraceId.new()},
        {"captured_revision": "v1"},
        {"cache_outcome": "invented"},
        {"attempts": [attempt] * 33},
    ):
        with pytest.raises(EvaluationContractError):
            EvaluationExecutionEvidence(**kwargs)
    assert EvaluationExecutionEvidence(cache_outcome="hit", attempts=()).attempts == ()
    assert EvaluationExecutionEvidence(cache_outcome="hit", attempts=None).attempts is None


def test_result_rejects_metrics_contradicting_complete_attempt_evidence() -> None:
    target = ResolvedTarget("provider", "model")
    attempt = ActualAttemptEvidence(ActualAttemptId.new(), target, 1, False, False)
    evidence = EvaluationExecutionEvidence(attempts=(attempt,))
    assert _result(
        EvaluationOutcome.CANCELLED,
        evidence=evidence,
        metrics=EvaluationMetrics(actual_attempt_count=1, retry_count=0, fallback_count=0),
        failure_category="cancelled",
    )
    with pytest.raises(EvaluationContractError):
        _result(
            EvaluationOutcome.CANCELLED,
            evidence=evidence,
            metrics=EvaluationMetrics(actual_attempt_count=0),
            failure_category="cancelled",
        )
    retry = ActualAttemptEvidence(ActualAttemptId.new(), target, 2, True, False)
    complete = EvaluationExecutionEvidence(attempts=(attempt, retry))
    with pytest.raises(EvaluationContractError):
        _result(
            EvaluationOutcome.CANCELLED,
            evidence=complete,
            metrics=EvaluationMetrics(actual_attempt_count=2, retry_count=0),
            failure_category="cancelled",
        )


def test_evidence_revalidates_nested_attempt_identity() -> None:
    invalid_id = object.__new__(ActualAttemptId)
    object.__setattr__(invalid_id, "value", "invalid")
    attempt = ActualAttemptEvidence(
        invalid_id, ResolvedTarget("provider", "model"), 1, False, False
    )
    with pytest.raises(EvaluationContractError):
        EvaluationExecutionEvidence(attempts=(attempt,))
    bad_request_id = object.__new__(RequestId)
    object.__setattr__(bad_request_id, "value", "invalid")
    with pytest.raises(EvaluationContractError):
        EvaluationExecutionEvidence(request_id=bad_request_id, trace_id=TraceId.new())


def test_evidence_rejects_noncontiguous_complete_attempt_sequence() -> None:
    target = ResolvedTarget("provider", "model")
    first = ActualAttemptEvidence(ActualAttemptId.new(), target, 1, False, False)
    third = ActualAttemptEvidence(ActualAttemptId.new(), target, 3, True, False)
    with pytest.raises(EvaluationContractError):
        EvaluationExecutionEvidence(attempts=(first, third))


def test_metrics_unknown_zero_exact_money_and_invalid_values() -> None:
    assert EvaluationMetrics().input_tokens is None
    zero = EvaluationMetrics(
        input_tokens=0,
        output_tokens=0,
        total_tokens=0,
        settled_expenditure_units=0,
        pending_liability_units=0,
    )
    assert zero.input_tokens == 0 and zero.settled_expenditure_units == 0
    assert (
        EvaluationMetrics(
            settled_expenditure_units=MAX_ATTEMPT_COST_UNITS
        ).settled_expenditure_units
        == MAX_ATTEMPT_COST_UNITS
    )
    for kwargs in (
        {"input_tokens": -1},
        {"input_tokens": True},
        {"input_tokens": float("nan")},
        {"settled_expenditure_units": Decimal("1")},
        {"pending_liability_units": float("inf")},
        {"input_tokens": 1, "output_tokens": 2, "total_tokens": 4},
        {"actual_attempt_count": 0, "retry_count": 1},
    ):
        with pytest.raises(EvaluationContractError):
            EvaluationMetrics(**kwargs)


def test_result_scoring_outcomes_and_safe_failure_categories() -> None:
    assert _result(EvaluationOutcome.PASSED, score_basis_points=10_000).score_basis_points == 10_000
    assert _result(EvaluationOutcome.FAILED, score_basis_points=0).score_basis_points == 0
    assert _result(EvaluationOutcome.INFRASTRUCTURE_ERROR, failure_category="timeout")
    assert _result(EvaluationOutcome.EVALUATION_ERROR, failure_category="scorer")
    assert _result(EvaluationOutcome.CANCELLED, failure_category="cancelled")
    assert _result(EvaluationOutcome.NOT_EXECUTED, failure_category="not_executed")
    for outcome, kwargs in (
        (EvaluationOutcome.PASSED, {"score_basis_points": 0}),
        (EvaluationOutcome.FAILED, {"score_basis_points": 10_000}),
        (EvaluationOutcome.INFRASTRUCTURE_ERROR, {"score_basis_points": 10_000}),
        (EvaluationOutcome.EVALUATION_ERROR, {"score_basis_points": 0}),
        (EvaluationOutcome.CANCELLED, {"score_basis_points": 0}),
        (EvaluationOutcome.NOT_EXECUTED, {"score_basis_points": 10_000}),
        (EvaluationOutcome.NOT_EXECUTED, {"metrics": EvaluationMetrics()}),
        (EvaluationOutcome.FAILED, {"score_basis_points": 0, "failure_category": "timeout"}),
    ):
        with pytest.raises(EvaluationContractError):
            _result(outcome, **kwargs)
    sensitive = "SENSITIVE_EVALUATION_MARKER"
    with pytest.raises(EvaluationContractError) as error:
        _result(EvaluationOutcome.EVALUATION_ERROR, failure_category=sensitive)
    assert sensitive not in str(error.value)
    assert sensitive not in repr(_result(EvaluationOutcome.PASSED, score_basis_points=10_000))
    assert sensitive not in repr(EvaluationContractError(sensitive))
    assert EvaluationContractError(sensitive).reason == "invalid_result"


def test_contract_construction_is_pure(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket
    import sqlite3
    from pathlib import Path

    import httpx

    from services.gateway.providers.transport import ProviderTransport
    from shared.redis.client import RedisFoundation

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("I/O during contract construction")

    async def forbidden_async(*args: object, **kwargs: object) -> None:
        raise AssertionError("I/O during contract construction")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(Path, "open", forbidden)
    monkeypatch.setattr(Path, "read_bytes", forbidden)
    monkeypatch.setattr(Path, "read_text", forbidden)
    monkeypatch.setattr(httpx.AsyncClient, "send", forbidden_async)
    monkeypatch.setattr(ProviderTransport, "complete", forbidden_async)
    monkeypatch.setattr(ProviderTransport, "stream", forbidden_async)
    monkeypatch.setattr(RedisFoundation, "execute_script", forbidden_async)
    assert _dataset().digest.value.startswith("sha256:")
    assert _run().concurrency == 1
    with pytest.raises(EvaluationContractError):
        _case(request={"model": "", "messages": []})
