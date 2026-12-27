"""Strict request-bound receipt and transient scoring-input contracts."""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from services.evaluation.contracts import (
    CaseId,
    DatasetId,
    DatasetVersion,
    EvaluationCase,
    EvaluationDataset,
    EvaluationRunConfig,
    EvaluatorSpec,
    RunId,
)
from services.evaluation.errors import EvaluationContractError
from services.evaluation.receipts import (
    _AUTHORIZATION_SENTINEL,
    MAX_RECEIPT_BYTES,
    AuthorizedEvaluationRequest,
    EvaluationExecutionCollector,
    EvaluationFinancialEvidence,
    EvaluationReceiptError,
    EvaluationRequestMetadata,
    EvaluationScoringInput,
    EvaluationToolCallInput,
    canonical_request_digest,
    decode_receipt,
    decode_request_metadata,
    encode_receipt,
    encode_request_metadata,
    strict_json_loads,
)
from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import RequestCorrelation, RequestId, TraceId


def _request(content: str = "question") -> ChatCompletionRequest:
    return ChatCompletionRequest.model_validate(
        {"model": "test-model", "messages": [{"role": "user", "content": content}]}
    )


def _dataset(request: ChatCompletionRequest | None = None) -> EvaluationDataset:
    case = EvaluationCase(
        CaseId("case-1"),
        request or _request(),
        EvaluatorSpec.builtin("exact_text"),
        "expected",
    )
    return EvaluationDataset(DatasetId("dataset-1"), DatasetVersion("v1"), [case])


def _authorized(
    request: ChatCompletionRequest,
    *,
    case_id: str = "case-1",
    target: ResolvedTarget | None = None,
    prompt: PromptIdentity | None = None,
    cache_mode: str = "normal",
) -> tuple[EvaluationRunConfig, EvaluationRequestMetadata, AuthorizedEvaluationRequest]:
    dataset = _dataset(request)
    team = AuthenticatedTeam("team-1", "Synthetic team", "key-1")
    run_id = RunId.new()
    config = EvaluationRunConfig(
        run_id,
        team,
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
        requested_target=target,
        requested_prompt=prompt,
        cache_mode=cache_mode,
    )
    metadata = EvaluationRequestMetadata(
        run_id,
        case_id,
        cache_mode,
        target,
        prompt,
    )
    request_digest = canonical_request_digest(request)
    authorized = AuthorizedEvaluationRequest._issue(
        metadata,
        team,
        request_digest,
        issuer=_AUTHORIZATION_SENTINEL,
    )
    return config, metadata, authorized


def test_metadata_round_trip_rejects_duplicates_and_unknown_fields() -> None:
    config, metadata, _ = _authorized(
        _request(),
        target=ResolvedTarget("synthetic", "test-model"),
        prompt=PromptIdentity("pinned", "v1"),
    )
    encoded = encode_request_metadata(metadata)
    decoded = decode_request_metadata(encoded)
    assert decoded == metadata
    assert config.run_id == decoded.run_id

    with pytest.raises(EvaluationReceiptError):
        strict_json_loads(b'{"x":1,"x":2}', maximum=128)
    with pytest.raises(EvaluationReceiptError):
        decode_request_metadata(encoded[:-1] + b',"unexpected":true}')
    with pytest.raises(EvaluationReceiptError):
        decode_request_metadata(encoded + b" " * 2048)


def test_receipt_decoder_rejects_duplicate_and_unknown_fields() -> None:
    _, _, authorized = _authorized(_request())
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=RequestId.new(),
        trace_id=TraceId.new(),
    )
    encoded = encode_receipt(collector.build_receipt())
    duplicate = encoded.replace(
        b'"schema_version":1,',
        b'"schema_version":1,"schema_version":1,',
        1,
    )
    unknown = json.dumps(
        {**json.loads(encoded), "unexpected": True},
        separators=(",", ":"),
    ).encode()

    with pytest.raises(EvaluationReceiptError):
        decode_receipt(duplicate)
    with pytest.raises(EvaluationReceiptError):
        decode_receipt(unknown)
    with pytest.raises(EvaluationReceiptError):
        decode_receipt(b"x" * (MAX_RECEIPT_BYTES + 1))


def test_request_digest_binds_the_validated_submitted_payload() -> None:
    first = _request("original")
    second = _request("changed")
    assert canonical_request_digest(first) != canonical_request_digest(second)
    _, _, authorized = _authorized(first)
    assert authorized.is_valid_for(AuthenticatedTeam("team-1", "Synthetic team", "key-1"))
    assert not authorized.is_valid_for(AuthenticatedTeam("team-2", "Other team", "key-2"))
    assert "original" not in repr(authorized)


def test_scoring_input_supports_json_text_and_tool_arguments_without_repr_leaks() -> None:
    secret = "OUTPUT_SECRET_MARKER"
    secret_tool_name = "OUTPUT_TOOL_NAME_SECRET"
    output = EvaluationScoringInput(
        '{"answer":"value"}',
        (EvaluationToolCallInput(secret_tool_name, '{"query":"' + secret + '"}'),),
    )
    assert output.to_payload()["assistant_text"] == '{"answer":"value"}'
    assert output.tool_calls[0].arguments_json.endswith(secret + '"}')
    assert output.transient_size() > 0
    assert secret not in repr(output)
    assert secret_tool_name not in repr(output.tool_calls[0])
    assert secret not in repr(output.tool_calls[0])
    with pytest.raises(EvaluationContractError):
        EvaluationScoringInput(None, None)


def test_actual_attempt_evidence_distinguishes_unknown_from_confirmed_zero() -> None:
    request = _request()
    config, _, authorized = _authorized(request)
    request_id, trace_id = RequestId.new(), TraceId.new()
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=request_id,
        trace_id=trace_id,
    )
    unknown = collector.build_receipt()
    assert unknown.evidence.attempts == ()
    assert unknown.metrics.actual_attempt_count == 0

    collector.attempts_complete = False
    unavailable = collector.build_receipt()
    assert unavailable.evidence.attempts is None
    assert unavailable.metrics.actual_attempt_count is None
    assert config.run_id == unknown.run_id


def test_evaluation_cache_bypass_receipt_cannot_report_cache_hit() -> None:
    _, _, authorized = _authorized(_request(), cache_mode="evaluation_bypass")
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=RequestId.new(),
        trace_id=TraceId.new(),
    )
    collector.record_cache("lookup", "hit")
    collector.record_cache("population", "not_attempted")

    with pytest.raises(EvaluationContractError):
        collector.build_receipt()


def test_cache_hit_requires_confirmed_zero_actual_attempts() -> None:
    _, _, authorized = _authorized(_request())
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=RequestId.new(),
        trace_id=TraceId.new(),
    )
    collector.record_cache("lookup", "hit")
    collector.record_cache("population", "not_attempted")
    collector.attempts_complete = False

    with pytest.raises(EvaluationContractError):
        collector.build_receipt()


def test_recorded_invocation_identity_is_request_and_team_bound() -> None:
    request = _request()
    _, _, authorized = _authorized(request, target=ResolvedTarget("synthetic", "test-model"))
    request_id, trace_id = RequestId.new(), TraceId.new()
    attempt = ActualAttemptEvidence.new(
        target=ResolvedTarget("synthetic", "test-model"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=RequestCorrelation(request_id, trace_id).bind(
            AuthenticatedTeam("team-1", "Synthetic team", "key-1")
        ),
        team=AuthenticatedTeam("team-1", "Synthetic team", "key-1"),
    )
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=request_id,
        trace_id=trace_id,
    )
    collector.record_attempt(attempt)
    collector.record_execution((SimpleNamespace(actual_attempt=attempt),))
    collector.successful_attempt_id = attempt.attempt_id
    receipt = collector.build_receipt()
    assert receipt.evidence.attempts == (attempt,)
    assert receipt.successful_attempt_id == attempt.attempt_id
    assert receipt.evidence.actual_successful_target == attempt.target


def test_retry_fallback_and_synthetic_skip_evidence_is_explicit() -> None:
    request = _request()
    _, _, authorized = _authorized(
        request,
        target=ResolvedTarget("synthetic", "test-model"),
    )
    team = AuthenticatedTeam("team-1", "Synthetic team", "key-1")
    request_id, trace_id = RequestId.new(), TraceId.new()
    correlation = RequestCorrelation(request_id, trace_id).bind(team)
    initial = ActualAttemptEvidence.new(
        target=ResolvedTarget("synthetic", "test-model"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=correlation,
        team=team,
    )
    retry = ActualAttemptEvidence.new(
        target=ResolvedTarget("synthetic", "test-model"),
        sequence=2,
        retry=True,
        fallback=False,
        correlation=correlation,
        team=team,
    )
    fallback = ActualAttemptEvidence.new(
        target=ResolvedTarget("fallback", "test-model"),
        sequence=3,
        retry=False,
        fallback=True,
        correlation=correlation,
        team=team,
    )
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=request_id,
        trace_id=trace_id,
    )
    collector.record_attempt(initial)
    collector.record_attempt(retry)
    collector.record_attempt(fallback)
    collector.record_execution(
        (
            SimpleNamespace(actual_attempt=initial),
            SimpleNamespace(actual_attempt=retry),
            SimpleNamespace(actual_attempt=fallback),
        )
    )
    collector.successful_attempt_id = fallback.attempt_id
    receipt = collector.build_receipt()
    assert [item.retry for item in receipt.evidence.attempts or ()] == [False, True, False]
    assert [item.fallback for item in receipt.evidence.attempts or ()] == [False, False, True]
    assert len({item.attempt_id for item in receipt.evidence.attempts or ()}) == 3

    synthetic_collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=request_id,
        trace_id=trace_id,
    )
    synthetic_collector.record_execution(())
    synthetic_receipt = synthetic_collector.build_receipt()
    assert synthetic_receipt.evidence.attempts == ()
    assert synthetic_receipt.metrics.actual_attempt_count == 0


def test_pending_and_unknown_financial_evidence_preserve_uncertain_totals() -> None:
    request = _request()
    _, _, authorized = _authorized(request)
    team = AuthenticatedTeam("team-1", "Synthetic team", "key-1")
    request_id, trace_id = RequestId.new(), TraceId.new()
    attempt = ActualAttemptEvidence.new(
        target=ResolvedTarget("synthetic", "test-model"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=RequestCorrelation(request_id, trace_id).bind(team),
        team=team,
    )
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=True,
        request_id=request_id,
        trace_id=trace_id,
    )
    collector.record_attempt(attempt)
    collector.record_execution((SimpleNamespace(actual_attempt=attempt),))
    collector.accounting_observation_complete = False
    incomplete = collector.build_receipt()
    assert incomplete.financial.status == "incomplete"
    assert incomplete.financial.settled_expenditure_units is None
    assert incomplete.financial.pending_liability_units is None
    assert incomplete.metrics.settled_expenditure_units is None
    assert incomplete.metrics.pending_liability_units is None


def test_complete_financial_evidence_must_cover_each_actual_attempt() -> None:
    request = _request()
    _, _, authorized = _authorized(request)
    team = AuthenticatedTeam("team-1", "Synthetic team", "key-1")
    request_id, trace_id = RequestId.new(), TraceId.new()
    attempt = ActualAttemptEvidence.new(
        target=ResolvedTarget("synthetic", "test-model"),
        sequence=1,
        retry=False,
        fallback=False,
        correlation=RequestCorrelation(request_id, trace_id).bind(team),
        team=team,
    )
    collector = EvaluationExecutionCollector(
        authorized,
        team.team_id,
        accounting_enabled=True,
        request_id=request_id,
        trace_id=trace_id,
    )
    collector.record_attempt(attempt)
    collector.record_execution((SimpleNamespace(actual_attempt=attempt),))
    collector.successful_attempt_id = attempt.attempt_id
    receipt = collector.build_receipt()
    metrics = replace(
        receipt.metrics,
        settled_expenditure_units=0,
        pending_liability_units=0,
    )

    with pytest.raises(EvaluationContractError):
        replace(
            receipt,
            financial=EvaluationFinancialEvidence("complete", 0, 0, ()),
            metrics=metrics,
        )


def test_no_prompt_content_or_credentials_appear_in_receipt_encoding() -> None:
    prompt_secret = "PROMPT_CONTENT_MUST_NOT_APPEAR"
    request = _request(prompt_secret)
    _, _, authorized = _authorized(request, prompt=PromptIdentity("pinned", "v1"))
    collector = EvaluationExecutionCollector(
        authorized,
        "team-1",
        accounting_enabled=False,
        request_id=RequestId.new(),
        trace_id=TraceId.new(),
    )
    payload = json.dumps(collector.build_receipt().to_payload())
    assert prompt_secret not in payload
    assert "tomato_" not in payload
