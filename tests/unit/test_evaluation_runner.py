"""Bounded evaluation HTTP runner tests with synthetic transports only."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import RevisionDigest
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
from services.evaluation.receipts import (
    _AUTHORIZATION_SENTINEL,
    EVALUATION_MEDIA_TYPE,
    MAX_EVALUATION_RESPONSE_BYTES,
    AuthorizedEvaluationRequest,
    EvaluationExecutionCollector,
    EvaluationExecutionRecord,
    EvaluationRequestMetadata,
    canonical_request_digest,
    encode_evaluation_envelope,
)
from services.evaluation.runner import (
    EvaluationGatewayClient,
    EvaluationRunCancelled,
    EvaluationRunner,
    EvaluationRunnerError,
)
from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import RequestCorrelation, RequestId, TraceId

_CREDENTIAL = SecretStr("tomato_" + "a" * 43)


def _inputs(*, cases: int = 1, concurrency: int = 1):
    case_list = [
        EvaluationCase(
            CaseId(f"case-{index}"),
            {
                "model": "test-model",
                "messages": [{"role": "user", "content": f"prompt-{index}"}],
            },
            EvaluatorSpec.builtin("exact_text"),
            "expected",
        )
        for index in range(1, cases + 1)
    ]
    dataset = EvaluationDataset(DatasetId("dataset-1"), DatasetVersion("v1"), case_list)
    team = AuthenticatedTeam("team-1", "Synthetic team", "key-1")
    target = ResolvedTarget("synthetic", "test-model")
    config = EvaluationRunConfig(
        RunId.new(),
        team,
        dataset.dataset_id,
        dataset.version,
        dataset.digest,
        requested_target=target,
        concurrency=concurrency,
    )
    return config, dataset, team, target


def _completion(model: str = "test-model") -> ChatCompletionResponse:
    return ChatCompletionResponse.model_validate(
        {
            "id": "synthetic-completion",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": '{"answer":"ok"}'},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
        }
    )


def _receipt(
    config,
    case,
    request,
    team,
    target,
    *,
    executed: bool = True,
    unknown_attempts: bool = False,
):
    metadata = EvaluationRequestMetadata(
        config.run_id,
        case.case_id.value,
        config.cache_mode,
        config.requested_target,
        config.requested_prompt,
    )
    authorized = AuthorizedEvaluationRequest._issue(
        metadata,
        team,
        canonical_request_digest(request),
        issuer=_AUTHORIZATION_SENTINEL,
    )
    request_id, trace_id = RequestId.new(), TraceId.new()
    collector = EvaluationExecutionCollector(
        authorized,
        team.team_id,
        accounting_enabled=False,
        request_id=request_id,
        trace_id=trace_id,
    )
    collector.capture_context(
        SimpleNamespace(
            snapshot_version="synthetic-v1",
            snapshot_digest=RevisionDigest.from_canonical_bytes(
                b"synthetic-snapshot",
                domain=b"tomato:test-snapshot:v1\x00",
            ),
            prompt_identity=config.requested_prompt,
        )
    )
    if executed:
        attempt = ActualAttemptEvidence.new(
            target=target,
            sequence=1,
            retry=False,
            fallback=False,
            correlation=RequestCorrelation(request_id, trace_id).bind(team),
            team=team,
        )
        collector.record_attempt(attempt)
        collector.record_execution((SimpleNamespace(actual_attempt=attempt),))
        collector.successful_attempt_id = attempt.attempt_id
        collector.record_cache("lookup", "miss")
        collector.record_cache("population", "not_stored")
    if unknown_attempts:
        collector.attempts_complete = False
    return collector.build_receipt(response=_completion() if executed or unknown_attempts else None)


@pytest.mark.asyncio
async def test_gateway_origin_and_credential_constraints_prevent_redirect_leaks() -> None:
    for origin in (
        "http://gateway.example",
        "http://127.0.0.1:8080/path",
        "https://user:secret@gateway.example",
        "https://gateway.example?next=other",
        "https://gateway.example#fragment",
    ):
        with pytest.raises(EvaluationRunnerError):
            EvaluationGatewayClient(
                origin,
                _CREDENTIAL,
                allow_insecure_local_origin=True,
            )
    async with EvaluationGatewayClient("https://gateway.example", _CREDENTIAL) as client:
        assert client._client.follow_redirects is False
        assert client._client.trust_env is False
        assert "a" * 43 not in repr(client)
    with pytest.raises(EvaluationRunnerError):
        EvaluationGatewayClient(
            "https://gateway.example",
            SecretStr("not-a-valid-team-token"),
        )


@pytest.mark.asyncio
async def test_runner_sends_single_bearer_header_and_returns_transient_json_input() -> None:
    config, dataset, team, target = _inputs(cases=4, concurrency=2)
    in_flight = 0
    max_in_flight = 0
    lock = asyncio.Lock()

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, max_in_flight
        assert request.url.path == "/v1/chat/completions"
        assert request.headers.get_list("authorization") == [
            "Bearer " + _CREDENTIAL.get_secret_value()
        ]
        assert len(request.headers.get_list("x-tomato-evaluation")) == 1
        async with lock:
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
        try:
            case_index = len(request.url.query)
            request_body = ChatCompletionRequest.model_validate_json(request.content)
            case = next(
                item
                for item in dataset.cases
                if item.request_copy().messages[0].content == request_body.messages[0].content
            )
            receipt = _receipt(config, case, request_body, team, target)
            body = encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            )
            assert case_index == 0
            await asyncio.sleep(0.01)
            return httpx.Response(
                200,
                headers={
                    "Content-Type": EVALUATION_MEDIA_TYPE,
                    "X-Request-ID": receipt.evidence.request_id.value,
                    "X-Trace-ID": receipt.evidence.trace_id.value,
                },
                content=body,
            )
        finally:
            async with lock:
                in_flight -= 1

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()
    assert result.status == "completed"
    assert len(result.cases) == 4
    assert max_in_flight == 2
    assert all(item.scoring_input is not None for item in result.cases)
    assert result.cases[0].scoring_input.to_payload()["assistant_text"] == '{"answer":"ok"}'
    assert result.transient_output_bytes > 0


@pytest.mark.asyncio
async def test_runner_preserves_policy_error_receipt_without_scoring() -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(config, case, submitted, team, target, executed=False)
        body = encode_evaluation_envelope(
            completion=None,
            error={
                "error": {
                    "message": "Requested target does not match.",
                    "type": "invalid_request_error",
                    "code": "evaluation_target_mismatch",
                }
            },
            receipt=receipt,
        )
        return httpx.Response(
            409,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=body,
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()
    case_result = result.cases[0]
    assert case_result.record.outcome == "infrastructure_error"
    assert case_result.record.failure_category == "policy"
    assert case_result.record.receipt is not None
    assert case_result.scoring_input is None
    assert isinstance(case_result.record, EvaluationExecutionRecord)


@pytest.mark.asyncio
async def test_runner_rejects_success_receipt_without_captured_configuration() -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(config, case, submitted, team, target)
        receipt = replace(
            receipt,
            evidence=replace(
                receipt.evidence,
                captured_revision=None,
                captured_digest=None,
            ),
        )
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
async def test_runner_rejects_success_receipt_with_unknown_attempt_evidence() -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(
            config,
            case,
            submitted,
            team,
            target,
            executed=False,
            unknown_attempts=True,
        )
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
async def test_runner_rejects_success_response_without_receipt_and_does_not_retry() -> None:
    config, dataset, _, _ = _inputs()
    calls = 0

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            headers={"Content-Type": EVALUATION_MEDIA_TYPE},
            content=b"{}",
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert calls == 1
    assert result.status == "completed"
    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "provider"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("run_id", "run"),
        ("case_id", "case"),
        ("team_id", "foreign-team"),
        ("submitted_request_digest", "foreign-request"),
    ],
)
async def test_runner_rejects_receipt_binding_mismatches(field, replacement) -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(
            config,
            case,
            submitted,
            team,
            target,
            executed=field != "team_id",
        )
        if field == "run_id":
            value = replace(receipt, run_id=RunId.new())
        elif field == "case_id":
            value = replace(receipt, case_id="foreign-case")
        elif field == "team_id":
            value = replace(receipt, team_id="foreign-team")
        else:
            value = replace(
                receipt,
                submitted_request_digest=RevisionDigest.from_canonical_bytes(
                    b"foreign-request",
                    domain=b"tomato:test-request:v1\x00",
                ),
            )
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=value,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()
    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
async def test_runner_rejects_correlation_header_mismatches() -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(config, case, submitted, team, target)
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": "foreign-request-id",
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()
    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is None


@pytest.mark.asyncio
async def test_runner_dataset_identity_and_digest_mismatch_are_rejected() -> None:
    config, dataset, _, _ = _inputs()

    mismatched = replace(config, dataset_id=DatasetId("other-dataset"))
    with pytest.raises(EvaluationRunnerError):
        EvaluationRunner(
            mismatched,
            dataset,
            gateway_origin="https://gateway.example",
            credential=_CREDENTIAL,
        )

    mismatched = replace(
        config,
        dataset_digest=RevisionDigest.from_canonical_bytes(
            b"other-digest",
            domain=b"tomato:test-dataset:v1\x00",
        ),
    )
    with pytest.raises(EvaluationRunnerError):
        EvaluationRunner(
            mismatched,
            dataset,
            gateway_origin="https://gateway.example",
            credential=_CREDENTIAL,
        )


@pytest.mark.asyncio
async def test_runner_ambiguous_transport_failure_is_sanitized_and_not_retried() -> None:
    config, dataset, _, _ = _inputs()
    calls = 0
    secret = "ARBITRARY_TRANSPORT_EXCEPTION_SECRET"

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError(secret)

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert calls == 1
    assert result.status == "completed"
    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "transport"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None
    assert secret not in repr(result.cases[0].record)


@pytest.mark.asyncio
async def test_runner_rejects_oversized_evaluation_response_before_parsing() -> None:
    config, dataset, _, _ = _inputs()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": EVALUATION_MEDIA_TYPE},
            content=b"x" * (MAX_EVALUATION_RESPONSE_BYTES + 1),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].scoring_input is None
    assert result.transient_output_bytes == 0


@pytest.mark.asyncio
async def test_unsupported_tool_output_becomes_case_failure_not_run_exception() -> None:
    config, dataset, team, target = _inputs()
    case = dataset.cases[0]
    completion = ChatCompletionResponse.model_validate(
        {
            "id": "synthetic-tool-result",
            "object": "chat.completion",
            "created": 1,
            "model": "test-model",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": f"call-{index}",
                                "type": "function",
                                "function": {"name": "lookup", "arguments": "{}"},
                            }
                            for index in range(129)
                        ],
                    },
                    "finish_reason": "tool_calls",
                }
            ],
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
        }
    )

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(config, case, submitted, team, target)
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=completion,
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "provider"
    assert result.cases[0].record.receipt is not None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
async def test_runner_rejects_success_receipt_with_different_captured_prompt() -> None:
    config, dataset, team, target = _inputs()
    requested_prompt = PromptIdentity("expected-prompt", "v1")
    captured_prompt = PromptIdentity("different-prompt", "v1")
    config = replace(config, requested_prompt=requested_prompt)
    case = dataset.cases[0]

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        receipt = _receipt(config, case, submitted, team, target)
        receipt = replace(
            receipt,
            evidence=replace(receipt.evidence, resolved_prompt=captured_prompt),
        )
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert result.cases[0].record.outcome == "infrastructure_error"
    assert result.cases[0].record.failure_category == "policy"
    assert result.cases[0].record.receipt is None
    assert result.cases[0].scoring_input is None


@pytest.mark.asyncio
async def test_runner_cancellation_returns_ordered_partial_without_retrying() -> None:
    config, dataset, _, _ = _inputs(cases=2, concurrency=1)
    started = asyncio.Event()
    calls = 0

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        started.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    task = asyncio.create_task(runner.run())
    await started.wait()
    task.cancel()
    with pytest.raises(EvaluationRunCancelled) as cancellation:
        await task
    partial = cancellation.value.partial_result
    assert partial.status == "cancelled"
    assert [item.record.outcome for item in partial.cases] == ["cancelled", "not_executed"]
    assert calls == 1


@pytest.mark.asyncio
async def test_runner_preserves_dataset_order_when_http_completions_finish_out_of_order() -> None:
    config, dataset, team, target = _inputs(cases=2, concurrency=2)

    async def handler(request: httpx.Request) -> httpx.Response:
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        case = next(
            item
            for item in dataset.cases
            if item.request_copy().messages[0].content == submitted.messages[0].content
        )
        delay = {"prompt-1": 0.04, "prompt-2": 0.01}[submitted.messages[0].content]
        await asyncio.sleep(delay)
        receipt = _receipt(config, case, submitted, team, target)
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert [item.record.case_id for item in result.cases] == [
        "case-1",
        "case-2",
    ]
    assert all(item.record.outcome == "executed" for item in result.cases)


@pytest.mark.asyncio
async def test_runner_case_deadline_preserves_other_cases_and_cleans_owned_tasks() -> None:
    config, dataset, team, target = _inputs(cases=2, concurrency=1)
    config = replace(config, case_deadline_seconds=1, run_deadline_seconds=3)
    first_started = asyncio.Event()
    first_cleaned = asyncio.Event()
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        case = next(
            item
            for item in dataset.cases
            if item.request_copy().messages[0].content == submitted.messages[0].content
        )
        if case.case_id.value == "case-1":
            first_started.set()
            try:
                await asyncio.sleep(1.5)
                raise AssertionError("case deadline handler unexpectedly completed")
            finally:
                first_cleaned.set()
        receipt = _receipt(config, case, submitted, team, target)
        return httpx.Response(
            200,
            headers={
                "Content-Type": EVALUATION_MEDIA_TYPE,
                "X-Request-ID": receipt.evidence.request_id.value,
                "X-Trace-ID": receipt.evidence.trace_id.value,
            },
            content=encode_evaluation_envelope(
                completion=_completion(),
                error=None,
                receipt=receipt,
            ),
        )

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert first_started.is_set()
    assert first_cleaned.is_set()
    assert calls == 2
    assert [item.record.outcome for item in result.cases] == [
        "infrastructure_error",
        "executed",
    ]
    assert result.cases[0].record.failure_category == "timeout"
    assert result.cases[0].scoring_input is None
    assert result.cases[1].scoring_input is not None
    assert config.runner_retries == 0


@pytest.mark.asyncio
async def test_runner_run_deadline_preserves_partial_order_and_stops_new_cases() -> None:
    config, dataset, team, target = _inputs(cases=3, concurrency=1)
    config = replace(config, case_deadline_seconds=1, run_deadline_seconds=1)
    started: dict[str, asyncio.Event] = {
        "case-1": asyncio.Event(),
        "case-2": asyncio.Event(),
        "case-3": asyncio.Event(),
    }
    cleaned: dict[str, asyncio.Event] = {
        "case-1": asyncio.Event(),
        "case-2": asyncio.Event(),
        "case-3": asyncio.Event(),
    }
    calls = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        submitted = ChatCompletionRequest.model_validate_json(request.content)
        case = next(
            item
            for item in dataset.cases
            if item.request_copy().messages[0].content == submitted.messages[0].content
        )
        case_id = case.case_id.value
        if case_id == "case-1":
            receipt = _receipt(config, case, submitted, team, target)
            return httpx.Response(
                200,
                headers={
                    "Content-Type": EVALUATION_MEDIA_TYPE,
                    "X-Request-ID": receipt.evidence.request_id.value,
                    "X-Trace-ID": receipt.evidence.trace_id.value,
                },
                content=encode_evaluation_envelope(
                    completion=_completion(),
                    error=None,
                    receipt=receipt,
                ),
            )
        started[case_id].set()
        try:
            await asyncio.sleep(2)
        finally:
            cleaned[case_id].set()
        raise AssertionError("run deadline handler unexpectedly completed")

    runner = EvaluationRunner(
        config,
        dataset,
        gateway_origin="https://gateway.example",
        credential=_CREDENTIAL,
        transport=httpx.MockTransport(handler),
    )
    result = await runner.run()

    assert calls == 2
    assert result.status == "partial"
    assert [item.record.case_id for item in result.cases] == ["case-1", "case-2", "case-3"]
    assert [item.record.outcome for item in result.cases] == [
        "executed",
        "infrastructure_error",
        "not_executed",
    ]
    assert result.cases[1].record.failure_category == "timeout"
    assert cleaned["case-2"].is_set()
    assert not started["case-3"].is_set()
