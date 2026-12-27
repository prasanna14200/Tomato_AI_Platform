"""Bounded authenticated HTTP execution for deterministic evaluation cases.

Scoring inputs are returned only in memory to the caller and are never logged
or persisted by this module. They remain available only while retained by the
returned result; callers must discard that result after the transient scoring
phase. Closing the runner-owned HTTP client ends transport ownership.
"""

from __future__ import annotations

import asyncio
import ipaddress
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import SecretStr

from services.evaluation.contracts import (
    EvaluationCase,
    EvaluationDataset,
    EvaluationRunConfig,
    RunId,
)
from services.evaluation.errors import EvaluationContractError
from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.errors import AuthenticationError
from services.gateway.auth.keys import validate_credential
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.observability.attempts import ActualAttemptEvidence
from services.gateway.observability.correlation import RequestId, TraceId

from .receipts import (
    EVALUATION_MEDIA_TYPE,
    MAX_EVALUATION_RESPONSE_BYTES,
    MAX_RUN_TRANSIENT_OUTPUT_BYTES,
    EvaluationCaseExecution,
    EvaluationExecutionReceipt,
    EvaluationExecutionRecord,
    EvaluationReceiptError,
    EvaluationRequestMetadata,
    EvaluationRunResult,
    EvaluationScoringInput,
    EvaluationToolCallInput,
    canonical_request_digest,
    decode_evaluation_envelope,
    encode_request_metadata,
)

_EVALUATION_HEADER = "X-Tomato-Evaluation"
_AUTHORIZATION_HEADER = "Authorization"
_MAX_REQUEST_BYTES = 65_536


class EvaluationRunnerError(ValueError):
    """Sanitized runner configuration or receipt validation failure."""

    def __init__(self, reason: str = "invalid_runner") -> None:
        if reason not in {
            "invalid_runner",
            "invalid_origin",
            "invalid_credential",
            "receipt_mismatch",
            "invalid_response",
        }:
            reason = "invalid_runner"
        self.reason = reason
        super().__init__("Evaluation runner configuration or response is invalid.")


class EvaluationRunCancelled(asyncio.CancelledError):
    """Cancellation with a bounded, ordered in-memory partial result."""

    def __init__(self, partial_result: EvaluationRunResult) -> None:
        super().__init__("Evaluation run was cancelled.")
        self.partial_result = partial_result


class EvaluationGatewayStatusError(RuntimeError):
    def __init__(self, category: Literal["policy", "transport"]) -> None:
        self.category = category
        super().__init__("Gateway rejected the evaluation request.")


def _validated_origin(origin: str, *, allow_insecure_local_origin: bool) -> str:
    if type(origin) is not str or len(origin) > 2048:
        raise EvaluationRunnerError("invalid_origin")
    try:
        parsed = urlsplit(origin)
        if (
            "?" in origin
            or "#" in origin
            or parsed.scheme not in {"https", "http"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in {"", "/"}
            or parsed.query
            or parsed.fragment
            or parsed.port is not None
            and not 1 <= parsed.port <= 65535
        ):
            raise EvaluationRunnerError("invalid_origin")
        host = parsed.hostname
        if parsed.scheme == "http":
            try:
                loopback = ipaddress.ip_address(host).is_loopback
            except ValueError:
                loopback = False
            if not allow_insecure_local_origin or not loopback:
                raise EvaluationRunnerError("invalid_origin")
        authority = parsed.netloc
        if not authority or any(character in authority for character in "\r\n\t \\"):
            raise EvaluationRunnerError("invalid_origin")
        return f"{parsed.scheme}://{authority}".rstrip("/")
    except EvaluationRunnerError:
        raise
    except (ValueError, UnicodeError):
        raise EvaluationRunnerError("invalid_origin") from None


def _request_body(request: ChatCompletionRequest) -> bytes:
    try:
        payload = request.model_dump(mode="json", by_alias=True, exclude_unset=True)
        raw = httpx.Request("POST", "https://gateway.invalid", json=payload).read()
    except (TypeError, ValueError, UnicodeError):
        raise EvaluationRunnerError("invalid_runner") from None
    if len(raw) > _MAX_REQUEST_BYTES:
        raise EvaluationRunnerError("invalid_runner")
    return raw


def _validate_credential(credential: SecretStr) -> None:
    if not isinstance(credential, SecretStr):
        raise EvaluationRunnerError("invalid_credential")
    try:
        validate_credential(credential.get_secret_value())
    except AuthenticationError:
        raise EvaluationRunnerError("invalid_credential") from None


def _validate_receipt_binding(
    receipt: EvaluationExecutionReceipt,
    *,
    run_id: RunId,
    case_id: str,
    team_id: str,
    submitted_request: ChatCompletionRequest,
    cache_mode: str,
    requested_target: ResolvedTarget | None,
    requested_prompt: PromptIdentity | None,
    request_id_header: list[str],
    trace_id_header: list[str],
) -> None:
    if (
        receipt.run_id != run_id
        or receipt.case_id != case_id
        or receipt.team_id != team_id
        or receipt.submitted_request_digest != canonical_request_digest(submitted_request)
        or receipt.requested_target != requested_target
        or receipt.requested_prompt != requested_prompt
        or receipt.cache_mode != cache_mode
        or receipt.evidence.request_id is None
        or receipt.evidence.trace_id is None
        or type(receipt.evidence.request_id) is not RequestId
        or type(receipt.evidence.trace_id) is not TraceId
        or request_id_header != [receipt.evidence.request_id.value]
        or trace_id_header != [receipt.evidence.trace_id.value]
    ):
        raise EvaluationRunnerError("receipt_mismatch")
    attempts = receipt.evidence.attempts
    if attempts is not None and any(
        type(item) is not ActualAttemptEvidence
        or item.team_id != team_id
        or item.request_id != receipt.evidence.request_id
        or item.trace_id != receipt.evidence.trace_id
        for item in attempts
    ):
        raise EvaluationRunnerError("receipt_mismatch")
    successful = receipt.evidence.actual_successful_target
    if successful is not None:
        if requested_target is not None and successful != requested_target:
            raise EvaluationRunnerError("receipt_mismatch")
        if requested_target is None and submitted_request.model != "auto":
            if successful.model != submitted_request.model:
                raise EvaluationRunnerError("receipt_mismatch")
    captured = receipt.evidence.captured_revision
    if (captured is None) != (receipt.evidence.captured_digest is None):
        raise EvaluationRunnerError("receipt_mismatch")
    if cache_mode == "evaluation_bypass":
        if (
            receipt.evidence.cache_outcome != "bypass"
            or receipt.cache_population_outcome != "bypass"
        ):
            raise EvaluationRunnerError("receipt_mismatch")
    if receipt.evidence.cache_outcome == "hit" and (
        attempts not in (None, ())
        or receipt.successful_attempt_id is not None
        or receipt.usage_provenance not in {"cache_response", "unknown"}
    ):
        raise EvaluationRunnerError("receipt_mismatch")


def _scoring_input(response: ChatCompletionResponse) -> EvaluationScoringInput:
    if len(response.choices) != 1:
        raise EvaluationReceiptError("invalid_response")
    choice = response.choices[0]
    message = choice.message
    tool_calls = tuple(
        EvaluationToolCallInput(call.function.name, call.function.arguments)
        for call in (message.tool_calls or ())
    )
    content = message.content
    if (
        content is not None
        and len(content.encode("utf-8", errors="strict")) > MAX_EVALUATION_RESPONSE_BYTES
    ):
        raise EvaluationReceiptError("response_too_large")
    try:
        return EvaluationScoringInput(content, tool_calls or None)
    except EvaluationContractError:
        raise EvaluationReceiptError("invalid_response") from None


def _failure_category(status_code: int, error: object) -> str:
    code = ""
    if type(error) is dict and type(error.get("error")) is dict:
        value = error["error"].get("code")
        if type(value) is str:
            code = value
    if "accounting" in code or "budget" in code:
        return "accounting"
    if (
        status_code in {400, 401, 403, 404, 409, 422, 429}
        or code.startswith("evaluation_")
        or code in {"execution_forbidden", "blocked_topic", "pii_rejected"}
    ):
        return "policy"
    if status_code in {502, 503, 504}:
        return "provider"
    return "transport"


def _error_record(
    run_id: RunId,
    case: EvaluationCase,
    *,
    category: Literal[
        "transport", "timeout", "provider", "policy", "accounting", "cancelled", "not_executed"
    ],
    receipt: EvaluationExecutionReceipt | None = None,
) -> EvaluationCaseExecution:
    return EvaluationCaseExecution(
        EvaluationExecutionRecord(
            run_id,
            case.case_id.value,
            "infrastructure_error",
            receipt,
            category,
        )
    )


@dataclass(slots=True, repr=False)
class EvaluationGatewayClient:
    """Owned HTTPX client pinned to one trusted gateway origin."""

    origin: str
    credential: SecretStr = field(repr=False)
    allow_insecure_local_origin: bool = False
    transport: httpx.AsyncBaseTransport | None = field(default=None, repr=False)
    _client: httpx.AsyncClient = field(init=False, repr=False)
    _closed: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if type(self.allow_insecure_local_origin) is not bool:
            raise EvaluationRunnerError("invalid_origin")
        _validate_credential(self.credential)
        self.origin = _validated_origin(
            self.origin,
            allow_insecure_local_origin=self.allow_insecure_local_origin,
        )
        if self.transport is not None and not isinstance(self.transport, httpx.AsyncBaseTransport):
            raise EvaluationRunnerError("invalid_runner")
        self._client = httpx.AsyncClient(
            base_url=self.origin,
            timeout=httpx.Timeout(60.0, connect=5.0),
            follow_redirects=False,
            trust_env=False,
            headers={"Accept-Encoding": "identity"},
            transport=self.transport,
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=2),
        )

    async def aclose(self) -> None:
        if not self._closed:
            self._closed = True
            await self._client.aclose()

    async def execute(
        self,
        case: EvaluationCase,
        *,
        config: EvaluationRunConfig,
        request: ChatCompletionRequest,
        request_body: bytes,
    ) -> tuple[EvaluationExecutionReceipt, ChatCompletionResponse | dict[str, object], int]:
        metadata = EvaluationRequestMetadata(
            config.run_id,
            case.case_id.value,
            config.cache_mode,
            config.requested_target,
            config.requested_prompt,
        )
        metadata_header = encode_request_metadata(metadata).decode("utf-8", errors="strict")
        authorization = f"Bearer {self.credential.get_secret_value()}"
        headers = [
            (_AUTHORIZATION_HEADER, authorization),
            (_EVALUATION_HEADER, metadata_header),
            ("Content-Type", "application/json"),
        ]
        async with self._client.stream(
            "POST",
            "/v1/chat/completions",
            content=request_body,
            headers=headers,
            follow_redirects=False,
        ) as response:
            content_types = response.headers.get_list("content-type")
            if len(content_types) != 1 or content_types[0].strip().lower() != EVALUATION_MEDIA_TYPE:
                if response.status_code in {401, 403}:
                    raise EvaluationGatewayStatusError("policy")
                raise EvaluationRunnerError("invalid_response")
            encodings = response.headers.get_list("content-encoding")
            if len(encodings) > 1 or (encodings and encodings[0].lower() != "identity"):
                raise EvaluationRunnerError("invalid_response")
            body = bytearray()
            if response.is_stream_consumed:
                if len(response.content) > MAX_EVALUATION_RESPONSE_BYTES:
                    raise EvaluationReceiptError("response_too_large")
                body.extend(response.content)
            else:
                async for chunk in response.aiter_raw():
                    if len(body) + len(chunk) > MAX_EVALUATION_RESPONSE_BYTES:
                        raise EvaluationReceiptError("response_too_large")
                    body.extend(chunk)
            completion, error, receipt = decode_evaluation_envelope(bytes(body))
            _validate_receipt_binding(
                receipt,
                run_id=config.run_id,
                case_id=case.case_id.value,
                team_id=config.team.team_id,
                submitted_request=request,
                cache_mode=config.cache_mode,
                requested_target=config.requested_target,
                requested_prompt=config.requested_prompt,
                request_id_header=response.headers.get_list("x-request-id"),
                trace_id_header=response.headers.get_list("x-trace-id"),
            )
            if response.status_code == 200 and completion is not None and error is None:
                if (
                    receipt.evidence.captured_revision is None
                    or receipt.evidence.captured_digest is None
                ):
                    raise EvaluationRunnerError("receipt_mismatch")
                attempts = receipt.evidence.attempts
                cache_hit = receipt.evidence.cache_outcome == "hit"
                if (
                    attempts is None
                    or (cache_hit and (attempts != () or receipt.successful_attempt_id is not None))
                    or (
                        not cache_hit
                        and (
                            not attempts
                            or receipt.successful_attempt_id is None
                            or receipt.evidence.actual_successful_target is None
                        )
                    )
                ):
                    raise EvaluationRunnerError("receipt_mismatch")
                successful_target = receipt.evidence.actual_successful_target
                if (
                    successful_target is not None and completion.model != successful_target.model
                ) or (
                    config.requested_target is not None
                    and completion.model != config.requested_target.model
                ):
                    raise EvaluationRunnerError("receipt_mismatch")
                if (
                    config.requested_prompt is not None
                    and receipt.evidence.resolved_prompt != config.requested_prompt
                ):
                    raise EvaluationRunnerError("receipt_mismatch")
                return receipt, completion, response.status_code
            if not 400 <= response.status_code <= 599 or completion is not None or error is None:
                raise EvaluationRunnerError("invalid_response")
            return receipt, error, response.status_code

    async def __aenter__(self) -> EvaluationGatewayClient:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"EvaluationGatewayClient(origin={self.origin!r}, credential_redacted=True)"


class EvaluationRunner:
    """Run cases with bounded workers, deadlines, and transient output memory."""

    def __init__(
        self,
        config: EvaluationRunConfig,
        dataset: EvaluationDataset,
        *,
        gateway_origin: str,
        credential: SecretStr,
        allow_insecure_local_origin: bool = False,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if type(config) is not EvaluationRunConfig or type(dataset) is not EvaluationDataset:
            raise EvaluationRunnerError
        config.__post_init__()
        if (
            config.dataset_id != dataset.dataset_id
            or config.dataset_version != dataset.version
            or config.dataset_digest != dataset.digest
        ):
            raise EvaluationRunnerError
        if type(allow_insecure_local_origin) is not bool:
            raise EvaluationRunnerError("invalid_origin")
        self.config = config
        self.dataset = dataset
        self._origin = _validated_origin(
            gateway_origin,
            allow_insecure_local_origin=allow_insecure_local_origin,
        )
        _validate_credential(credential)
        self._credential = credential
        self._allow_insecure_local_origin = allow_insecure_local_origin
        self._transport = transport

    async def run(self) -> EvaluationRunResult:
        client = EvaluationGatewayClient(
            self._origin,
            self._credential,
            allow_insecure_local_origin=self._allow_insecure_local_origin,
            transport=self._transport,
        )
        results: list[EvaluationCaseExecution | None] = [None] * len(self.dataset.cases)
        active: set[int] = set()
        lock = asyncio.Lock()
        next_case = 0
        reserved_bytes = 0
        used_bytes = 0
        run_deadline = asyncio.get_running_loop().time() + self.config.run_deadline_seconds
        request_data: list[tuple[ChatCompletionRequest, bytes]] = []
        for case in self.dataset.cases:
            request = case.request_copy()
            request_data.append((request, _request_body(request)))

        async def worker() -> None:
            nonlocal next_case, reserved_bytes, used_bytes
            while True:
                async with lock:
                    if next_case >= len(self.dataset.cases):
                        return
                    if asyncio.get_running_loop().time() >= run_deadline:
                        return
                    if (
                        used_bytes + reserved_bytes + MAX_EVALUATION_RESPONSE_BYTES
                        > MAX_RUN_TRANSIENT_OUTPUT_BYTES
                    ):
                        return
                    index = next_case
                    next_case += 1
                    reserved_bytes += MAX_EVALUATION_RESPONSE_BYTES
                    active.add(index)
                    reservation_held = True
                case = self.dataset.cases[index]
                request, request_body = request_data[index]
                remaining = max(0.001, run_deadline - asyncio.get_running_loop().time())
                timeout = min(float(self.config.case_deadline_seconds), remaining)
                try:
                    receipt, payload, status_code = await asyncio.wait_for(
                        client.execute(
                            case,
                            config=self.config,
                            request=request,
                            request_body=request_body,
                        ),
                        timeout=timeout,
                    )
                    if status_code == 200 and isinstance(payload, ChatCompletionResponse):
                        try:
                            output = _scoring_input(payload)
                        except EvaluationReceiptError:
                            results[index] = _error_record(
                                self.config.run_id,
                                case,
                                category="provider",
                                receipt=receipt,
                            )
                        else:
                            output_size = output.transient_size()
                            async with lock:
                                reserved_bytes -= MAX_EVALUATION_RESPONSE_BYTES
                                reservation_held = False
                                used_bytes += output_size
                            results[index] = EvaluationCaseExecution(
                                EvaluationExecutionRecord(
                                    self.config.run_id,
                                    case.case_id.value,
                                    "executed",
                                    receipt,
                                ),
                                output,
                            )
                    else:
                        results[index] = _error_record(
                            self.config.run_id,
                            case,
                            category=_failure_category(status_code, payload),
                            receipt=receipt,
                        )
                except TimeoutError:
                    results[index] = _error_record(self.config.run_id, case, category="timeout")
                except EvaluationRunnerError as exc:
                    results[index] = _error_record(
                        self.config.run_id,
                        case,
                        category="policy" if exc.reason == "receipt_mismatch" else "provider",
                    )
                except EvaluationReceiptError:
                    results[index] = _error_record(
                        self.config.run_id,
                        case,
                        category="provider",
                    )
                except EvaluationGatewayStatusError as exc:
                    results[index] = _error_record(self.config.run_id, case, category=exc.category)
                except httpx.TimeoutException:
                    results[index] = _error_record(self.config.run_id, case, category="timeout")
                except httpx.TransportError:
                    results[index] = _error_record(self.config.run_id, case, category="transport")
                finally:
                    async with lock:
                        if index in active:
                            active.remove(index)
                            if reservation_held:
                                reserved_bytes -= MAX_EVALUATION_RESPONSE_BYTES

        workers = [
            asyncio.create_task(worker(), name=f"evaluation-worker-{index}")
            for index in range(self.config.concurrency)
        ]
        cancelled = False
        timed_out = False
        cancelled_indices: set[int] = set()
        timed_out_indices: set[int] = set()
        try:
            remaining = max(0.001, run_deadline - asyncio.get_running_loop().time())
            done, pending = await asyncio.wait(workers, timeout=remaining)
            if pending:
                timed_out = True
                timed_out_indices = set(active)
                for task in pending:
                    task.cancel()
                worker_results = await asyncio.gather(*workers, return_exceptions=True)
                failure = next(
                    (result for result in worker_results if isinstance(result, Exception)),
                    None,
                )
                if failure is not None:
                    raise failure
            else:
                await asyncio.gather(*done)
        except asyncio.CancelledError:
            cancelled = True
            cancelled_indices = set(active)
            for task in workers:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
        finally:
            for task in workers:
                if not task.done():
                    task.cancel()
            if any(not task.done() for task in workers):
                await asyncio.gather(*workers, return_exceptions=True)
            await client.aclose()

        for index in timed_out_indices:
            if results[index] is None:
                results[index] = _error_record(
                    self.config.run_id,
                    self.dataset.cases[index],
                    category="timeout",
                )
        for index in cancelled_indices:
            if results[index] is None:
                results[index] = EvaluationCaseExecution(
                    EvaluationExecutionRecord(
                        self.config.run_id,
                        self.dataset.cases[index].case_id.value,
                        "cancelled",
                        failure_category="cancelled",
                    )
                )
        active.clear()
        for index, result in enumerate(results):
            if result is None:
                case = self.dataset.cases[index]
                results[index] = EvaluationCaseExecution(
                    EvaluationExecutionRecord(
                        self.config.run_id,
                        case.case_id.value,
                        "not_executed",
                        failure_category="not_executed",
                    )
                )

        final_cases = tuple(item for item in results if item is not None)
        if len(final_cases) != len(self.dataset.cases):
            raise EvaluationRunnerError("invalid_response")
        status = (
            "cancelled"
            if cancelled
            else "partial"
            if timed_out or any(item.record.outcome == "not_executed" for item in final_cases)
            else "completed"
        )
        run_result = EvaluationRunResult(
            self.config.run_id,
            self.dataset.dataset_id.value,
            self.dataset.version.value,
            self.dataset.digest,
            status,
            final_cases,
            used_bytes,
        )
        if cancelled:
            raise EvaluationRunCancelled(run_result)
        return run_result

    def __repr__(self) -> str:
        return (
            "EvaluationRunner("
            f"case_count={len(self.dataset.cases)}, "
            f"concurrency={self.config.concurrency}, credential_redacted=True)"
        )
