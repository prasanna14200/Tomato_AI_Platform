"""Safe OpenAI-shaped HTTP errors for gateway endpoints."""

import math

from fastapi import FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from services.evaluation.receipts import (
    EvaluationAuthorizationError,
    evaluation_error_response,
)
from services.gateway.accounting.rate_limit import (
    RateLimitDeniedError,
    RateLimitUnavailableError,
)
from services.gateway.api.chaos import ChaosAuthorizationError
from services.gateway.api.schemas import ErrorDetail, ErrorResponse
from services.gateway.chat.control_plane import ControlPlaneRequestError
from services.gateway.chat.errors import (
    ChatConfigurationError,
    ChatRequestError,
    GuardrailBlockedInputError,
    GuardrailPolicyFailureError,
    InputPIIRejectedError,
    OutputPIIRejectedError,
    StreamingProtectionUnsupportedError,
)
from services.gateway.providers.errors import (
    ProviderAuthenticationError,
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from services.gateway.routing.chaos import ChaosDirectiveError
from services.gateway.routing.executor import (
    ExecutionAccountingError,
    ExecutionAuthorizationError,
    ExecutionCleanupError,
    ExecutionDeadlineError,
    ExecutionInsufficientBudgetError,
    ExecutionUnavailableError,
)


def _error(
    status: int,
    *,
    message: str,
    type_: str,
    code: str,
    headers: dict[str, str] | None = None,
    request: Request | None = None,
) -> Response:
    if request is not None:
        evaluation_response = evaluation_error_response(
            request,
            status_code=status,
            message=message,
            type_=type_,
            code=code,
        )
        if evaluation_response is not None:
            return evaluation_response
    envelope = ErrorResponse(error=ErrorDetail(message=message, type=type_, code=code))
    return JSONResponse(
        status_code=status,
        content=envelope.model_dump(mode="json", by_alias=True),
        headers=headers,
    )


async def chat_request_error_handler(request: Request, _exc: ChatRequestError) -> Response:
    return _error(
        400,
        message="Streaming is not implemented at this endpoint yet.",
        type_="invalid_request_error",
        code="streaming_not_implemented",
        request=request,
    )


async def guardrail_blocked_input_handler(
    request: Request, _exc: GuardrailBlockedInputError
) -> Response:
    return _error(
        400,
        message="The request was blocked by trusted guardrail policy.",
        type_="invalid_request_error",
        code="blocked_topic",
        request=request,
    )


async def guardrail_policy_failure_handler(
    request: Request, _exc: GuardrailPolicyFailureError
) -> Response:
    return _error(
        503,
        message="Required guardrail policy is unavailable.",
        type_="service_unavailable",
        code="guardrail_unavailable",
        request=request,
    )


async def input_pii_rejected_handler(request: Request, _exc: InputPIIRejectedError) -> Response:
    return _error(
        400,
        message="The request was rejected because it contains protected input.",
        type_="invalid_request_error",
        code="pii_rejected",
        request=request,
    )


async def output_pii_rejected_handler(request: Request, _exc: OutputPIIRejectedError) -> Response:
    return _error(
        502,
        message="The provider response was rejected by trusted output protection.",
        type_="provider_error",
        code="output_rejected",
        request=request,
    )


async def streaming_protection_unsupported_handler(
    request: Request, _exc: StreamingProtectionUnsupportedError
) -> Response:
    return _error(
        400,
        message="Streaming is incompatible with required output protection.",
        type_="invalid_request_error",
        code="streaming_protection_unsupported",
        request=request,
    )


async def chat_configuration_error_handler(
    request: Request, _exc: ChatConfigurationError
) -> Response:
    return _error(
        503,
        message="Chat service configuration unavailable.",
        type_="service_unavailable",
        code="chat_unavailable",
        request=request,
    )


async def provider_error_handler(request: Request, exc: ProviderError) -> Response:
    if isinstance(exc, ProviderCapabilityError):
        status, type_ = 400, "invalid_request_error"
    elif isinstance(exc, ProviderRateLimitError):
        status, type_ = 429, "rate_limit_error"
    elif isinstance(exc, ProviderTimeoutError):
        status, type_ = 504, "provider_error"
    elif isinstance(
        exc,
        (
            ProviderConnectionError,
            ProviderServerError,
            ProviderAuthenticationError,
            ProviderProtocolError,
            ProviderInvalidRequestError,
        ),
    ):
        # A provider 4xx can reflect a provider-specific mismatch, so it is not
        # labeled caller-correctable without stronger evidence.
        status, type_ = 502, "provider_error"
    else:
        status, type_ = 502, "provider_error"
    headers = None
    delay = exc.retry_after_seconds
    if status == 429 and delay is not None and math.isfinite(delay) and 0 <= delay <= 3600:
        headers = {"Retry-After": str(math.ceil(delay))}
    return _error(
        status,
        message=exc.safe_message,
        type_=type_,
        code=exc.code,
        headers=headers,
        request=request,
    )


async def chat_validation_error_handler(request: Request, exc: RequestValidationError) -> Response:
    if request.method != "POST" or request.url.path not in (
        "/v1/chat/completions",
        "/api/eval/team",
    ):
        return await request_validation_exception_handler(request, exc)
    return _error(
        400,
        message=(
            "Invalid evaluation team request."
            if request.url.path == "/api/eval/team"
            else "Invalid chat completion request."
        ),
        type_="invalid_request_error",
        code="invalid_request",
        request=request,
    )


async def control_plane_request_error_handler(
    request: Request, _exc: ControlPlaneRequestError
) -> Response:
    return _error(
        400,
        message="Invalid chat completion request.",
        type_="invalid_request_error",
        code="invalid_request",
        request=request,
    )


async def unexpected_error_handler(request: Request, _exc: Exception) -> Response:
    return _error(
        500,
        message="Internal server error.",
        type_="server_error",
        code="internal_error",
        request=request,
    )


async def chaos_directive_error_handler(request: Request, _exc: ChaosDirectiveError) -> Response:
    return _error(
        400,
        message="Invalid chaos directive.",
        type_="invalid_request_error",
        code="invalid_chaos",
        request=request,
    )


async def chaos_authorization_error_handler(
    request: Request, _exc: ChaosAuthorizationError
) -> Response:
    return _error(
        403,
        message="Chaos injection is unavailable.",
        type_="permission_error",
        code="chaos_forbidden",
        request=request,
    )


async def rate_limit_denied_error_handler(request: Request, exc: RateLimitDeniedError) -> Response:
    return _error(
        429,
        message="Per-key request limit exceeded.",
        type_="rate_limit_error",
        code="rpm_exceeded",
        headers={"Retry-After": str(exc.retry_after_seconds)},
        request=request,
    )


async def rate_limit_unavailable_error_handler(
    request: Request, _exc: RateLimitUnavailableError
) -> Response:
    return _error(
        503,
        message="Request accounting unavailable.",
        type_="service_unavailable",
        code="accounting_unavailable",
        request=request,
    )


async def execution_error_handler(request: Request, exc: Exception) -> Response:
    if isinstance(exc, ExecutionInsufficientBudgetError):
        return _error(
            402,
            message="The team budget is exhausted; no provider request was executed.",
            type_="payment_required",
            code="budget_exceeded",
            request=request,
        )
    if isinstance(exc, ExecutionAccountingError):
        return _error(
            503,
            message="Provider attempt accounting unavailable.",
            type_="service_unavailable",
            code="accounting_unavailable",
            request=request,
        )
    if isinstance(exc, ExecutionAuthorizationError):
        return _error(
            403,
            message="Provider attempt was not authorized.",
            type_="permission_error",
            code="execution_forbidden",
            request=request,
        )
    if isinstance(exc, ExecutionDeadlineError):
        return _error(
            504,
            message="Overall execution deadline expired.",
            type_="provider_error",
            code="execution_deadline",
            request=request,
        )
    if isinstance(exc, ExecutionCleanupError):
        return _error(
            503,
            message="Provider cleanup unavailable.",
            type_="service_unavailable",
            code="execution_cleanup",
            request=request,
        )
    return _error(
        503,
        message="No eligible provider is available.",
        type_="service_unavailable",
        code="no_eligible_provider",
        request=request,
    )


async def evaluation_authorization_error_handler(
    request: Request, _exc: EvaluationAuthorizationError
) -> Response:
    return _error(
        403,
        message="Evaluation execution is unavailable.",
        type_="permission_error",
        code="evaluation_forbidden",
        request=request,
    )


def install_chat_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(
        EvaluationAuthorizationError,
        evaluation_authorization_error_handler,
    )
    app.add_exception_handler(
        ControlPlaneRequestError,
        control_plane_request_error_handler,
    )
    app.add_exception_handler(ChatRequestError, chat_request_error_handler)
    app.add_exception_handler(
        GuardrailBlockedInputError,
        guardrail_blocked_input_handler,
    )
    app.add_exception_handler(
        GuardrailPolicyFailureError,
        guardrail_policy_failure_handler,
    )
    app.add_exception_handler(InputPIIRejectedError, input_pii_rejected_handler)
    app.add_exception_handler(OutputPIIRejectedError, output_pii_rejected_handler)
    app.add_exception_handler(
        StreamingProtectionUnsupportedError,
        streaming_protection_unsupported_handler,
    )
    app.add_exception_handler(ChatConfigurationError, chat_configuration_error_handler)
    app.add_exception_handler(ProviderError, provider_error_handler)
    app.add_exception_handler(ChaosDirectiveError, chaos_directive_error_handler)
    app.add_exception_handler(ChaosAuthorizationError, chaos_authorization_error_handler)
    app.add_exception_handler(RateLimitDeniedError, rate_limit_denied_error_handler)
    app.add_exception_handler(RateLimitUnavailableError, rate_limit_unavailable_error_handler)
    for error_type in (
        ExecutionAccountingError,
        ExecutionInsufficientBudgetError,
        ExecutionAuthorizationError,
        ExecutionDeadlineError,
        ExecutionCleanupError,
        ExecutionUnavailableError,
    ):
        app.add_exception_handler(error_type, execution_error_handler)
    app.add_exception_handler(RequestValidationError, chat_validation_error_handler)
    app.add_exception_handler(Exception, unexpected_error_handler)
