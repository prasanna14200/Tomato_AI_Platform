"""Safe OpenAI-shaped HTTP errors for gateway endpoints."""

import math

from fastapi import FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from services.gateway.api.schemas import ErrorDetail, ErrorResponse
from services.gateway.chat.errors import ChatConfigurationError, ChatRequestError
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


def _error(
    status: int, *, message: str, type_: str, code: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    envelope = ErrorResponse(error=ErrorDetail(message=message, type=type_, code=code))
    return JSONResponse(
        status_code=status,
        content=envelope.model_dump(mode="json", by_alias=True),
        headers=headers,
    )


async def chat_request_error_handler(_request: Request, _exc: ChatRequestError) -> JSONResponse:
    return _error(
        400,
        message="Streaming is not implemented at this endpoint yet.",
        type_="invalid_request_error",
        code="streaming_not_implemented",
    )


async def chat_configuration_error_handler(
    _request: Request, _exc: ChatConfigurationError
) -> JSONResponse:
    return _error(
        503,
        message="Chat service configuration unavailable.",
        type_="service_unavailable",
        code="chat_unavailable",
    )


async def provider_error_handler(_request: Request, exc: ProviderError) -> JSONResponse:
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
    return _error(status, message=exc.safe_message, type_=type_, code=exc.code, headers=headers)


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
    )


async def unexpected_error_handler(_request: Request, _exc: Exception) -> JSONResponse:
    return _error(
        500,
        message="Internal server error.",
        type_="server_error",
        code="internal_error",
    )


def install_chat_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ChatRequestError, chat_request_error_handler)
    app.add_exception_handler(ChatConfigurationError, chat_configuration_error_handler)
    app.add_exception_handler(ProviderError, provider_error_handler)
    app.add_exception_handler(RequestValidationError, chat_validation_error_handler)
    app.add_exception_handler(Exception, unexpected_error_handler)
