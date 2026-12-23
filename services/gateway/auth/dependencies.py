"""Reusable FastAPI bearer-key dependency and OpenAI-shaped error handler."""

from typing import Annotated

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from services.gateway.api.schemas import ErrorDetail, ErrorResponse

from .errors import AuthenticationError, AuthenticationUnavailableError
from .keys import validate_credential
from .models import AuthenticatedTeam
from .service import AuthService


class AuthHTTPError(Exception):
    def __init__(self, status_code: int) -> None:
        if status_code not in (401, 503):
            raise ValueError("unsupported authentication HTTP status")
        self.status_code = status_code


async def auth_http_error_handler(_request: Request, exc: AuthHTTPError) -> JSONResponse:
    if exc.status_code == 401:
        error = ErrorDetail(
            message="Invalid API key.", type="authentication_error", code="invalid_api_key"
        )
        headers = {"WWW-Authenticate": "Bearer"}
    else:
        error = ErrorDetail(
            message="Authentication service unavailable.",
            type="service_unavailable",
            code="authentication_unavailable",
        )
        headers = {}
    envelope = ErrorResponse(error=error)
    return JSONResponse(
        status_code=exc.status_code,
        content=envelope.model_dump(mode="json", exclude_none=True),
        headers=headers,
    )


def install_auth_error_handler(app: FastAPI) -> None:
    """Install before adding protected routes to preserve the exact error envelope."""
    app.add_exception_handler(AuthHTTPError, auth_http_error_handler)


def get_auth_service(request: Request) -> AuthService:
    service = getattr(request.app.state, "auth_service", None)
    if not isinstance(service, AuthService):
        raise AuthHTTPError(503)
    return service


async def get_authenticated_team(
    request: Request, service: Annotated[AuthService, Depends(get_auth_service)]
) -> AuthenticatedTeam:
    """Read exactly one Bearer header, then trust only server-side repository identity."""
    headers = request.headers.getlist("authorization")
    if len(headers) != 1:
        raise AuthHTTPError(401)
    parts = headers[0].strip().split(" ")
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        raise AuthHTTPError(401)
    try:
        validate_credential(parts[1])
        return await service.authenticate(parts[1])
    except AuthenticationError:
        raise AuthHTTPError(401) from None
    except AuthenticationUnavailableError:
        raise AuthHTTPError(503) from None
    except Exception:
        raise AuthHTTPError(503) from None
