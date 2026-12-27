"""Reusable FastAPI bearer-key dependency and OpenAI-shaped error handler."""

from typing import Annotated

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from services.gateway.api.schemas import ErrorDetail, ErrorResponse
from services.gateway.observability.correlation import (
    CORRELATION_REQUIRED_KEY,
    CORRELATION_STATE_KEY,
    CorrelationError,
    bind_authenticated_team,
    current_correlation,
)
from services.gateway.observability.events import AuthenticationEvent
from services.gateway.observability.submission import submit_request_event

from .errors import AuthenticationError, AuthenticationUnavailableError
from .keys import validate_credential
from .models import AuthenticatedTeam
from .service import AuthService


class AuthHTTPError(Exception):
    def __init__(self, status_code: int) -> None:
        if status_code not in (401, 503):
            raise ValueError("unsupported authentication HTTP status")
        self.status_code = status_code


async def auth_http_error_handler(request: Request, exc: AuthHTTPError) -> JSONResponse:
    submit_request_event(
        request.scope,
        AuthenticationEvent,
        outcome="failed" if exc.status_code == 401 else "unavailable",
    )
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
        team = await service.authenticate(parts[1])
        state = request.scope.get("state")
        if CORRELATION_REQUIRED_KEY in request.scope:
            if request.scope[CORRELATION_REQUIRED_KEY] is not True:
                raise CorrelationError
            bind_authenticated_team(request.scope, team)
        elif current_correlation() is not None or (
            isinstance(state, dict) and CORRELATION_STATE_KEY in state
        ):
            bind_authenticated_team(request.scope, team)
        submit_request_event(request.scope, AuthenticationEvent, outcome="succeeded")
        return team
    except AuthenticationError:
        raise AuthHTTPError(401) from None
    except AuthenticationUnavailableError:
        raise AuthHTTPError(503) from None
    except CorrelationError:
        raise
    except Exception:
        raise AuthHTTPError(503) from None
