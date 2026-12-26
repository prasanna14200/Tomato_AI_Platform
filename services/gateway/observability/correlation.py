"""Server-owned request correlation, independent of authorization and telemetry."""

import re
from contextvars import ContextVar, Token
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from services.gateway.auth.models import AuthenticatedTeam

_UUID4_HEX = re.compile(r"[0-9a-f]{32}\Z")
CORRELATION_STATE_KEY = "_tomato_correlation"
CORRELATION_REQUIRED_KEY = "_tomato_correlation_required"
_OWNER_TOKEN_KEY = "_tomato_correlation_owner_token"


class CorrelationError(ValueError):
    """Fixed diagnostic for invalid internal correlation state."""

    def __init__(self) -> None:
        super().__init__("invalid request correlation")


def _validate_uuid4(value: Any) -> None:
    if (
        type(value) is not str
        or _UUID4_HEX.fullmatch(value) is None
        or UUID(hex=value).version != 4
    ):
        raise CorrelationError


@dataclass(frozen=True, slots=True)
class RequestId:
    value: str

    def __post_init__(self) -> None:
        _validate_uuid4(self.value)

    @classmethod
    def new(cls) -> "RequestId":
        return cls(uuid4().hex)


@dataclass(frozen=True, slots=True)
class TraceId:
    value: str

    def __post_init__(self) -> None:
        _validate_uuid4(self.value)

    @classmethod
    def new(cls) -> "TraceId":
        return cls(uuid4().hex)


@dataclass(frozen=True, slots=True, init=False)
class RequestCorrelation:
    request_id: RequestId
    trace_id: TraceId
    team_id: str | None

    def __init__(self, request_id: RequestId, trace_id: TraceId) -> None:
        if type(request_id) is not RequestId or type(trace_id) is not TraceId:
            raise CorrelationError
        object.__setattr__(self, "request_id", request_id)
        object.__setattr__(self, "trace_id", trace_id)
        object.__setattr__(self, "team_id", None)

    @classmethod
    def new(cls) -> "RequestCorrelation":
        return cls(RequestId.new(), TraceId.new())

    def bind(self, team: AuthenticatedTeam) -> "RequestCorrelation":
        if type(team) is not AuthenticatedTeam:
            raise CorrelationError
        if self.team_id is not None:
            if self.team_id != team.team_id:
                raise CorrelationError
            return self
        bound = type(self)(self.request_id, self.trace_id)
        object.__setattr__(bound, "team_id", team.team_id)
        return bound


_CURRENT: ContextVar[RequestCorrelation | None] = ContextVar(
    "tomato_request_correlation", default=None
)


def current_correlation() -> RequestCorrelation | None:
    """Observation only: never use this value as authentication authority."""
    return _CURRENT.get()


def enter_correlation(scope: dict[str, Any]) -> Token[RequestCorrelation | None]:
    """Start one HTTP request; the outer ASGI owner must always reset the token."""
    state = scope.setdefault("state", {})
    if type(state) is not dict or CORRELATION_STATE_KEY in state or _OWNER_TOKEN_KEY in scope:
        raise CorrelationError
    correlation = RequestCorrelation.new()
    token = _CURRENT.set(correlation)
    try:
        state[CORRELATION_STATE_KEY] = correlation
        scope[_OWNER_TOKEN_KEY] = token
    except BaseException:
        state.pop(CORRELATION_STATE_KEY, None)
        _CURRENT.reset(token)
        raise
    return token


def bind_authenticated_team(scope: dict[str, Any], team: AuthenticatedTeam) -> RequestCorrelation:
    """Bind only a team returned by the trusted authentication dependency."""
    state = scope.get("state")
    if type(state) is not dict:
        raise CorrelationError
    previous = state.get(CORRELATION_STATE_KEY)
    current = _CURRENT.get()
    if type(previous) is not RequestCorrelation or current is not previous:
        raise CorrelationError
    bound = previous.bind(team)
    binding_token = _CURRENT.set(bound)
    try:
        state[CORRELATION_STATE_KEY] = bound
    except BaseException:
        _CURRENT.reset(binding_token)
        raise
    return bound


def exit_correlation(scope: dict[str, Any], token: Token[RequestCorrelation | None]) -> None:
    """Discard scope ownership and restore the caller's prior context."""
    state = scope.get("state")
    if (
        type(state) is not dict
        or scope.get(_OWNER_TOKEN_KEY) is not token
        or type(state.get(CORRELATION_STATE_KEY)) is not RequestCorrelation
        or _CURRENT.get() is not state[CORRELATION_STATE_KEY]
    ):
        raise CorrelationError
    try:
        _CURRENT.reset(token)
    except (RuntimeError, ValueError):
        raise CorrelationError from None
    state.pop(CORRELATION_STATE_KEY)
    scope.pop(_OWNER_TOKEN_KEY)


def abandon_correlation(scope: dict[str, Any], token: Token[RequestCorrelation | None]) -> None:
    """Recover a gateway-owned token after damaged scope bookkeeping.

    Only the ASGI owner holding the original token may use this fallback.
    """
    try:
        _CURRENT.reset(token)
    except (RuntimeError, ValueError):
        _CURRENT.set(None)
    state = scope.get("state")
    if type(state) is dict:
        state.pop(CORRELATION_STATE_KEY, None)
    scope.pop(_OWNER_TOKEN_KEY, None)
