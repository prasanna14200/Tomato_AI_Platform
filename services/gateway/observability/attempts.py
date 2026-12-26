"""Immutable identity for an actual executor-owned adapter invocation."""

from dataclasses import dataclass, field
from uuid import uuid4

from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget

from .correlation import (
    CorrelationError,
    RequestCorrelation,
    RequestId,
    TraceId,
    _validate_uuid4,
)


class AttemptIdentityError(ValueError):
    def __init__(self) -> None:
        super().__init__("invalid actual attempt identity")


@dataclass(frozen=True, slots=True)
class ActualAttemptId:
    value: str

    def __post_init__(self) -> None:
        try:
            _validate_uuid4(self.value)
        except CorrelationError:
            raise AttemptIdentityError from None

    @classmethod
    def new(cls) -> "ActualAttemptId":
        return cls(uuid4().hex)


@dataclass(frozen=True, slots=True)
class ActualAttemptEvidence:
    """Structural evidence; only the executor decides whether an invocation occurred."""

    attempt_id: ActualAttemptId
    target: ResolvedTarget = field(repr=False)
    sequence: int
    retry: bool
    fallback: bool
    request_id: RequestId | None = None
    trace_id: TraceId | None = None
    team_id: str | None = None

    def __post_init__(self) -> None:
        if (
            type(self.attempt_id) is not ActualAttemptId
            or type(self.target) is not ResolvedTarget
            or type(self.sequence) is not int
            or not 1 <= self.sequence <= 32
            or type(self.retry) is not bool
            or type(self.fallback) is not bool
            or (self.sequence == 1 and (self.retry or self.fallback))
            or (self.request_id is None) != (self.trace_id is None)
            or (self.request_id is not None and type(self.request_id) is not RequestId)
            or (self.trace_id is not None and type(self.trace_id) is not TraceId)
        ):
            raise AttemptIdentityError
        if self.team_id is not None:
            try:
                if type(self.team_id) is not str:
                    raise AttemptIdentityError
                validate_identifier(self.team_id)
            except (TypeError, ValueError):
                raise AttemptIdentityError from None

    @classmethod
    def new(
        cls,
        *,
        target: ResolvedTarget,
        sequence: int,
        retry: bool,
        fallback: bool,
        correlation: RequestCorrelation | None,
        team: AuthenticatedTeam | None,
    ) -> "ActualAttemptEvidence":
        if (
            (correlation is not None and type(correlation) is not RequestCorrelation)
            or (team is not None and type(team) is not AuthenticatedTeam)
            or (
                correlation is not None and team is not None and correlation.team_id != team.team_id
            )
        ):
            raise AttemptIdentityError
        return cls(
            ActualAttemptId.new(),
            target,
            sequence,
            retry,
            fallback,
            correlation.request_id if correlation is not None else None,
            correlation.trace_id if correlation is not None else None,
            team.team_id if team is not None else None,
        )
