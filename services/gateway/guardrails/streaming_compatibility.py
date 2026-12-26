"""Standalone trusted compatibility checks for protected streaming requests."""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, Protocol

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.guardrails.cache_identity import (
    CacheIdentityError,
    _canonical_json_bytes,
)
from services.gateway.guardrails.pii import PIIProtectionPolicy

_AUTHORITY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_FINGERPRINT = re.compile(r"[a-f0-9]{64}\Z")
_DECISION_DOMAIN = b"tomato-ai-platform:streaming-compatibility:v1\x00"
_DECISION_SEAL = object()


class StreamingCompatibilityError(ValueError):
    """Fixed sanitized failure for standalone streaming compatibility operations."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "invalid_context",
            "cross_team_protection_context",
            "invalid_protection_policy",
            "unsupported_policy_version",
        }:
            reason = "invalid_context"
        self.reason = reason
        super().__init__("Streaming compatibility evaluation failed.")


@dataclass(frozen=True, slots=True)
class StreamingProtectionRequirement:
    """Trusted injected output-protection requirement; not a public request setting."""

    team_id: str
    output_protection: Literal["mandatory", "not_required"]
    authority: str
    version: int
    pii_policy: PIIProtectionPolicy | None

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except (TypeError, ValueError):
            raise StreamingCompatibilityError("invalid_context") from None
        if type(self.version) is not int or self.version != 1:
            raise StreamingCompatibilityError("unsupported_policy_version")
        if (
            type(self.output_protection) is not str
            or self.output_protection not in {"mandatory", "not_required"}
            or type(self.authority) is not str
            or not _AUTHORITY.fullmatch(self.authority)
        ):
            raise StreamingCompatibilityError("invalid_context")
        if self.output_protection == "mandatory":
            if type(self.pii_policy) is not PIIProtectionPolicy:
                raise StreamingCompatibilityError("invalid_protection_policy")
            try:
                self.pii_policy.__post_init__()
            except (AttributeError, TypeError, ValueError):
                raise StreamingCompatibilityError("invalid_protection_policy") from None
            if self.pii_policy.team_id != self.team_id:
                raise StreamingCompatibilityError("cross_team_protection_context")
        elif self.pii_policy is not None:
            raise StreamingCompatibilityError("invalid_protection_policy")


class StreamingProtectionRequirementResolver(Protocol):
    async def resolve(self, team_id: str) -> StreamingProtectionRequirement | None: ...


class StaticStreamingProtectionRequirementResolver:
    """Immutable test/composition resolver; it is not production policy provisioning."""

    def __init__(
        self,
        requirements: Mapping[str, StreamingProtectionRequirement | None],
    ) -> None:
        if not isinstance(requirements, Mapping):
            raise StreamingCompatibilityError("invalid_context")
        snapshot: dict[str, StreamingProtectionRequirement | None] = {}
        for team_id, requirement in requirements.items():
            try:
                validate_identifier(team_id)
            except (TypeError, ValueError):
                raise StreamingCompatibilityError("invalid_context") from None
            if requirement is not None and type(requirement) is not StreamingProtectionRequirement:
                raise StreamingCompatibilityError("invalid_context")
            if requirement is not None:
                requirement.__post_init__()
                if requirement.team_id != team_id:
                    raise StreamingCompatibilityError("cross_team_protection_context")
            snapshot[team_id] = requirement
        self._requirements = MappingProxyType(snapshot)

    async def resolve(self, team_id: str) -> StreamingProtectionRequirement | None:
        try:
            validate_identifier(team_id)
        except (TypeError, ValueError):
            raise StreamingCompatibilityError("invalid_context") from None
        return self._requirements.get(team_id)


@dataclass(frozen=True, slots=True, init=False, repr=False)
class StreamingCompatibilityDecision:
    status: Literal["compatible", "incompatible", "required_failure"]
    reason: str
    team_id: str | None
    request_fingerprint: str | None
    request_stream: bool | None
    output_protection: str | None
    authority: str | None
    version: int | None
    pii_policy_identity: str | None
    _seal: object = field(repr=False, compare=False)

    def __init__(self) -> None:
        raise TypeError("StreamingCompatibilityDecision must be evaluator-issued.")

    @classmethod
    def _issue(
        cls,
        *,
        status: Literal["compatible", "incompatible", "required_failure"],
        reason: str,
        team_id: str | None,
        request_fingerprint: str | None,
        request_stream: bool | None,
        requirement: StreamingProtectionRequirement | None,
    ) -> StreamingCompatibilityDecision:
        instance = object.__new__(cls)
        object.__setattr__(instance, "status", status)
        object.__setattr__(instance, "reason", reason)
        object.__setattr__(instance, "team_id", team_id)
        object.__setattr__(instance, "request_fingerprint", request_fingerprint)
        object.__setattr__(instance, "request_stream", request_stream)
        object.__setattr__(
            instance,
            "output_protection",
            requirement.output_protection if requirement is not None else None,
        )
        object.__setattr__(instance, "authority", requirement.authority if requirement else None)
        object.__setattr__(instance, "version", requirement.version if requirement else None)
        object.__setattr__(
            instance,
            "pii_policy_identity",
            requirement.pii_policy.protection_identity.value
            if requirement is not None and requirement.pii_policy is not None
            else None,
        )
        object.__setattr__(instance, "_seal", _DECISION_SEAL)
        instance.__post_init__()
        return instance

    def __post_init__(self) -> None:
        if self._seal is not _DECISION_SEAL:
            raise StreamingCompatibilityError("invalid_context")
        if (
            type(self.status) is not str
            or self.status not in {"compatible", "incompatible", "required_failure"}
            or type(self.reason) is not str
        ):
            raise StreamingCompatibilityError("invalid_context")
        if self.team_id is not None:
            try:
                validate_identifier(self.team_id)
            except (TypeError, ValueError):
                raise StreamingCompatibilityError("invalid_context") from None
        if self.request_fingerprint is not None and (
            type(self.request_fingerprint) is not str
            or not _FINGERPRINT.fullmatch(self.request_fingerprint)
        ):
            raise StreamingCompatibilityError("invalid_context")
        if self.request_stream is not None and type(self.request_stream) is not bool:
            raise StreamingCompatibilityError("invalid_context")
        if self.output_protection is not None and (
            type(self.output_protection) is not str
            or self.output_protection not in {"mandatory", "not_required"}
        ):
            raise StreamingCompatibilityError("invalid_context")
        if self.authority is not None and (
            type(self.authority) is not str or not _AUTHORITY.fullmatch(self.authority)
        ):
            raise StreamingCompatibilityError("invalid_context")
        if self.version is not None and (type(self.version) is not int or self.version != 1):
            raise StreamingCompatibilityError("unsupported_policy_version")
        if self.pii_policy_identity is not None and (
            type(self.pii_policy_identity) is not str
            or not re.fullmatch(r"pii:v1:[a-f0-9]{64}", self.pii_policy_identity)
        ):
            raise StreamingCompatibilityError("invalid_context")

        compatible = {
            ("complete_response_supported", False, "mandatory"),
            ("complete_response_supported", False, "not_required"),
            ("output_protection_not_required", True, "not_required"),
        }
        if self.status == "compatible":
            if (
                self.team_id is None
                or self.request_fingerprint is None
                or self.request_stream is None
                or self.version != 1
                or self.authority is None
                or (self.reason, self.request_stream, self.output_protection) not in compatible
            ):
                raise StreamingCompatibilityError("invalid_context")
            if self.output_protection == "mandatory" and self.pii_policy_identity is None:
                raise StreamingCompatibilityError("invalid_context")
            if self.output_protection == "not_required" and self.pii_policy_identity is not None:
                raise StreamingCompatibilityError("invalid_context")
        elif self.status == "incompatible":
            if (
                self.reason != "streaming_output_protection_unsupported"
                or self.team_id is None
                or self.request_fingerprint is None
                or self.request_stream is not True
                or self.output_protection != "mandatory"
                or self.version != 1
                or self.authority is None
                or self.pii_policy_identity is None
            ):
                raise StreamingCompatibilityError("invalid_context")
        else:
            if self.reason not in {
                "invalid_request",
                "missing_protection_context",
                "invalid_protection_context",
                "protection_context_unavailable",
                "cross_team_protection_context",
                "unsupported_policy_version",
            }:
                raise StreamingCompatibilityError("invalid_context")
            if (
                any(
                    item is not None
                    for item in (
                        self.output_protection,
                        self.authority,
                        self.version,
                        self.pii_policy_identity,
                    )
                )
                or (
                    self.request_fingerprint is None
                    and (self.team_id is not None or self.request_stream is not None)
                )
                or (
                    self.request_fingerprint is not None
                    and (self.team_id is None or self.request_stream is None)
                )
            ):
                raise StreamingCompatibilityError("invalid_context")

    def is_compatible_for(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
    ) -> bool:
        self.__post_init__()
        if (
            self.status != "compatible"
            or type(team) is not AuthenticatedTeam
            or type(request) is not ChatCompletionRequest
            or team.team_id != self.team_id
        ):
            return False
        try:
            fingerprint, _ = _request_snapshot(request)
        except StreamingCompatibilityError:
            return False
        return fingerprint == self.request_fingerprint

    def __repr__(self) -> str:
        return f"StreamingCompatibilityDecision(status={self.status!r}, reason={self.reason!r})"


def _request_snapshot(request: ChatCompletionRequest) -> tuple[str, bool]:
    if type(request) is not ChatCompletionRequest:
        raise StreamingCompatibilityError("invalid_request")
    try:
        payload = request.model_dump(mode="json", by_alias=True)
        encoded = _canonical_json_bytes(payload)
        validated = ChatCompletionRequest.model_validate_json(encoded)
    except (
        AttributeError,
        CacheIdentityError,
        RecursionError,
        TypeError,
        UnicodeError,
        ValueError,
    ):
        raise StreamingCompatibilityError("invalid_request") from None
    fingerprint = hashlib.sha256(_DECISION_DOMAIN + encoded).hexdigest()
    return fingerprint, validated.stream


def _failure(
    reason: str,
    *,
    team_id: str | None = None,
    request_fingerprint: str | None = None,
    request_stream: bool | None = None,
    requirement: StreamingProtectionRequirement | None = None,
) -> StreamingCompatibilityDecision:
    return StreamingCompatibilityDecision._issue(
        status="required_failure",
        reason=reason,
        team_id=team_id,
        request_fingerprint=request_fingerprint,
        request_stream=request_stream,
        requirement=requirement,
    )


async def evaluate_streaming_compatibility(
    *,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    resolver: StreamingProtectionRequirementResolver,
) -> StreamingCompatibilityDecision:
    """Resolve trusted policy and reject streaming when complete-output protection is required."""
    if type(team) is not AuthenticatedTeam:
        return _failure("invalid_request")
    try:
        validate_identifier(team.team_id)
        fingerprint, request_stream = _request_snapshot(request)
    except (TypeError, ValueError, StreamingCompatibilityError):
        return _failure("invalid_request")

    resolve = getattr(resolver, "resolve", None)
    if not callable(resolve):
        return _failure(
            "invalid_protection_context",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )
    try:
        requirement = await resolve(team.team_id)
    except asyncio.CancelledError:
        raise
    except Exception:
        return _failure(
            "protection_context_unavailable",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )
    if requirement is None:
        return _failure(
            "missing_protection_context",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )
    if type(requirement) is not StreamingProtectionRequirement:
        return _failure(
            "invalid_protection_context",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )
    try:
        requirement.__post_init__()
    except StreamingCompatibilityError as exc:
        return _failure(
            "unsupported_policy_version"
            if exc.reason == "unsupported_policy_version"
            else "invalid_protection_context",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )
    if requirement.team_id != team.team_id:
        return _failure(
            "cross_team_protection_context",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=request_stream,
        )

    if request_stream and requirement.output_protection == "mandatory":
        return StreamingCompatibilityDecision._issue(
            status="incompatible",
            reason="streaming_output_protection_unsupported",
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            request_stream=True,
            requirement=requirement,
        )
    reason = "output_protection_not_required" if request_stream else "complete_response_supported"
    return StreamingCompatibilityDecision._issue(
        status="compatible",
        reason=reason,
        team_id=team.team_id,
        request_fingerprint=fingerprint,
        request_stream=request_stream,
        requirement=requirement,
    )
