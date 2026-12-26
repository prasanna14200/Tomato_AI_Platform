"""Standalone trusted cache permission, eligibility and candidate-protection contracts."""

from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal, Protocol

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import (
    CacheIdentity,
    CacheIdentityError,
    PromptIdentity,
    _canonical_json_bytes,
)
from services.gateway.guardrails.cache_storage import (
    CacheEntry,
    CacheStorageError,
    CacheWriteOutcome,
    RedisCompletionCache,
)
from services.gateway.guardrails.input import GuardrailInputDecision
from services.gateway.guardrails.output import (
    OutputProtectionIdentity,
    OutputProtectionResult,
    protect_response,
)
from services.gateway.guardrails.pii import (
    PIIProtectionPolicy,
    PIIProtectionResult,
    StaticPIIProtectionPolicyResolver,
)
from services.gateway.guardrails.policy import GuardrailPolicySnapshot
from services.gateway.guardrails.streaming_compatibility import StreamingCompatibilityDecision
from services.gateway.routing.executor import ExecutionResult
from services.gateway.routing.models import RoutingPolicy

_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_REQUEST_ELIGIBILITY_SEAL = object()
_POPULATION_ELIGIBILITY_SEAL = object()
_MAX_CONTEXT_BYTES = 512 * 1024


class CacheEligibilityError(ValueError):
    """Fixed, sanitized failure for standalone cache eligibility operations."""

    def __init__(self, reason: str) -> None:
        if type(reason) is not str or reason not in {
            "invalid_context",
            "cross_team_context",
            "missing_permission",
            "invalid_permission",
            "permission_unavailable",
            "permission_disabled",
            "permission_changed",
            "not_reusable",
            "streaming_bypass",
            "missing_prompt_identity",
            "ineligible_request",
            "execution_unverified",
            "response_not_cacheable",
            "candidate_invalid",
            "candidate_protection_failed",
            "storage_failed",
        }:
            reason = "invalid_context"
        self.reason = reason
        super().__init__("Cache eligibility evaluation failed.")


@dataclass(frozen=True, slots=True)
class CachePermissionPolicy:
    """Explicit server-injected cache permission; it has no default grant."""

    team_id: str
    enabled: bool
    version: str

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except (TypeError, ValueError):
            raise CacheEligibilityError("invalid_permission") from None
        if (
            type(self.enabled) is not bool
            or type(self.version) is not str
            or not _VERSION.fullmatch(self.version)
        ):
            raise CacheEligibilityError("invalid_permission")


class CachePermissionResolver(Protocol):
    async def resolve(self, team_id: str) -> CachePermissionPolicy | None: ...


class StaticCachePermissionResolver:
    """Immutable injected resolver for development and tests, not production provisioning."""

    def __init__(self, policies: Mapping[str, CachePermissionPolicy | None]) -> None:
        if not isinstance(policies, Mapping):
            raise CacheEligibilityError("invalid_permission")
        snapshot: dict[str, CachePermissionPolicy | None] = {}
        for team_id, policy in policies.items():
            try:
                validate_identifier(team_id)
            except (TypeError, ValueError):
                raise CacheEligibilityError("invalid_permission") from None
            if policy is not None and type(policy) is not CachePermissionPolicy:
                raise CacheEligibilityError("invalid_permission")
            if policy is not None:
                policy.__post_init__()
                if policy.team_id != team_id:
                    raise CacheEligibilityError("cross_team_context")
            snapshot[team_id] = policy
        self._policies = MappingProxyType(snapshot)

    async def resolve(self, team_id: str) -> CachePermissionPolicy | None:
        try:
            validate_identifier(team_id)
        except (TypeError, ValueError):
            raise CacheEligibilityError("invalid_context") from None
        policy = self._policies.get(team_id)
        if policy is not None:
            policy.__post_init__()
            if policy.team_id != team_id:
                raise CacheEligibilityError("cross_team_context")
        return policy


@dataclass(frozen=True, slots=True)
class CacheReuseAssessment:
    """Explicit injected workload classification; not inferred from prompt text."""

    team_id: str
    classification: Literal[
        "reusable",
        "personalized",
        "time_sensitive",
        "external_state",
        "evaluation",
        "unknown",
    ]
    authority: str
    version: str

    def __post_init__(self) -> None:
        try:
            validate_identifier(self.team_id)
        except (TypeError, ValueError):
            raise CacheEligibilityError("invalid_context") from None
        if (
            type(self.classification) is not str
            or self.classification
            not in {
                "reusable",
                "personalized",
                "time_sensitive",
                "external_state",
                "evaluation",
                "unknown",
            }
            or type(self.authority) is not str
            or not _VERSION.fullmatch(self.authority)
            or type(self.version) is not str
            or not _VERSION.fullmatch(self.version)
        ):
            raise CacheEligibilityError("invalid_context")


_CACHE_BYPASS_SEAL = object()
_CACHE_BYPASS_REASONS = {
    "no_bypass_required": False,
    "streaming_request": True,
    "evaluation_workload": True,
    "non_reusable_workload": True,
    "missing_reuse_classification": True,
    "invalid_reuse_classification": True,
    "cross_team_reuse_classification": True,
    "streaming_incompatible": True,
    "invalid_request": True,
}


@dataclass(frozen=True, slots=True, init=False, repr=False)
class CacheBypassDecision:
    """Request-bound lookup/population bypass result; never a cache-use grant."""

    team_id: str | None
    request_fingerprint: str | None
    reuse: CacheReuseAssessment | None
    reason: str
    bypass_lookup: bool
    bypass_population: bool
    _seal: object = field(repr=False, compare=False)

    def __init__(self) -> None:
        raise TypeError("CacheBypassDecision must be evaluator-issued.")

    @classmethod
    def _issue(
        cls,
        *,
        team_id: str | None,
        request_fingerprint: str | None,
        reuse: CacheReuseAssessment | None,
        reason: str,
    ) -> CacheBypassDecision:
        instance = object.__new__(cls)
        object.__setattr__(instance, "team_id", team_id)
        object.__setattr__(instance, "request_fingerprint", request_fingerprint)
        object.__setattr__(instance, "reuse", reuse)
        object.__setattr__(instance, "reason", reason)
        bypass = _CACHE_BYPASS_REASONS.get(reason, True)
        object.__setattr__(instance, "bypass_lookup", bypass)
        object.__setattr__(instance, "bypass_population", bypass)
        object.__setattr__(instance, "_seal", _CACHE_BYPASS_SEAL)
        instance.__post_init__()
        return instance

    def __post_init__(self) -> None:
        if (
            self._seal is not _CACHE_BYPASS_SEAL
            or type(self.reason) is not str
            or self.reason not in _CACHE_BYPASS_REASONS
        ):
            raise CacheEligibilityError("invalid_context")
        if (
            type(self.bypass_lookup) is not bool
            or type(self.bypass_population) is not bool
            or self.bypass_lookup != _CACHE_BYPASS_REASONS[self.reason]
            or self.bypass_population != _CACHE_BYPASS_REASONS[self.reason]
        ):
            raise CacheEligibilityError("invalid_context")
        if self.team_id is not None:
            try:
                validate_identifier(self.team_id)
            except (TypeError, ValueError):
                raise CacheEligibilityError("invalid_context") from None
        if self.request_fingerprint is not None and (
            type(self.request_fingerprint) is not str
            or not re.fullmatch(r"[a-f0-9]{64}", self.request_fingerprint)
        ):
            raise CacheEligibilityError("invalid_context")
        if self.reuse is not None:
            try:
                self.reuse.__post_init__()
            except (AttributeError, TypeError, ValueError):
                raise CacheEligibilityError("invalid_context") from None

    def matches(
        self,
        team: AuthenticatedTeam,
        request: ChatCompletionRequest,
        reuse: CacheReuseAssessment | None,
    ) -> bool:
        self.__post_init__()
        if (
            type(team) is not AuthenticatedTeam
            or type(request) is not ChatCompletionRequest
            or team.team_id != self.team_id
            or reuse != self.reuse
        ):
            return False
        try:
            request_json, _ = _snapshot_request(request)
            fingerprint = hashlib.sha256(request_json).hexdigest()
        except CacheEligibilityError:
            return False
        return fingerprint == self.request_fingerprint

    def __repr__(self) -> str:
        return f"CacheBypassDecision(bypass={self.bypass_lookup!r}, reason={self.reason!r})"


def evaluate_cache_bypass(
    *,
    team: AuthenticatedTeam,
    request: ChatCompletionRequest,
    reuse: CacheReuseAssessment | None,
    streaming_compatibility: StreamingCompatibilityDecision | None = None,
) -> CacheBypassDecision:
    """Decide whether standalone lookup/population must be bypassed."""
    if type(team) is not AuthenticatedTeam or type(request) is not ChatCompletionRequest:
        return CacheBypassDecision._issue(
            team_id=None,
            request_fingerprint=None,
            reuse=None,
            reason="invalid_request",
        )
    try:
        validate_identifier(team.team_id)
    except (TypeError, ValueError):
        return CacheBypassDecision._issue(
            team_id=None,
            request_fingerprint=None,
            reuse=None,
            reason="invalid_request",
        )
    try:
        request_bytes, request_stream = _snapshot_request(request)
    except CacheEligibilityError:
        return CacheBypassDecision._issue(
            team_id=team.team_id,
            request_fingerprint=None,
            reuse=None,
            reason="invalid_request",
        )
    fingerprint = hashlib.sha256(request_bytes).hexdigest()
    if reuse is None:
        return CacheBypassDecision._issue(
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            reuse=None,
            reason="missing_reuse_classification",
        )
    if type(reuse) is not CacheReuseAssessment:
        return CacheBypassDecision._issue(
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            reuse=None,
            reason="invalid_reuse_classification",
        )
    try:
        reuse.__post_init__()
    except CacheEligibilityError:
        return CacheBypassDecision._issue(
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            reuse=None,
            reason="invalid_reuse_classification",
        )
    if reuse.team_id != team.team_id:
        return CacheBypassDecision._issue(
            team_id=team.team_id,
            request_fingerprint=fingerprint,
            reuse=reuse,
            reason="cross_team_reuse_classification",
        )
    if reuse.classification == "evaluation":
        reason = "evaluation_workload"
    elif reuse.classification != "reusable":
        reason = "non_reusable_workload"
    elif request_stream:
        reason = "streaming_request"
    else:
        reason = "no_bypass_required"
        if streaming_compatibility is not None:
            if (
                type(streaming_compatibility) is not StreamingCompatibilityDecision
                or not streaming_compatibility.is_compatible_for(team, request)
            ):
                reason = "streaming_incompatible"
    return CacheBypassDecision._issue(
        team_id=team.team_id,
        request_fingerprint=fingerprint,
        reuse=reuse,
        reason=reason,
    )


@dataclass(frozen=True, slots=True, init=False, repr=False)
class CacheRequestEligibility:
    """Sealed same-team request snapshot accepted by standalone cache decisions."""

    team_id: str
    identity: CacheIdentity
    target: ResolvedTarget
    output_policy: PIIProtectionPolicy
    permission_version: str
    reuse: CacheReuseAssessment
    _request_json: bytes = field(repr=False)
    _seal: object = field(repr=False, compare=False)

    def __init__(self) -> None:
        raise CacheEligibilityError("invalid_context")

    @classmethod
    def _issue(
        cls,
        *,
        team_id: str,
        identity: CacheIdentity,
        target: ResolvedTarget,
        output_policy: PIIProtectionPolicy,
        permission_version: str,
        reuse: CacheReuseAssessment,
        request_json: bytes,
    ) -> CacheRequestEligibility:
        instance = object.__new__(cls)
        object.__setattr__(instance, "team_id", team_id)
        object.__setattr__(instance, "identity", identity)
        object.__setattr__(instance, "target", target)
        object.__setattr__(instance, "output_policy", output_policy)
        object.__setattr__(instance, "permission_version", permission_version)
        object.__setattr__(instance, "reuse", reuse)
        object.__setattr__(instance, "_request_json", request_json)
        object.__setattr__(instance, "_seal", _REQUEST_ELIGIBILITY_SEAL)
        instance.__post_init__()
        return instance

    @property
    def request(self) -> ChatCompletionRequest:
        self.__post_init__()
        try:
            return ChatCompletionRequest.model_validate_json(self._request_json)
        except (TypeError, ValueError, RecursionError):
            raise CacheEligibilityError("invalid_context") from None

    def __post_init__(self) -> None:
        if self._seal is not _REQUEST_ELIGIBILITY_SEAL:
            raise CacheEligibilityError("invalid_context")
        try:
            validate_identifier(self.team_id)
            self.identity.__post_init__()
            self.target.__post_init__()
            self.output_policy.__post_init__()
            self.reuse.__post_init__()
        except (AttributeError, TypeError, ValueError):
            raise CacheEligibilityError("invalid_context") from None
        if (
            self.identity.team_id != self.team_id
            or self.output_policy.team_id != self.team_id
            or self.reuse.team_id != self.team_id
            or self.reuse.classification != "reusable"
            or type(self.permission_version) is not str
            or not _VERSION.fullmatch(self.permission_version)
            or type(self._request_json) is not bytes
            or len(self._request_json) > _MAX_CONTEXT_BYTES
        ):
            raise CacheEligibilityError("invalid_context")
        try:
            ChatCompletionRequest.model_validate_json(self._request_json)
        except (TypeError, ValueError, RecursionError):
            raise CacheEligibilityError("invalid_context") from None

    def __repr__(self) -> str:
        return "CacheRequestEligibility(tenant_bound=True, request_snapshot=True)"


@dataclass(frozen=True, slots=True, init=False, repr=False)
class CachePopulationEligibility:
    """Sealed population candidate produced only after current-policy and response checks."""

    request_eligibility: CacheRequestEligibility
    entry: CacheEntry = field(repr=False)
    _seal: object = field(repr=False, compare=False)

    def __init__(self) -> None:
        raise CacheEligibilityError("invalid_context")

    @classmethod
    def _issue(
        cls,
        request_eligibility: CacheRequestEligibility,
        entry: CacheEntry,
    ) -> CachePopulationEligibility:
        instance = object.__new__(cls)
        object.__setattr__(instance, "request_eligibility", request_eligibility)
        object.__setattr__(instance, "entry", entry)
        object.__setattr__(instance, "_seal", _POPULATION_ELIGIBILITY_SEAL)
        instance.__post_init__()
        return instance

    def __post_init__(self) -> None:
        if (
            self._seal is not _POPULATION_ELIGIBILITY_SEAL
            or type(self.request_eligibility) is not CacheRequestEligibility
            or type(self.entry) is not CacheEntry
        ):
            raise CacheEligibilityError("invalid_context")
        self.request_eligibility.__post_init__()
        self.entry.__post_init__()
        if (
            self.entry.identity != self.request_eligibility.identity
            or self.entry.tenant_id != self.request_eligibility.team_id
            or self.entry.provider != self.request_eligibility.target.provider
            or self.entry.model != self.request_eligibility.target.model
        ):
            raise CacheEligibilityError("invalid_context")

    def __repr__(self) -> str:
        return "CachePopulationEligibility(eligible=True, tenant_bound=True)"


async def _current_permission(
    *,
    team: AuthenticatedTeam,
    resolver: CachePermissionResolver,
) -> CachePermissionPolicy:
    if type(team) is not AuthenticatedTeam:
        raise CacheEligibilityError("invalid_context")
    try:
        validate_identifier(team.team_id)
        resolve = getattr(resolver, "resolve", None)
        if not callable(resolve):
            raise CacheEligibilityError("invalid_context")
        policy = await resolve(team.team_id)
    except asyncio.CancelledError:
        raise
    except CacheEligibilityError:
        raise
    except Exception:
        raise CacheEligibilityError("permission_unavailable") from None
    if policy is None:
        raise CacheEligibilityError("missing_permission")
    if type(policy) is not CachePermissionPolicy:
        raise CacheEligibilityError("invalid_permission")
    try:
        policy.__post_init__()
    except CacheEligibilityError:
        raise
    except (AttributeError, TypeError, ValueError):
        raise CacheEligibilityError("invalid_permission") from None
    if policy.team_id != team.team_id:
        raise CacheEligibilityError("cross_team_context")
    if not policy.enabled:
        raise CacheEligibilityError("permission_disabled")
    return policy


def _snapshot_request(request: ChatCompletionRequest) -> tuple[bytes, bool]:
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
        raise CacheEligibilityError("ineligible_request") from None
    if len(encoded) > _MAX_CONTEXT_BYTES:
        raise CacheEligibilityError("ineligible_request")
    return encoded, validated.stream


async def evaluate_cache_request(
    *,
    team: AuthenticatedTeam,
    target: ResolvedTarget,
    routing_policy: RoutingPolicy,
    prompt_identity: PromptIdentity,
    input_guardrail_policy: GuardrailPolicySnapshot,
    input_guardrail_decision: GuardrailInputDecision,
    input_pii_result: PIIProtectionResult,
    output_pii_policy: PIIProtectionPolicy,
    reuse: CacheReuseAssessment,
    resolver: CachePermissionResolver,
) -> CacheRequestEligibility:
    """Require explicit team permission, reusable-context evidence and clean request policy."""
    if (
        type(team) is not AuthenticatedTeam
        or type(reuse) is not CacheReuseAssessment
        or type(input_pii_result) is not PIIProtectionResult
    ):
        raise CacheEligibilityError("invalid_context")
    try:
        reuse.__post_init__()
    except CacheEligibilityError:
        raise
    if reuse.team_id != team.team_id:
        raise CacheEligibilityError("cross_team_context")
    if reuse.classification != "reusable":
        raise CacheEligibilityError("not_reusable")
    protected_request = input_pii_result.protected_request
    bypass = evaluate_cache_bypass(team=team, request=protected_request, reuse=reuse)
    if bypass.bypass_lookup:
        raise CacheEligibilityError(
            "streaming_bypass"
            if bypass.reason == "streaming_request"
            else "ineligible_request"
            if bypass.reason == "invalid_request"
            else "not_reusable"
        )
    permission = await _current_permission(team=team, resolver=resolver)
    if permission.team_id != team.team_id:
        raise CacheEligibilityError("cross_team_context")
    try:
        identity = CacheIdentity.derive(
            team=team,
            target=target,
            routing_policy=routing_policy,
            prompt_identity=prompt_identity,
            input_guardrail_policy=input_guardrail_policy,
            input_guardrail_decision=input_guardrail_decision,
            input_pii_result=input_pii_result,
            output_pii_policy=output_pii_policy,
        )
        request_json, _ = _snapshot_request(protected_request)
    except CacheIdentityError as exc:
        reason = (
            "missing_prompt_identity"
            if exc.reason == "missing_prompt_identity"
            else "cross_team_context"
            if exc.reason == "cross_team_context"
            else "ineligible_request"
        )
        raise CacheEligibilityError(reason) from None
    except (AttributeError, TypeError, ValueError, RecursionError):
        raise CacheEligibilityError("ineligible_request") from None
    try:
        output_pii_policy.__post_init__()
    except (AttributeError, TypeError, ValueError):
        raise CacheEligibilityError("invalid_context") from None
    return CacheRequestEligibility._issue(
        team_id=team.team_id,
        identity=identity,
        target=target,
        output_policy=output_pii_policy,
        permission_version=permission.version,
        reuse=reuse,
        request_json=request_json,
    )


async def _revalidate_request_eligibility(
    *,
    team: AuthenticatedTeam,
    eligibility: CacheRequestEligibility,
    reuse: CacheReuseAssessment,
    resolver: CachePermissionResolver,
) -> CachePermissionPolicy:
    if (
        type(eligibility) is not CacheRequestEligibility
        or type(reuse) is not CacheReuseAssessment
        or type(team) is not AuthenticatedTeam
    ):
        raise CacheEligibilityError("invalid_context")
    eligibility.__post_init__()
    reuse.__post_init__()
    if team.team_id != eligibility.team_id or reuse.team_id != eligibility.team_id:
        raise CacheEligibilityError("cross_team_context")
    if reuse != eligibility.reuse or reuse.classification != "reusable":
        raise CacheEligibilityError("not_reusable")
    permission = await _current_permission(team=team, resolver=resolver)
    if permission.version != eligibility.permission_version:
        raise CacheEligibilityError("permission_changed")
    return permission


async def evaluate_cache_response(
    *,
    team: AuthenticatedTeam,
    eligibility: CacheRequestEligibility,
    reuse: CacheReuseAssessment,
    execution: ExecutionResult,
    resolver: CachePermissionResolver,
) -> CachePopulationEligibility:
    """Bind the actual executor success, current permission and clean output before population."""
    await _revalidate_request_eligibility(
        team=team,
        eligibility=eligibility,
        reuse=reuse,
        resolver=resolver,
    )
    request = eligibility.request
    if type(execution) is not ExecutionResult:
        raise CacheEligibilityError("execution_unverified")
    response_snapshot = execution._bound_response_snapshot_for(
        team,
        request,
        eligibility.target,
    )
    if response_snapshot is None:
        raise CacheEligibilityError("execution_unverified")
    try:
        output = await protect_response(
            team=team,
            request=request,
            response=response_snapshot,
            resolver=StaticPIIProtectionPolicyResolver({team.team_id: eligibility.output_policy}),
        )
    except asyncio.CancelledError:
        raise
    except (
        AttributeError,
        TypeError,
        ValueError,
        RecursionError,
        UnicodeError,
    ):
        raise CacheEligibilityError("response_not_cacheable") from None
    if (
        type(output) is not OutputProtectionResult
        or output.status != "clean"
        or output.reason != "clean"
        or output.findings
        or output.protected_response is None
        or output.policy != eligibility.output_policy
    ):
        raise CacheEligibilityError("response_not_cacheable")
    await _revalidate_request_eligibility(
        team=team,
        eligibility=eligibility,
        reuse=reuse,
        resolver=resolver,
    )
    if not execution._is_bound_success_for(team, request, eligibility.target):
        raise CacheEligibilityError("execution_unverified")
    try:
        entry = CacheEntry(
            team=team,
            identity=eligibility.identity,
            target=eligibility.target,
            output=output,
        )
    except CacheStorageError:
        raise CacheEligibilityError("response_not_cacheable") from None
    return CachePopulationEligibility._issue(eligibility, entry)


async def store_cache_population(
    *,
    cache: RedisCompletionCache,
    team: AuthenticatedTeam,
    population: CachePopulationEligibility,
    reuse: CacheReuseAssessment,
    resolver: CachePermissionResolver,
    observer: Callable[[Callable[[], Awaitable[CacheWriteOutcome]]], Awaitable[CacheWriteOutcome]]
    | None = None,
) -> CacheWriteOutcome:
    """Store only a population result issued by the standalone eligibility gate."""
    if (
        type(cache) is not RedisCompletionCache
        or type(population) is not CachePopulationEligibility
    ):
        raise CacheEligibilityError("invalid_context")
    population.__post_init__()
    request_eligibility = population.request_eligibility
    if type(team) is not AuthenticatedTeam or team.team_id != request_eligibility.team_id:
        raise CacheEligibilityError("cross_team_context")
    await _revalidate_request_eligibility(
        team=team,
        eligibility=request_eligibility,
        reuse=reuse,
        resolver=resolver,
    )
    try:

        async def write() -> CacheWriteOutcome:
            return await cache.put(
                team=team,
                identity=request_eligibility.identity,
                target=request_eligibility.target,
                entry=population.entry,
            )

        return await (observer(write) if observer is not None else write())
    except CacheStorageError:
        raise CacheEligibilityError("storage_failed") from None


async def reprotect_cache_candidate(
    *,
    team: AuthenticatedTeam,
    eligibility: CacheRequestEligibility,
    reuse: CacheReuseAssessment,
    candidate: CacheEntry,
    resolver: CachePermissionResolver,
) -> OutputProtectionResult:
    """Revalidate a stored candidate under current permission and output PII policy."""
    await _revalidate_request_eligibility(
        team=team,
        eligibility=eligibility,
        reuse=reuse,
        resolver=resolver,
    )
    if type(candidate) is not CacheEntry:
        raise CacheEligibilityError("candidate_invalid")
    try:
        candidate.__post_init__()
        expected_output_identity = OutputProtectionIdentity.derive(eligibility.output_policy)
    except (AttributeError, TypeError, ValueError):
        raise CacheEligibilityError("candidate_invalid") from None
    if (
        candidate.tenant_id != team.team_id
        or candidate.identity != eligibility.identity
        or candidate.provider != eligibility.target.provider
        or candidate.model != eligibility.target.model
        or candidate.output_protection_identity != expected_output_identity
    ):
        raise CacheEligibilityError("candidate_invalid")
    try:
        output = await protect_response(
            team=team,
            request=eligibility.request,
            response=candidate.response,
            resolver=StaticPIIProtectionPolicyResolver({team.team_id: eligibility.output_policy}),
        )
    except asyncio.CancelledError:
        raise
    except (
        AttributeError,
        TypeError,
        ValueError,
        RecursionError,
        UnicodeError,
    ):
        raise CacheEligibilityError("candidate_protection_failed") from None
    if (
        type(output) is not OutputProtectionResult
        or output.status not in {"clean", "masked"}
        or output.protected_response is None
        or output.policy != eligibility.output_policy
    ):
        raise CacheEligibilityError("candidate_protection_failed")
    await _revalidate_request_eligibility(
        team=team,
        eligibility=eligibility,
        reuse=reuse,
        resolver=resolver,
    )
    return output
