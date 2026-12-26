"""Trusted opt-in composition seam for complete gateway guardrail integration."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.guardrails.cache_eligibility import (
    CachePermissionResolver,
    CacheReuseAssessment,
)
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.guardrails.cache_storage import RedisCompletionCache
from services.gateway.guardrails.pii import PIIProtectionPolicyResolver
from services.gateway.guardrails.policy import GuardrailPolicyResolver
from services.gateway.guardrails.streaming_compatibility import (
    StreamingProtectionRequirementResolver,
)


class CacheReuseResolver(Protocol):
    async def resolve(
        self,
        team_id: str,
        request: ChatCompletionRequest,
    ) -> CacheReuseAssessment | None: ...


class PromptIdentityResolver(Protocol):
    async def resolve(
        self,
        team_id: str,
        request: ChatCompletionRequest,
    ) -> PromptIdentity | None: ...


class StaticCacheReuseResolver:
    def __init__(self, assessments: Mapping[str, CacheReuseAssessment | None]) -> None:
        if not isinstance(assessments, Mapping):
            raise ValueError("cache reuse resolver requires a trusted mapping")
        snapshot: dict[str, CacheReuseAssessment | None] = {}
        for team_id, assessment in assessments.items():
            if assessment is not None:
                assessment.__post_init__()
                if assessment.team_id != team_id:
                    raise ValueError("cross-team cache reuse assessment")
            snapshot[team_id] = assessment
        self._assessments = MappingProxyType(snapshot)

    async def resolve(
        self,
        team_id: str,
        request: ChatCompletionRequest,
    ) -> CacheReuseAssessment | None:
        if type(request) is not ChatCompletionRequest:
            raise ValueError("invalid cache reuse request")
        return self._assessments.get(team_id)


class StaticPromptIdentityResolver:
    def __init__(self, identities: Mapping[str, PromptIdentity | None]) -> None:
        if not isinstance(identities, Mapping):
            raise ValueError("prompt identity resolver requires a trusted mapping")
        snapshot: dict[str, PromptIdentity | None] = {}
        for team_id, identity in identities.items():
            if identity is not None:
                identity.__post_init__()
            snapshot[team_id] = identity
        self._identities = MappingProxyType(snapshot)

    async def resolve(
        self,
        team_id: str,
        request: ChatCompletionRequest,
    ) -> PromptIdentity | None:
        if type(request) is not ChatCompletionRequest:
            raise ValueError("invalid prompt identity request")
        return self._identities.get(team_id)


@dataclass(frozen=True, slots=True)
class GuardrailGatewayIntegration:
    """Immutable opt-in gateway composition; disabled when omitted by create_app."""

    guardrail_resolver: GuardrailPolicyResolver
    input_pii_resolver: PIIProtectionPolicyResolver
    output_pii_resolver: PIIProtectionPolicyResolver
    streaming_resolver: StreamingProtectionRequirementResolver
    cache_permission_resolver: CachePermissionResolver | None = None
    cache_reuse_resolver: CacheReuseResolver | None = None
    prompt_identity_resolver: PromptIdentityResolver | None = None
    cache: RedisCompletionCache | None = None
    cache_enabled: bool = False

    def __post_init__(self) -> None:
        for resolver in (
            self.guardrail_resolver,
            self.input_pii_resolver,
            self.output_pii_resolver,
            self.streaming_resolver,
        ):
            if not callable(getattr(resolver, "resolve", None)):
                raise ValueError("guardrail integration has an invalid resolver")
        if type(self.cache_enabled) is not bool:
            raise ValueError("cache enabled must be boolean")
        if self.cache_enabled:
            for resolver in (
                self.cache_permission_resolver,
                self.cache_reuse_resolver,
                self.prompt_identity_resolver,
            ):
                if not callable(getattr(resolver, "resolve", None)):
                    raise ValueError("cache integration requires trusted resolvers")
            if type(self.cache) is not RedisCompletionCache:
                raise ValueError("cache integration requires RedisCompletionCache")
        elif any(
            item is not None
            for item in (
                self.cache_permission_resolver,
                self.cache_reuse_resolver,
                self.prompt_identity_resolver,
                self.cache,
            )
        ):
            raise ValueError("disabled cache integration cannot configure cache dependencies")
