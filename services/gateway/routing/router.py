"""Discover eligible provider-model targets without ranking or network I/O."""

from collections.abc import Mapping
from types import MappingProxyType

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.errors import ProviderCapabilityError
from services.gateway.providers.registry import ProviderRegistry

from .models import ModelProfile, RoutingCandidate, RoutingPlan
from .repository import RoutingPolicyRepository


class CandidateDiscovery:
    """Build one lexical, capability-filtered plan from trusted team policy."""

    def __init__(
        self,
        registry: ProviderRegistry,
        policies: RoutingPolicyRepository,
        profiles: Mapping[ResolvedTarget, ModelProfile] | None = None,
    ) -> None:
        if not isinstance(registry, ProviderRegistry):
            raise TypeError("registry must be ProviderRegistry")
        if not isinstance(policies, RoutingPolicyRepository):
            raise TypeError("policies must implement RoutingPolicyRepository")
        snapshot = dict(profiles or {})
        for target, profile in snapshot.items():
            if not isinstance(target, ResolvedTarget) or not isinstance(profile, ModelProfile):
                raise ValueError("invalid model profile mapping")
            if target != profile.target:
                raise ValueError("profile target does not match its key")
            try:
                adapter = registry.get(target.provider)
            except LookupError:
                raise ValueError("profile names an unregistered provider") from None
            if target.model not in adapter.supported_models:
                raise ValueError("profile names an unregistered model")
        self._registry = registry
        self._policies = policies
        self._profiles = MappingProxyType(snapshot)

    async def plan_for(
        self, request: ChatCompletionRequest, *, team: AuthenticatedTeam
    ) -> RoutingPlan:
        """Missing policy returns an empty plan; unsupported candidates are skipped."""
        if not isinstance(request, ChatCompletionRequest):
            raise TypeError("request must be ChatCompletionRequest")
        if not isinstance(team, AuthenticatedTeam):
            raise TypeError("team must be an authenticated identity")
        policy = await self._policies.get(team.team_id)
        if policy is None:
            return RoutingPlan(None, ())
        candidates: list[RoutingCandidate] = []
        for provider in self._registry.names():
            if policy.allowed_providers is not None and provider not in policy.allowed_providers:
                continue
            adapter = self._registry.get(provider)
            for model in sorted(adapter.supported_models):
                try:
                    adapter.validate_capabilities(request, model=model)
                except ProviderCapabilityError:
                    continue
                target = ResolvedTarget(provider, model)
                profile = self._profiles.get(target, ModelProfile(target))
                candidates.append(RoutingCandidate(profile, adapter.capabilities_for(model)))
        return RoutingPlan(policy, tuple(candidates))
