"""Static model-to-provider mapping and authenticated team defaults."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam, validate_identifier
from services.gateway.providers.registry import ProviderRegistry

from .errors import ChatConfigurationError


@dataclass(frozen=True, slots=True)
class ResolvedTarget:
    provider: str
    model: str

    def __post_init__(self) -> None:
        if not isinstance(self.provider, str) or not self.provider.strip():
            raise ValueError("provider must be nonblank")
        if not isinstance(self.model, str) or not self.model.strip() or self.model == "auto":
            raise ValueError("concrete model must be nonblank and not auto")


class ModelResolver:
    """Resolve explicit models or a trusted team's default without policy routing."""

    def __init__(
        self, registry: ProviderRegistry, team_defaults: Mapping[str, ResolvedTarget]
    ) -> None:
        if not isinstance(registry, ProviderRegistry):
            raise TypeError("registry must be ProviderRegistry")
        explicit: dict[str, ResolvedTarget] = {}
        for provider_name in registry.names():
            adapter = registry.get(provider_name)
            for model in adapter.supported_models:
                if not isinstance(model, str) or not model.strip() or model == "auto":
                    raise ValueError("registered model identifier is invalid")
                if model in explicit:
                    raise ValueError("model identifier maps to multiple providers")
                explicit[model] = ResolvedTarget(provider_name, model)
        defaults: dict[str, ResolvedTarget] = {}
        for team_id, target in team_defaults.items():
            validate_identifier(team_id)
            if not isinstance(target, ResolvedTarget):
                raise ValueError("team default must be a ResolvedTarget")
            if target.provider not in registry.names():
                raise ValueError("team default names an unregistered provider")
            if target.model not in registry.get(target.provider).supported_models:
                raise ValueError("team default names an unsupported provider model")
            defaults[team_id] = target
        self._explicit = MappingProxyType(explicit)
        self._defaults = MappingProxyType(defaults)

    def resolve(self, request: ChatCompletionRequest, *, team: AuthenticatedTeam) -> ResolvedTarget:
        if not isinstance(team, AuthenticatedTeam):
            raise TypeError("team must be an authenticated server-side identity")
        target = self._explicit.get(request.model)
        if target is not None:
            return target
        try:
            return self._defaults[team.team_id]
        except KeyError:
            raise ChatConfigurationError from None
