"""Static model resolution depends only on registered models and trusted team IDs."""

from dataclasses import FrozenInstanceError

import pytest

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.errors import ChatConfigurationError
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry


class ListedAdapter(ProviderAdapter):
    def __init__(self, name, models):
        self._name = name
        self._models = {model: capabilities() for model in models}

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return self._models

    async def complete(self, request, *, model):
        raise NotImplementedError

    async def stream(self, request, *, model):
        if False:
            yield None


def capabilities():
    return ModelCapabilities(True, True, True, True, True, True, True, True)


def registry():
    result = ProviderRegistry()
    result.register(ListedAdapter("gemini", ["gemini-model"]))
    result.register(ListedAdapter("groq", ["groq-model"]))
    return result


def request(model):
    return ChatCompletionRequest.model_validate(
        {"model": model, "messages": [{"role": "user", "content": "Hello"}]}
    )


def team(team_id):
    return AuthenticatedTeam(team_id=team_id, team_name="Trusted team", key_id="key_1")


def test_explicit_models_resolve_to_registered_provider():
    resolver = ModelResolver(registry(), {})
    assert resolver.resolve(request("gemini-model"), team=team("team_a")) == ResolvedTarget(
        "gemini", "gemini-model"
    )
    assert resolver.resolve(request("groq-model"), team=team("team_a")) == ResolvedTarget(
        "groq", "groq-model"
    )


def test_auto_and_unknown_use_only_the_authenticated_teams_default():
    defaults = {
        "team_a": ResolvedTarget("gemini", "gemini-model"),
        "team_b": ResolvedTarget("groq", "groq-model"),
    }
    resolver = ModelResolver(registry(), defaults)
    defaults["team_a"] = ResolvedTarget("groq", "groq-model")
    assert resolver.resolve(request("auto"), team=team("team_a")) == ResolvedTarget(
        "gemini", "gemini-model"
    )
    assert resolver.resolve(request("unknown-model"), team=team("team_b")) == ResolvedTarget(
        "groq", "groq-model"
    )
    with pytest.raises(FrozenInstanceError):
        resolver.resolve(request("auto"), team=team("team_a")).model = "changed"


def test_missing_default_fails_closed_without_arbitrary_provider_selection():
    resolver = ModelResolver(registry(), {})
    for requested in ("auto", "unknown-model"):
        with pytest.raises(ChatConfigurationError):
            resolver.resolve(request(requested), team=team("team_without_default"))


@pytest.mark.parametrize(
    "defaults",
    [
        {"team_a": ResolvedTarget("missing", "model")},
        {"team_a": ResolvedTarget("gemini", "unsupported-model")},
    ],
)
def test_invalid_team_default_is_rejected_at_configuration_time(defaults):
    with pytest.raises(ValueError):
        ModelResolver(registry(), defaults)


def test_ambiguous_or_reserved_model_mapping_is_rejected():
    ambiguous = ProviderRegistry()
    ambiguous.register(ListedAdapter("gemini", ["shared-model"]))
    ambiguous.register(ListedAdapter("groq", ["shared-model"]))
    with pytest.raises(ValueError, match="multiple providers"):
        ModelResolver(ambiguous, {})
    reserved = ProviderRegistry()
    reserved.register(ListedAdapter("gemini", ["auto"]))
    with pytest.raises(ValueError, match="invalid"):
        ModelResolver(reserved, {})


def test_no_caller_supplied_team_identity_is_accepted():
    resolver = ModelResolver(registry(), {"team_a": ResolvedTarget("gemini", "gemini-model")})
    with pytest.raises(TypeError):
        resolver.resolve(request("auto"), team="team_a")
