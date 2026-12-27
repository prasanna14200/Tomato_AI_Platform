"""Focused HTTP boundary checks for final control-plane verification."""

from decimal import Decimal

import httpx
import pytest
from pydantic import SecretStr

from services.control_plane.contracts import (
    ControlPlaneSnapshot,
    PromptBinding,
    ProviderModelRecord,
    TeamConfigRecord,
)
from services.control_plane.prompt_registry import PromptDefinition, PromptRegistry
from services.control_plane.repository import ControlPlaneRepository
from services.gateway.api.schemas import ChatCompletionResponse
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.guardrails.cache_identity import PromptIdentity
from services.gateway.main import create_app
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.registry import ProviderRegistry
from services.gateway.routing.models import ModelProfile, RoutingPolicy
from shared.config import Settings

_TEAM = Team("team_final_check", "Final verification team")
_TARGET = ResolvedTarget("synthetic", "synthetic-model")
_PEPPER = SecretStr("synthetic-final-verification-pepper-32-bytes")
_CAPABILITIES = ModelCapabilities(
    text_chat=True,
    streaming=True,
    function_tools=False,
    streamed_tool_calls=False,
    json_object_output=True,
    json_schema_output=True,
    token_usage_reporting=True,
    streaming_usage_reporting=True,
)


class _RecordingAdapter(ProviderAdapter):
    def __init__(self) -> None:
        self.calls = []

    @property
    def name(self) -> str:
        return _TARGET.provider

    @property
    def model_capabilities(self) -> dict[str, ModelCapabilities]:
        return {_TARGET.model: _CAPABILITIES}

    async def complete(self, request, *, model):
        self.calls.append(request)
        return ChatCompletionResponse.model_validate(
            {
                "id": "synthetic-final-check",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "synthetic"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    async def stream(self, request, *, model):
        raise AssertionError("streaming is not used by this test")
        yield


def _app(snapshot: ControlPlaneSnapshot, registry: PromptRegistry):
    auth_repository = InMemoryAuthRepository()
    providers = ProviderRegistry()
    return (
        auth_repository,
        providers,
        create_app(
            settings=Settings(_env_file=None, api_key_pepper=_PEPPER),
            auth_repository=auth_repository,
            provider_registry=providers,
            control_plane_repository=ControlPlaneRepository(snapshot),
            prompt_registry=registry,
        ),
    )


def _record(
    team_id: str,
    *,
    active: bool = True,
    binding=None,
    include_target: bool = True,
) -> TeamConfigRecord:
    return TeamConfigRecord(
        team_id=team_id,
        name="Synthetic team",
        active=active,
        version="team-v1",
        default_target=_TARGET if include_target else None,
        routing_policy=RoutingPolicy("fastest"),
        prompt_binding=binding,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("control_plane_team", [None, "inactive"])
async def test_unknown_or_inactive_control_plane_team_fails_through_authenticated_http(
    control_plane_team,
):
    if control_plane_team is None:
        records = [_record("team_other", include_target=False)]
    else:
        records = [_record(_TEAM.team_id, active=False, include_target=False)]
    snapshot = ControlPlaneSnapshot.from_records(
        version="snapshot-final-check",
        teams=records,
        providers=[],
    )
    auth_repository, _, app = _app(snapshot, PromptRegistry())
    await auth_repository.create_team(_TEAM)

    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(_TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "auto",
                    "messages": [{"role": "user", "content": "synthetic request"}],
                },
            )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "chat_unavailable"
    assert _TEAM.team_id not in response.text


@pytest.mark.asyncio
async def test_global_prompt_binding_reaches_authenticated_http_provider_exactly():
    identity = PromptIdentity("shared-assistant", "version-exact")
    content = "synthetic shared global prompt"
    snapshot = ControlPlaneSnapshot.from_records(
        version="snapshot-global-prompt",
        teams=[_record(_TEAM.team_id, binding=PromptBinding(identity))],
        providers=[
            ProviderModelRecord(
                _TARGET,
                _CAPABILITIES,
                profile=ModelProfile(
                    _TARGET,
                    latency_estimate_ms=Decimal("1"),
                    metadata_provenance="synthetic-final-check",
                ),
            )
        ],
    )
    prompts = PromptRegistry()
    prompts.register(PromptDefinition(identity, content))
    auth_repository, providers, app = _app(snapshot, prompts)
    adapter = _RecordingAdapter()
    providers.register(adapter)
    await auth_repository.create_team(_TEAM)

    async with app.router.lifespan_context(app):
        issued = await app.state.auth_service.issue_key(_TEAM.team_id)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {issued.reveal_for_delivery()}"},
                json={
                    "model": "auto",
                    "messages": [{"role": "user", "content": "synthetic request"}],
                },
            )

    assert response.status_code == 200, response.text
    assert len(adapter.calls) == 1
    assert [(message.role, message.content) for message in adapter.calls[0].messages] == [
        ("system", content),
        ("user", "synthetic request"),
    ]
