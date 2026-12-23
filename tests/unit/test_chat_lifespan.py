"""Application resource ownership and startup isolation."""

import httpx
import pytest
from pydantic import SecretStr

from services.gateway.auth.models import Team
from services.gateway.main import _new_client, create_app
from services.gateway.main import app as module_app
from services.gateway.providers.base import ModelCapabilities
from shared.config import Settings


class TrackingClient(httpx.AsyncClient):
    def __init__(self):
        self.requests = 0
        self.closes = 0

        def handler(_request):
            self.requests += 1
            return httpx.Response(200, json={})

        super().__init__(
            transport=httpx.MockTransport(handler),
            timeout=httpx.Timeout(5, connect=2, read=3, write=4, pool=1),
            follow_redirects=False,
        )

    async def aclose(self):
        self.closes += 1
        await super().aclose()


def settings(**changes):
    return Settings(_env_file=None, **changes)


def caps():
    return ModelCapabilities(
        text_chat=True,
        streaming=False,
        function_tools=False,
        streamed_tool_calls=False,
        json_object_output=False,
        json_schema_output=False,
        token_usage_reporting=False,
        streaming_usage_reporting=False,
    )


@pytest.mark.asyncio
async def test_module_import_creates_no_client_and_default_timeouts_are_finite():
    assert not hasattr(module_app.state, "http_client")
    client = _new_client()
    try:
        assert client.follow_redirects is False
        assert all(
            client.timeout.as_dict()[phase] > 0 for phase in ("connect", "read", "write", "pool")
        )
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_factory_and_startup_make_no_provider_request_and_reuse_one_owned_client():
    created = []

    def factory():
        client = TrackingClient()
        created.append(client)
        return client

    app = create_app(
        settings=settings(
            api_key_pepper=SecretStr("synthetic-pepper-material-32-bytes-long"),
            gemini_api_key=SecretStr("synthetic-gemini-key"),
            gemini_model="gemini-model",
        ),
        client_factory=factory,
        provider_capabilities={"gemini": {"gemini-model": caps()}},
    )
    assert created == []
    async with app.router.lifespan_context(app):
        assert len(created) == 1
        assert app.state.http_client is created[0]
        assert app.state.provider_registry.get("gemini")._transport._client is created[0]
        assert app.state.auth_repository is app.state.auth_service._repository
        assert created[0].requests == created[0].closes == 0
    assert created[0].is_closed
    assert created[0].closes == 1
    assert created[0].requests == 0


@pytest.mark.asyncio
async def test_external_client_is_not_closed():
    client = TrackingClient()
    try:
        app = create_app(settings=settings(), http_client=client)
        async with app.router.lifespan_context(app):
            assert app.state.http_client is client
            assert not client.is_closed
        assert not client.is_closed
        assert client.closes == 0
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_partial_startup_failure_closes_owned_client():
    created = []

    def factory():
        client = TrackingClient()
        created.append(client)
        return client

    from services.gateway.chat.resolver import ResolvedTarget

    app = create_app(
        settings=settings(),
        client_factory=factory,
        team_defaults={"team_a": ResolvedTarget("absent", "absent-model")},
    )
    with pytest.raises(ValueError, match="unregistered provider"):
        async with app.router.lifespan_context(app):
            pass
    assert len(created) == 1
    assert created[0].is_closed and created[0].closes == 1


@pytest.mark.asyncio
async def test_missing_provider_configuration_registers_no_adapters():
    client = TrackingClient()
    try:
        app = create_app(
            settings=settings(gemini_api_key=SecretStr("synthetic-gemini-key")),
            http_client=client,
            provider_capabilities={"gemini": {"gemini-model": caps()}},
        )
        async with app.router.lifespan_context(app):
            assert app.state.provider_registry.names() == ()
            assert client.requests == 0
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_application_instances_have_separate_repositories():
    first = create_app(settings=settings())
    second = create_app(settings=settings())
    async with first.router.lifespan_context(first), second.router.lifespan_context(second):
        assert first.state.auth_repository is not second.state.auth_repository
        await first.state.auth_repository.create_team(Team("team_a", "Team A"))
        assert await second.state.auth_repository.get_team("team_a") is None
