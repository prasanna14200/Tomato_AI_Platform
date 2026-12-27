"""End-to-end gateway contracts with real adapters and mock provider HTTP."""

import asyncio
import json
import socket
from decimal import Decimal

import httpx
import pytest
import uvicorn
from pydantic import SecretStr

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app as _create_app
from services.gateway.routing import ModelProfile, RoutingPolicy
from shared.config import Settings
from tests.support_redis import ProvisioningRedis

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
ADMIN_HEADERS = {"Authorization": "Bearer synthetic-admin-provisioning-key"}
CAPABILITIES = json.dumps(
    {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": False,
        "json_schema_output": False,
        "token_usage_reporting": True,
        "streaming_usage_reporting": True,
    }
)
TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "lookup_order",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    }
]
CALL = {
    "id": "call_1",
    "type": "function",
    "function": {"name": "lookup_order", "arguments": '{"order_id":"DEMO-1"}'},
}


def settings(**changes):
    values = {
        "api_key_pepper": PEPPER,
        "admin_api_key": SecretStr("synthetic-admin-provisioning-key"),
        "gemini_api_key": SecretStr("synthetic-gemini-provider-key"),
        "gemini_model": "gemini-model",
        "gemini_model_capabilities_json": CAPABILITIES,
        "groq_api_key": SecretStr("synthetic-groq-provider-key"),
        "groq_model": "groq-model",
        "groq_model_capabilities_json": CAPABILITIES,
        "enable_eval_hooks": True,
        "eval_default_provider": "gemini",
        "eval_default_model": "gemini-model",
    }
    values.update(changes)
    return Settings(_env_file=None, **values)


def create_app(*, settings: Settings | None = None, redis_client=None, **kwargs):
    configuration = settings or Settings(_env_file=None)
    if configuration.enable_eval_hooks and not configuration.enable_redis_foundation:
        configuration = configuration.model_copy(
            update={
                "enable_redis_foundation": True,
                "redis_url": SecretStr("redis://127.0.0.1:6379/0"),
            }
        )
        if redis_client is None:
            redis_client = ProvisioningRedis()
    return _create_app(settings=configuration, redis_client=redis_client, **kwargs)


def completion(model, *, call=False, content="OK"):
    message = {"role": "assistant", "content": None if call else content}
    if call:
        message["tool_calls"] = [CALL]
    return {
        "id": "completion_1",
        "object": "chat.completion",
        "created": 1,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": "tool_calls" if call else "stop",
            }
        ],
    }


def chunk(model, content, finish=None):
    return {
        "id": "chunk_1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [{"index": 0, "delta": {"content": content}, "finish_reason": finish}],
    }


def upstream(requests, *, controlled_stream=None):
    def handle(request):
        requests.append(request)
        body = json.loads(request.content)
        model = body["model"]
        if body["messages"][0].get("content") == "rate":
            return httpx.Response(
                429,
                headers={"retry-after": "2"},
                json={"error": "synthetic-sensitive-provider-marker"},
            )
        if body.get("stream"):
            if controlled_stream is not None:
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    stream=controlled_stream,
                )
            payload = (
                f"data: {json.dumps(chunk(model, 'first'))}\n\n"
                f"data: {json.dumps(chunk(model, ' second', 'stop'))}\n\n"
                "data: [DONE]\n\n"
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=payload)
        wants_tool = body.get("tools") and not any(
            message["role"] == "tool" for message in body["messages"]
        )
        return httpx.Response(200, json=completion(model, call=bool(wants_tool)))

    return httpx.MockTransport(handle)


def chat(model, **changes):
    return {
        "model": model,
        "messages": [{"role": "user", "content": "Check DEMO-1"}],
        **changes,
    }


@pytest.mark.asyncio
async def test_configured_gateway_full_mock_workflow():
    requests = []
    async with httpx.AsyncClient(transport=upstream(requests)) as provider_client:
        app = create_app(settings=settings(), http_client=provider_client, legacy_eval_compat=True)
        async with app.router.lifespan_context(app):
            assert app.state.http_client is provider_client
            assert app.state.provider_registry.names() == ("gemini", "groq")
            assert requests == []  # Startup does not contact a provider.
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                assert (await client.get("/health/live")).status_code == 200
                assert (await client.get("/health/ready")).status_code == 200
                assert (await client.get("/api/eval/providers")).json() == {
                    "providers": ["gemini", "groq"]
                }
                first = await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
                second = await client.post(
                    "/api/eval/team", json={"rpm": 2}, headers=ADMIN_HEADERS
                )
                assert first.status_code == second.status_code == 200
                assert first.headers["cache-control"] == "no-store"
                keys = [first.json()["api_key"], second.json()["api_key"]]
                assert keys[0] != keys[1]
                identities = [await app.state.auth_service.authenticate(key) for key in keys]
                assert identities[0].team_id != identities[1].team_id
                assert app.state.eval_policy_store.get(identities[1].team_id).rpm == 2
                assert requests == []  # Provisioning does not contact a provider.

                for model, expected in (("auto", "gemini-model"), ("groq-model", "groq-model")):
                    result = await client.post(
                        "/v1/chat/completions",
                        json=chat(model),
                        headers={"Authorization": f"Bearer {keys[0]}"},
                    )
                    assert result.status_code == 200
                    assert result.json()["model"] == expected
                    assert result.json()["choices"][0]["message"]["content"] == "OK"

                for model in ("gemini-model", "groq-model"):
                    headers = {"Authorization": f"Bearer {keys[1]}"}
                    streamed = await client.post(
                        "/v1/chat/completions", json=chat(model, stream=True), headers=headers
                    )
                    assert streamed.status_code == 200
                    assert streamed.headers["content-type"].startswith("text/event-stream")
                    events = [
                        line[6:] for line in streamed.text.splitlines() if line.startswith("data: ")
                    ]
                    assert [json.loads(item)["model"] for item in events[:-1]] == [model, model]
                    assert events[-1] == "[DONE]"

                    first_turn = await client.post(
                        "/v1/chat/completions", json=chat(model, tools=TOOLS), headers=headers
                    )
                    assert first_turn.status_code == 200
                    assistant = first_turn.json()["choices"][0]["message"]
                    assert assistant["tool_calls"] == [CALL]
                    next_turn = chat(
                        model,
                        messages=[
                            {"role": "user", "content": "Check DEMO-1"},
                            assistant,
                            {"role": "tool", "tool_call_id": CALL["id"], "content": "pending"},
                        ],
                    )
                    followup = await client.post(
                        "/v1/chat/completions", json=next_turn, headers=headers
                    )
                    assert followup.status_code == 200
                    assert followup.json()["choices"][0]["message"]["content"] == "OK"

                invalid = await client.post(
                    "/v1/chat/completions",
                    json=chat("auto"),
                    headers={"Authorization": "Bearer tomato_" + "A" * 43},
                )
                assert invalid.status_code == 401
                before = len(requests)
                invalid_schema = await client.post(
                    "/v1/chat/completions",
                    json=chat("auto", unexpected_field="synthetic-sensitive-input-marker"),
                    headers={"Authorization": f"Bearer {keys[0]}"},
                )
                unsupported = await client.post(
                    "/v1/chat/completions",
                    json=chat("auto", response_format={"type": "json_object"}),
                    headers={"Authorization": f"Bearer {keys[0]}"},
                )
                assert invalid_schema.status_code == unsupported.status_code == 400
                assert len(requests) == before
                assert "synthetic-sensitive-input-marker" not in invalid_schema.text
                rate = await client.post(
                    "/v1/chat/completions",
                    json={"model": "auto", "messages": [{"role": "user", "content": "rate"}]},
                    headers={"Authorization": f"Bearer {keys[0]}"},
                )
                assert rate.status_code == 429 and rate.headers["retry-after"] == "2"
                assert "synthetic-sensitive-provider-marker" not in rate.text
                assert requests and all(
                    keys[0] not in str(request.headers) and keys[1] not in str(request.headers)
                    for request in requests
                )
        assert not provider_client.is_closed  # Injected client remains caller-owned.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        None,
        '{"text_chat": true}',
        '{"sensitive": "synthetic-sensitive-capability-marker"',
        CAPABILITIES[:-1] + ', "unexpected": true}',
        CAPABILITIES.replace('"text_chat": true', '"text_chat": 1'),
    ],
    ids=["missing", "incomplete", "malformed", "unexpected", "non-boolean"],
)
async def test_invalid_operator_capabilities_fail_closed_without_network(bad, caplog):
    requests = []
    configured = settings(
        gemini_model_capabilities_json=bad,
        groq_model_capabilities_json=bad,
    )
    async with httpx.AsyncClient(transport=upstream(requests)) as provider_client:
        app = create_app(settings=configured, http_client=provider_client)
        async with app.router.lifespan_context(app):
            assert app.state.provider_registry.names() == ()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                assert (await client.get("/api/eval/providers")).json() == {"providers": []}
                assert (
                    await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
                ).status_code == 503
            assert requests == []
    assert "synthetic-sensitive-capability-marker" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_model", ["   ", "auto"])
async def test_invalid_configured_model_preserves_bootstrap(bad_model):
    app = create_app(settings=settings(gemini_model=bad_model))
    async with app.router.lifespan_context(app):
        assert app.state.provider_registry.names() == ("groq",)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/health/ready")).status_code == 200
            assert (
                await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
            ).status_code == 503


@pytest.mark.asyncio
async def test_whitespace_provider_credential_does_not_register_provider():
    app = create_app(settings=settings(gemini_api_key=SecretStr("   ")))
    async with app.router.lifespan_context(app):
        assert app.state.provider_registry.names() == ("groq",)
        assert app.state.eval_default_target is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"eval_default_provider": "unregistered"},
        {"eval_default_model": "unsupported-model"},
    ],
)
async def test_unregistered_evaluation_default_is_not_retained_in_app_state(overrides):
    app = create_app(settings=settings(**overrides))
    async with app.router.lifespan_context(app):
        assert app.state.eval_default_target is None
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (
                await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
            ).status_code == 503


@pytest.mark.asyncio
async def test_default_factory_reads_trusted_environment_without_startup_network(monkeypatch):
    values = {
        "API_KEY_PEPPER": "synthetic-pepper-material-32-bytes-long",
        "ADMIN_API_KEY": "synthetic-admin-provisioning-key",
        "GEMINI_API_KEY": "synthetic-gemini-provider-key",
        "GEMINI_MODEL": "gemini-model",
        "GEMINI_MODEL_CAPABILITIES_JSON": CAPABILITIES,
        "GROQ_API_KEY": "synthetic-groq-provider-key",
        "GROQ_MODEL": "groq-model",
        "GROQ_MODEL_CAPABILITIES_JSON": CAPABILITIES,
        "ENABLE_EVAL_HOOKS": "true",
        "EVAL_DEFAULT_PROVIDER": "gemini",
        "EVAL_DEFAULT_MODEL": "gemini-model",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    app = create_app()
    async with app.router.lifespan_context(app):
        assert app.state.provider_registry.names() == ("gemini", "groq")
        assert app.state.eval_default_target.provider == "gemini"
        assert app.state.eval_default_target.model == "gemini-model"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/api/eval/providers")).json() == {
                "providers": ["gemini", "groq"]
            }
            assert (
                await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
            ).status_code == 503
    assert app.state.http_client.is_closed


@pytest.mark.asyncio
async def test_disabled_evaluation_routes_with_configured_providers():
    configured = settings().model_copy(update={"enable_eval_hooks": False})
    async with httpx.AsyncClient(transport=upstream([])) as provider_client:
        app = create_app(settings=configured, http_client=provider_client)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                assert (await client.get("/api/eval/providers")).status_code == 404
                assert (await client.post("/api/eval/team", json={})).status_code == 404


@pytest.mark.asyncio
async def test_local_uvicorn_socket_streams_incrementally_and_closes_owned_client():
    release = asyncio.Event()
    stream_closed = asyncio.Event()
    clients = []
    requests = []

    class ControlledStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield f"data: {json.dumps(chunk('gemini-model', 'first'))}\n\n".encode()
            await release.wait()
            yield (
                f"data: {json.dumps(chunk('gemini-model', ' second', 'stop'))}\n\ndata: [DONE]\n\n"
            ).encode()

        async def aclose(self):
            stream_closed.set()

    def factory():
        client = httpx.AsyncClient(
            transport=upstream(requests, controlled_stream=ControlledStream())
        )
        clients.append(client)
        return client

    gemini_target = ResolvedTarget("gemini", "gemini-model")
    groq_target = ResolvedTarget("groq", "groq-model")
    app = create_app(
        settings=settings(),
        client_factory=factory,
        evaluation_routing_policy=RoutingPolicy("cheapest"),
        model_profiles={
            gemini_target: ModelProfile(
                gemini_target,
                Decimal("1"),
                Decimal("1"),
                metadata_provenance="synthetic-loopback",
            ),
            groq_target: ModelProfile(
                groq_target,
                Decimal("2"),
                Decimal("2"),
                metadata_provenance="synthetic-loopback",
            ),
        },
    )
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    started = asyncio.Event()

    class SignaledServer(uvicorn.Server):
        async def startup(self, sockets=None):
            await super().startup(sockets=sockets)
            started.set()

    server = SignaledServer(uvicorn.Config(app, log_level="error", lifespan="on"))
    server_task = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        async with asyncio.timeout(5):
            await started.wait()
        assert server.started
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
            assert (await client.get("/health/live")).json() == {"status": "live"}
            assert (await client.get("/health/ready")).json()["scope"] == "bootstrap"
            assert (await client.get("/api/eval/providers")).json() == {
                "providers": ["gemini", "groq"]
            }
            issued = await client.post("/api/eval/team", json={}, headers=ADMIN_HEADERS)
            assert issued.status_code == 200
            key = issued.json()["api_key"]
            headers = {"Authorization": f"Bearer {key}"}
            assert (await client.post("/v1/chat/completions", json=chat("auto"))).status_code == 401
            normal = await client.post("/v1/chat/completions", json=chat("auto"), headers=headers)
            assert normal.status_code == 200 and normal.json()["model"] == "gemini-model"
            async with client.stream(
                "POST", "/v1/chat/completions", json=chat("auto", stream=True), headers=headers
            ) as response:
                assert response.status_code == 200
                assert response.headers["content-type"].startswith("text/event-stream")
                lines = response.aiter_lines()
                async with asyncio.timeout(5):
                    first = await anext(lines)
                assert json.loads(first[6:])["choices"][0]["delta"]["content"] == "first"
                assert not release.is_set()
                release.set()
                async with asyncio.timeout(5):
                    remaining = [line async for line in lines if line.startswith("data: ")]
                assert remaining[-1] == "data: [DONE]"
        assert stream_closed.is_set()
    finally:
        release.set()
        server.should_exit = True
        try:
            async with asyncio.timeout(5):
                await server_task
        finally:
            listener.close()
    assert len(clients) == 1 and clients[0].is_closed
