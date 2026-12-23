"""Real Gemini/Groq adapters over mock HTTP, through the authenticated gateway."""

import json
from contextlib import asynccontextmanager

import httpx
import pytest
from pydantic import SecretStr
from test_chat_tool_calling import call, tool

from services.gateway.api.schemas import ChatCompletionRequest
from services.gateway.auth.models import Team
from services.gateway.auth.repository import InMemoryAuthRepository
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.main import create_app
from services.gateway.providers import GeminiAdapter, GroqAdapter, ModelCapabilities
from services.gateway.providers.registry import ProviderRegistry
from shared.config import Settings

PEPPER = SecretStr("synthetic-pepper-material-32-bytes-long")
PROVIDER_KEY = "synthetic-provider-key"
MARKER = "synthetic-sensitive-provider-detail"
ADAPTERS = [GeminiAdapter, GroqAdapter]


def capabilities(*, tools=True):
    return ModelCapabilities(
        text_chat=True,
        streaming=True,
        function_tools=tools,
        streamed_tool_calls=tools,
        json_object_output=True,
        json_schema_output=True,
        token_usage_reporting=True,
        streaming_usage_reporting=True,
    )


def completion(model, *, tool_calls=None, usage=None, content=None):
    message = {"role": "assistant", "content": content}
    if tool_calls is not None:
        message["tool_calls"] = tool_calls
    data = {
        "id": "completion_1",
        "object": "chat.completion",
        "created": 1,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": "tool_calls" if tool_calls else "stop",
            }
        ],
    }
    if usage is not None:
        data["usage"] = usage
    return data


def event(data):
    return f"data: {json.dumps(data)}\n\n".encode()


def stream_chunk(model, *, delta=None, finish=None, usage=None):
    data = {
        "id": "chunk_1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": model,
        "choices": [] if delta is None else [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    if usage is not None:
        data["usage"] = usage
    return data


@asynccontextmanager
async def gateway(adapter_type, handler, *, tools=True):
    name = adapter_type.__name__.removesuffix("Adapter").lower()
    model = f"synthetic-{name}-model"
    upstream_requests = []

    def record(request):
        upstream_requests.append(request)
        return handler(request, model)

    async with httpx.AsyncClient(transport=httpx.MockTransport(record)) as upstream_client:
        adapter = adapter_type(
            upstream_client, SecretStr(PROVIDER_KEY), {model: capabilities(tools=tools)}
        )
        registry = ProviderRegistry()
        registry.register(adapter)
        repository = InMemoryAuthRepository()
        await repository.create_team(Team("team_a", "Team A"))
        app = create_app(
            settings=Settings(_env_file=None, api_key_pepper=PEPPER),
            auth_repository=repository,
            provider_registry=registry,
            team_defaults={"team_a": ResolvedTarget(name, model)},
            http_client=upstream_client,
        )
        async with app.router.lifespan_context(app):
            issued = await app.state.auth_service.issue_key("team_a")
            team_key = issued.reveal_for_delivery()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as gateway_client:
                yield gateway_client, team_key, model, upstream_requests, upstream_client
        assert not upstream_client.is_closed


def headers(team_key):
    return {"Authorization": f"Bearer {team_key}"}


def request(model="auto", **changes):
    data = {
        "model": model,
        "messages": [{"role": "user", "content": "Refund status for A-1?"}],
        "tools": [tool()],
        "tool_choice": "auto",
    }
    data.update(changes)
    return data


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
@pytest.mark.parametrize("choice", ["auto", "none", "required", "named"])
async def test_tool_definitions_and_choices_reach_upstream_without_team_metadata(
    adapter_type, choice
):
    selected = (
        {"type": "function", "function": {"name": "get_refund_status"}}
        if choice == "named"
        else choice
    )

    def handler(_sent, model):
        return httpx.Response(200, json=completion(model, content="No tool needed"))

    async with gateway(adapter_type, handler) as (client, key, model, outgoing, shared):
        original = request(tools=[tool(), tool("lookup_other")], tool_choice=selected)
        snapshot = json.loads(json.dumps(original))
        result = await client.post("/v1/chat/completions", json=original, headers=headers(key))
        assert result.status_code == 200
        assert original == snapshot
        assert len(outgoing) == 1
        sent = outgoing[0]
        upstream = json.loads(sent.content)
        assert upstream["model"] == model
        assert upstream["tools"] == original["tools"]
        assert upstream["tool_choice"] == selected
        assert sent.headers["authorization"] == f"Bearer {PROVIDER_KEY}"
        assert key not in sent.content.decode() and key not in str(sent.headers)
        assert "team_a" not in sent.content.decode()
        assert not shared.is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
@pytest.mark.parametrize("count", [1, 2])
async def test_multiturn_tool_roundtrip_preserves_ids_arguments_and_usage(adapter_type, count):
    calls = [
        call(f"call_{index}", arguments=f'{{"order_id":"A-{index}"}}') for index in range(count)
    ]
    observed = []

    def handler(sent, model):
        payload = json.loads(sent.content)
        observed.append(payload)
        if len(observed) == 1:
            return httpx.Response(
                200,
                json=completion(
                    model,
                    tool_calls=calls,
                    usage={"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
                ),
            )
        return httpx.Response(200, json=completion(model, content="Synthetic refund is pending"))

    async with gateway(adapter_type, handler) as (client, key, _model, outgoing, shared):
        first_request = request()
        first = await client.post("/v1/chat/completions", json=first_request, headers=headers(key))
        assert first.status_code == 200
        first_body = first.json()
        message = first_body["choices"][0]["message"]
        assert message["content"] is None
        assert first_body["choices"][0]["finish_reason"] == "tool_calls"
        assert first_body["usage"] == {
            "prompt_tokens": 2,
            "completion_tokens": 3,
            "total_tokens": 5,
        }
        assert message["tool_calls"] == calls

        # The application supplies synthetic results; the gateway never executes a function.
        tool_results = [
            {"role": "tool", "tool_call_id": item["id"], "content": "pending"}
            for item in message["tool_calls"]
        ]
        next_request = request(
            messages=[
                first_request["messages"][0],
                message,
                *tool_results,
            ]
        )
        second = await client.post("/v1/chat/completions", json=next_request, headers=headers(key))
        assert second.status_code == 200
        assert second.json()["choices"][0]["message"]["content"] == ("Synthetic refund is pending")
        assert "usage" not in second.json()
        assert observed[1]["messages"][1]["content"] is None
        assert observed[1]["messages"][1]["tool_calls"] == calls
        assert [item["tool_call_id"] for item in observed[1]["messages"][2:]] == [
            item["id"] for item in calls
        ]
        assert len(outgoing) == 2
        assert all(key not in sent.content.decode() for sent in outgoing)
        assert not shared.is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
async def test_streamed_interleaved_tool_call_fragments_reach_gateway_sse(adapter_type):
    seen = []

    def handler(sent, model):
        seen.append(json.loads(sent.content))
        if len(seen) == 2:
            return httpx.Response(
                200, json=completion(model, content="Synthetic refund is pending")
            )
        parts = [
            stream_chunk(model, delta={"role": "assistant"}),
            stream_chunk(
                model,
                delta={
                    "tool_calls": [
                        {
                            "index": 0,
                            "id": "call_0",
                            "type": "function",
                            "function": {"name": "get_refund_status", "arguments": '{"order_id":'},
                        },
                        {
                            "index": 1,
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "get_refund_status", "arguments": '{"order_id":'},
                        },
                    ]
                },
            ),
            stream_chunk(
                model, delta={"tool_calls": [{"index": 1, "function": {"arguments": '"B-1"}'}}]}
            ),
            stream_chunk(
                model,
                delta={"tool_calls": [{"index": 0, "function": {"arguments": '"A-1"}'}}]},
                finish="tool_calls",
            ),
            stream_chunk(
                model,
                usage={"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
            ),
        ]
        return httpx.Response(
            200,
            content=b"".join(event(part) for part in parts) + b"data: [DONE]\n\n",
            headers={"content-type": "text/event-stream"},
        )

    async with gateway(adapter_type, handler) as (client, key, _model, outgoing, shared):
        result = await client.post(
            "/v1/chat/completions",
            json=request(stream=True, stream_options={"include_usage": True}),
            headers=headers(key),
        )
        assert result.status_code == 200
        frames = [part for part in result.text.split("\n\n") if part]
        assert len(frames) == 6 and frames[-1] == "data: [DONE]"
        data = [json.loads(part[6:]) for part in frames[:-1]]
        assert data[0]["choices"][0]["delta"]["role"] == "assistant"
        calls = data[1]["choices"][0]["delta"]["tool_calls"]
        assert [item["index"] for item in calls] == [0, 1]
        assert [item["id"] for item in calls] == ["call_0", "call_1"]
        assert calls[0]["function"]["arguments"] == '{"order_id":'
        assert data[2]["choices"][0]["delta"]["tool_calls"][0]["index"] == 1
        assert data[3]["choices"][0]["delta"]["tool_calls"][0]["index"] == 0
        assert data[3]["choices"][0]["finish_reason"] == "tool_calls"
        assert data[4]["choices"] == [] and data[4]["usage"]["total_tokens"] == 5
        assert result.text.count("data: [DONE]") == 1
        assembled = [
            call("call_0", arguments='{"order_id":"A-1"}'),
            call("call_1", arguments='{"order_id":"B-1"}'),
        ]
        followup = request(
            messages=[
                {"role": "user", "content": "Refund status for A-1?"},
                {"role": "assistant", "content": None, "tool_calls": assembled},
                {"role": "tool", "tool_call_id": "call_0", "content": "pending"},
                {"role": "tool", "tool_call_id": "call_1", "content": "pending"},
            ]
        )
        final = await client.post("/v1/chat/completions", json=followup, headers=headers(key))
        assert final.status_code == 200
        assert final.json()["choices"][0]["message"]["content"] == ("Synthetic refund is pending")
        assert seen[1]["messages"][1]["tool_calls"] == assembled
        assert [item["tool_call_id"] for item in seen[1]["messages"][2:]] == [
            "call_0",
            "call_1",
        ]
        assert len(outgoing) == 2 and not shared.is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
async def test_unsupported_tools_and_invalid_requests_never_reach_provider(adapter_type):
    def handler(_sent, _model):
        raise AssertionError("provider must not be invoked")

    async with gateway(adapter_type, handler, tools=False) as (client, key, _model, outgoing, _):
        for payload, status in [
            (request(), 400),
            (request(tools=[tool(), tool()]), 400),
            (request(tool_choice={"type": "function", "function": {"name": "unknown"}}), 400),
            (request(messages=[{"role": "tool", "content": "pending"}]), 400),
        ]:
            result = await client.post("/v1/chat/completions", json=payload, headers=headers(key))
            assert result.status_code == status and set(result.json()) == {"error"}
        missing_auth = await client.post("/v1/chat/completions", json=request())
        assert missing_auth.status_code == 401
        assert outgoing == []


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
@pytest.mark.parametrize(
    "bad_call",
    [
        call(call_id=""),
        {"type": "function", "function": {"name": "get_refund_status", "arguments": "{}"}},
        call(arguments=42),
    ],
)
async def test_malformed_upstream_tool_call_is_sanitized_protocol_error(adapter_type, bad_call):
    def handler(_sent, model):
        return httpx.Response(
            200,
            json=completion(model, tool_calls=[bad_call], content=None) | {"private": MARKER},
        )

    async with gateway(adapter_type, handler) as (client, key, _model, outgoing, _):
        result = await client.post("/v1/chat/completions", json=request(), headers=headers(key))
        assert result.status_code == 502
        assert result.json()["error"]["code"] == "provider_protocol_error"
        assert MARKER not in result.text and key not in result.text
        assert len(outgoing) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
async def test_adapter_does_not_mutate_validated_tool_request(adapter_type):
    model = "synthetic-model"

    def handler(sent):
        assert json.loads(sent.content)["model"] == model
        return httpx.Response(200, json=completion(model, content="OK"))

    value = ChatCompletionRequest.model_validate(request())
    snapshot = value.model_dump(mode="json", by_alias=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = adapter_type(client, SecretStr(PROVIDER_KEY), {model: capabilities()})
        await adapter.complete(value, model=model)
    assert value.model_dump(mode="json", by_alias=True) == snapshot
    assert value.model == "auto"


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
async def test_streamed_tool_protocol_failure_has_safe_terminal_event(adapter_type, caplog):
    def handler(_sent, model):
        valid = stream_chunk(
            model,
            delta={
                "role": "assistant",
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "call_0",
                        "type": "function",
                        "function": {"name": "get_refund_status", "arguments": "{"},
                    }
                ],
            },
        )
        invalid = stream_chunk(
            model,
            delta={"tool_calls": [{"index": 0, "function": {"arguments": 42, "private": MARKER}}]},
        )
        return httpx.Response(
            200,
            content=event(valid) + event(invalid) + b"data: [DONE]\n\n",
            headers={"content-type": "text/event-stream"},
        )

    async with gateway(adapter_type, handler) as (client, key, _model, outgoing, _):
        result = await client.post(
            "/v1/chat/completions", json=request(stream=True), headers=headers(key)
        )
        assert result.status_code == 200
        assert "event: error" in result.text
        assert "[DONE]" not in result.text
        assert MARKER not in result.text and MARKER not in caplog.text
        assert len(outgoing) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter_type", ADAPTERS)
async def test_provider_error_body_and_team_key_stay_out_of_http_error(adapter_type, caplog):
    def handler(_sent, _model):
        return httpx.Response(500, text=MARKER)

    async with gateway(adapter_type, handler) as (client, key, _model, outgoing, _):
        result = await client.post("/v1/chat/completions", json=request(), headers=headers(key))
        assert result.status_code == 502
        assert result.json()["error"]["code"] == "provider_server_error"
        assert MARKER not in result.text and MARKER not in caplog.text
        assert key not in result.text
        assert len(outgoing) == 1
