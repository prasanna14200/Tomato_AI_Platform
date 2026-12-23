"""One provider call per authenticated non-streaming request."""

import asyncio

import pytest

from services.gateway.api.schemas import ChatCompletionRequest, ChatCompletionResponse
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.chat.errors import ChatConfigurationError, ChatRequestError
from services.gateway.chat.resolver import ModelResolver, ResolvedTarget
from services.gateway.chat.service import ChatService
from services.gateway.providers.base import ModelCapabilities, ProviderAdapter
from services.gateway.providers.errors import ProviderCapabilityError, ProviderServerError
from services.gateway.providers.registry import ProviderRegistry


def capabilities(**changes):
    values = dict(
        text_chat=True,
        streaming=False,
        function_tools=True,
        streamed_tool_calls=False,
        json_object_output=True,
        json_schema_output=False,
        token_usage_reporting=True,
        streaming_usage_reporting=False,
    )
    values.update(changes)
    return ModelCapabilities(**values)


class FakeAdapter(ProviderAdapter):
    def __init__(self, name, model, response=None, failure=None, caps=None):
        self._name = name
        self._models = {model: caps or capabilities()}
        self.response = response
        self.failure = failure
        self.calls = []

    @property
    def name(self):
        return self._name

    @property
    def model_capabilities(self):
        return self._models

    async def complete(self, request, *, model):
        self.calls.append((request, model))
        if self.failure is not None:
            raise self.failure
        return self.response or response(model)

    async def stream(self, request, *, model):
        if False:
            yield None


def response(model, *, usage=None, tool_call=False):
    message = {"role": "assistant", "content": "OK"}
    finish_reason = "stop"
    if tool_call:
        message = {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": '{"id":"1"}'},
                }
            ],
        }
        finish_reason = "tool_calls"
    data = {
        "id": "response_1",
        "object": "chat.completion",
        "created": 1,
        "model": model,
        "choices": [{"index": 0, "message": message, "finish_reason": finish_reason}],
    }
    if usage is not None:
        data["usage"] = usage
    return ChatCompletionResponse.model_validate(data)


def request(model="auto", **changes):
    data = {"model": model, "messages": [{"role": "user", "content": "Hello"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def setup(adapters, defaults=None):
    registry = ProviderRegistry()
    for adapter in adapters:
        registry.register(adapter)
    resolver = ModelResolver(registry, defaults or {})
    return ChatService(registry, resolver)


TEAM = AuthenticatedTeam(team_id="team_a", team_name="Team A", key_id="key_1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("requested", "expected_provider"),
    [("gemini-model", "gemini"), ("groq-model", "groq"), ("auto", "groq"), ("unknown", "groq")],
)
async def test_explicit_auto_and_unknown_call_exactly_one_provider(requested, expected_provider):
    gemini = FakeAdapter("gemini", "gemini-model")
    groq = FakeAdapter("groq", "groq-model")
    service = setup([gemini, groq], {"team_a": ResolvedTarget("groq", "groq-model")})
    original = request(requested)
    result = await service.complete(original, team=TEAM)
    selected = gemini if expected_provider == "gemini" else groq
    unselected = groq if selected is gemini else gemini
    assert result.model == selected.calls[0][1]
    assert selected.calls == [(original, result.model)]
    assert unselected.calls == []
    assert original.model == requested
    assert not hasattr(original, "api_key")
    assert selected.calls[0][0] is original


@pytest.mark.asyncio
async def test_usage_tool_call_and_response_format_are_preserved():
    usage = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5}
    tool_response = response("gemini-model", usage=usage, tool_call=True)
    provider = FakeAdapter("gemini", "gemini-model", response=tool_response)
    service = setup([provider])
    original = request(
        "gemini-model",
        tools=[{"type": "function", "function": {"name": "lookup"}}],
        response_format={"type": "json_object"},
    )
    result = await service.complete(original, team=TEAM)
    assert result is tool_response
    assert result.usage.total_tokens == 5
    assert result.choices[0].message.tool_calls[0].function.arguments == '{"id":"1"}'
    assert provider.calls[0][0].response_format.type == "json_object"


@pytest.mark.asyncio
async def test_missing_usage_remains_missing():
    provider = FakeAdapter("groq", "groq-model", response=response("groq-model"))
    result = await setup([provider]).complete(request("groq-model"), team=TEAM)
    assert result.usage is None
    assert "usage" not in result.model_fields_set


@pytest.mark.asyncio
async def test_unsupported_capability_rejected_before_adapter_call():
    provider = FakeAdapter("groq", "groq-model", caps=capabilities(json_schema_output=False))
    service = setup([provider])
    structured = request(
        "groq-model",
        response_format={
            "type": "json_schema",
            "json_schema": {"name": "answer", "schema": {"type": "object"}},
        },
    )
    with pytest.raises(ProviderCapabilityError):
        await service.complete(structured, team=TEAM)
    assert provider.calls == []


@pytest.mark.asyncio
async def test_provider_failure_has_no_fallback_and_cancellation_propagates():
    gemini = FakeAdapter("gemini", "gemini-model", failure=ProviderServerError("gemini"))
    groq = FakeAdapter("groq", "groq-model")
    service = setup([gemini, groq])
    with pytest.raises(ProviderServerError):
        await service.complete(request("gemini-model"), team=TEAM)
    assert len(gemini.calls) == 1 and groq.calls == []
    cancelled = FakeAdapter("gemini", "gemini-model", failure=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await setup([cancelled]).complete(request("gemini-model"), team=TEAM)


@pytest.mark.asyncio
async def test_stream_and_missing_default_never_call_provider():
    provider = FakeAdapter("gemini", "gemini-model")
    service = setup([provider])
    with pytest.raises(ChatRequestError):
        await service.complete(request("gemini-model", stream=True), team=TEAM)
    with pytest.raises(ChatConfigurationError):
        await service.complete(request("unknown"), team=TEAM)
    assert provider.calls == []
