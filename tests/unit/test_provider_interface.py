"""The adapter contract is tested without credentials or network access."""

from dataclasses import FrozenInstanceError

import pytest

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.providers import (
    ModelCapabilities,
    ProviderAdapter,
    ProviderAuthenticationError,
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderRegistry,
    ProviderServerError,
    ProviderTimeoutError,
)


def capabilities(**changes: bool) -> ModelCapabilities:
    values = {
        "text_chat": True,
        "streaming": True,
        "function_tools": True,
        "streamed_tool_calls": True,
        "json_object_output": True,
        "json_schema_output": True,
        "token_usage_reporting": True,
        "streaming_usage_reporting": True,
    }
    values.update(changes)
    return ModelCapabilities(**values)


class FakeAdapter(ProviderAdapter):
    def __init__(self, name="fake", models=None):
        self._name = name
        self._models = models if models is not None else {"model-a": capabilities()}

    @property
    def name(self) -> str:
        return self._name

    @property
    def model_capabilities(self):
        return self._models

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        self.validate_capabilities(request, model=model)
        return ChatCompletionResponse.model_validate(
            {
                "id": "response-1",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    async def stream(self, request: ChatCompletionRequest, *, model: str):
        self.validate_capabilities(request, model=model)
        for arguments, finish in (("{", None), ('"order_id":"DEMO-1"}', "tool_calls")):
            yield ChatCompletionChunk.model_validate(
                {
                    "id": "chunk-1",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "tool_calls": [{"index": 0, "function": {"arguments": arguments}}]
                            },
                            "finish_reason": finish,
                        }
                    ],
                }
            )


def request(**changes) -> ChatCompletionRequest:
    data = {"model": "auto", "messages": [{"role": "user", "content": "Hello"}]}
    data.update(changes)
    return ChatCompletionRequest.model_validate(data)


def tool():
    return {"type": "function", "function": {"name": "get_order_status"}}


def test_abstract_interface_and_incomplete_subclass_cannot_be_instantiated():
    with pytest.raises(TypeError):
        ProviderAdapter()

    class Incomplete(ProviderAdapter):
        @property
        def name(self):
            return "incomplete"

    with pytest.raises(TypeError):
        Incomplete()


@pytest.mark.asyncio
async def test_complete_uses_concrete_model_without_mutating_request():
    adapter = FakeAdapter()
    original = request()
    response = await adapter.complete(original, model="model-a")
    assert isinstance(response, ChatCompletionResponse)
    assert response.model == "model-a"
    assert original.model == "auto"
    assert adapter.supported_models == frozenset({"model-a"})


@pytest.mark.asyncio
async def test_stream_is_async_iterator_with_partial_tool_arguments():
    adapter = FakeAdapter()
    original = request(stream=True, tools=[tool()])
    chunks = [chunk async for chunk in adapter.stream(original, model="model-a")]
    assert all(isinstance(chunk, ChatCompletionChunk) for chunk in chunks)
    assert [part.choices[0].delta.tool_calls[0].function.arguments for part in chunks] == [
        "{",
        '"order_id":"DEMO-1"}',
    ]
    assert chunks[-1].choices[0].finish_reason == "tool_calls"
    assert original.model == "auto"


def test_capabilities_are_immutable_and_model_specific():
    adapter = FakeAdapter(
        models={
            "model-a": capabilities(),
            "model-b": capabilities(streaming=False),
        }
    )
    with pytest.raises(FrozenInstanceError):
        adapter.model_capabilities["model-a"].streaming = False
    adapter.validate_capabilities(request(stream=True), model="model-a")
    with pytest.raises(ProviderCapabilityError):
        adapter.validate_capabilities(request(stream=True), model="model-b")
    with pytest.raises(ProviderCapabilityError):
        adapter.capabilities_for("unknown-model")


@pytest.mark.parametrize(
    ("changes", "disabled"),
    [
        ({}, "text_chat"),
        ({"stream": True}, "streaming"),
        ({"tools": [tool()]}, "function_tools"),
        ({"stream": True, "tools": [tool()]}, "streamed_tool_calls"),
        ({"response_format": {"type": "json_object"}}, "json_object_output"),
        (
            {
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {"name": "result", "schema": {"type": "object"}},
                }
            },
            "json_schema_output",
        ),
        (
            {"stream": True, "stream_options": {"include_usage": True}},
            "token_usage_reporting",
        ),
        (
            {"stream": True, "stream_options": {"include_usage": True}},
            "streaming_usage_reporting",
        ),
    ],
)
def test_unsupported_features_raise_capability_error(changes, disabled):
    adapter = FakeAdapter(models={"model-a": capabilities(**{disabled: False})})
    with pytest.raises(ProviderCapabilityError):
        adapter.validate_capabilities(request(**changes), model="model-a")


def test_registry_registration_lookup_and_sorted_listing():
    registry = ProviderRegistry()
    second = FakeAdapter("zeta")
    first = FakeAdapter("alpha")
    registry.register(second)
    registry.register(first)
    assert registry.get("alpha") is first
    assert registry.names() == ("alpha", "zeta")
    with pytest.raises(ValueError, match="already registered"):
        registry.register(FakeAdapter("alpha"))


def test_registry_rejects_blank_invalid_and_unknown_names():
    registry = ProviderRegistry()
    with pytest.raises(ValueError, match="blank"):
        registry.register(FakeAdapter(" "))
    with pytest.raises(ValueError, match="lowercase"):
        registry.register(FakeAdapter("Bad Name"))
    with pytest.raises(ValueError, match="blank"):
        registry.get("")
    with pytest.raises(LookupError, match="not registered"):
        registry.get("missing")


@pytest.mark.parametrize(
    ("error_type", "code", "retryable"),
    [
        (ProviderError, "provider_error", False),
        (ProviderRateLimitError, "provider_rate_limited", True),
        (ProviderTimeoutError, "provider_timeout", True),
        (ProviderConnectionError, "provider_connection_error", True),
        (ProviderServerError, "provider_server_error", True),
        (ProviderAuthenticationError, "provider_authentication_error", False),
        (ProviderInvalidRequestError, "provider_invalid_request", False),
        (ProviderCapabilityError, "provider_capability_unsupported", False),
        (ProviderProtocolError, "provider_protocol_error", False),
    ],
)
def test_normalized_error_classification(error_type, code, retryable):
    error = error_type("fake", http_status=429)
    assert isinstance(error, ProviderError)
    assert error.provider == "fake"
    assert error.code == code
    assert error.http_status == 429
    assert error.retryable is retryable
    assert error.safe_message == str(error)


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), True, "5"])
def test_invalid_retry_after_is_rejected(value):
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ProviderRateLimitError("fake", retry_after_seconds=value)


def test_safe_error_message_and_metadata():
    error = ProviderRateLimitError("fake", http_status=429, retry_after_seconds=2.5)
    assert error.retry_after_seconds == 2.5
    assert error.code == "provider_rate_limited"
    assert "token" not in str(error).lower()
    assert "authorization" not in str(error).lower()
