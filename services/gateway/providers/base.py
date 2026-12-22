"""Async contract shared by future provider adapters and the routing layer."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
    JSONObjectResponseFormat,
    JSONSchemaResponseFormat,
)

from .errors import ProviderCapabilityError


@dataclass(frozen=True, slots=True)
class ModelCapabilities:
    """Declared support for one concrete model; values require live verification."""

    text_chat: bool
    streaming: bool
    function_tools: bool
    streamed_tool_calls: bool
    json_object_output: bool
    json_schema_output: bool
    token_usage_reporting: bool
    streaming_usage_reporting: bool


class ProviderAdapter(ABC):
    """A provider integration with an injected, reusable HTTP client.

    Future concrete adapters should accept an HTTPX AsyncClient from their owner.
    The owner closes it at service shutdown. Adapters never authorize teams or
    receive team credentials. The model argument is the concrete routed model;
    implementations must not mutate request.model or any other request field.

    Usage flags describe reporting support, not a guarantee of per-response usage.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Stable lowercase provider identifier."""

    @property
    @abstractmethod
    def model_capabilities(self) -> Mapping[str, ModelCapabilities]:
        """Declared capabilities keyed by concrete provider model identifier."""

    @property
    def supported_models(self) -> frozenset[str]:
        return frozenset(self.model_capabilities)

    def capabilities_for(self, model: str) -> ModelCapabilities:
        try:
            return self.model_capabilities[model]
        except KeyError:
            raise ProviderCapabilityError(self.name) from None

    def validate_capabilities(self, request: ChatCompletionRequest, *, model: str) -> None:
        """Reject requested features the selected model does not advertise.

        Non-stream usage is optional in the request contract, so its capability
        flag is informational. Explicit streaming usage requests are enforced.
        """
        caps = self.capabilities_for(model)
        uses_tools = bool(request.tools)
        may_stream_tools = uses_tools and request.tool_choice != "none"
        format_ = request.response_format
        supported = (
            caps.text_chat
            and (not request.stream or caps.streaming)
            and (not uses_tools or caps.function_tools)
            and (not request.stream or not may_stream_tools or caps.streamed_tool_calls)
            and (not isinstance(format_, JSONObjectResponseFormat) or caps.json_object_output)
            and (not isinstance(format_, JSONSchemaResponseFormat) or caps.json_schema_output)
            and (
                request.stream_options is None
                or not request.stream_options.include_usage
                or (caps.token_usage_reporting and caps.streaming_usage_reporting)
            )
        )
        if not supported:
            raise ProviderCapabilityError(self.name)

    @abstractmethod
    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        """Return one normalized response; caller uses ``await``."""

    @abstractmethod
    def stream(
        self, request: ChatCompletionRequest, *, model: str
    ) -> AsyncIterator[ChatCompletionChunk]:
        """Return an async iterator; subclasses may use async generators."""
