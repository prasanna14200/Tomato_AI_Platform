"""Gemini adapter for the documented OpenAI-compatible endpoint.

Model identifiers and capabilities are supplied by configuration, not inferred.
"""

from collections.abc import AsyncIterator, Mapping
from contextlib import aclosing
from types import MappingProxyType

import httpx
from pydantic import SecretStr

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)

from .base import ModelCapabilities, ProviderAdapter
from .errors import ProviderInvalidRequestError
from .transport import ProviderTransport

GEMINI_CHAT_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"


class GeminiAdapter(ProviderAdapter):
    """Configured Gemini adapter using an application-owned AsyncClient."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        model_capabilities: Mapping[str, ModelCapabilities],
    ) -> None:
        if not model_capabilities or any(
            not isinstance(model, str)
            or not model.strip()
            or not isinstance(caps, ModelCapabilities)
            for model, caps in model_capabilities.items()
        ):
            raise ValueError("explicit model capabilities are required")
        self._model_capabilities = MappingProxyType(dict(model_capabilities))
        self._transport = ProviderTransport(self.name, GEMINI_CHAT_URL, client, api_key)

    @property
    def name(self) -> str:
        return "gemini"

    @property
    def model_capabilities(self) -> Mapping[str, ModelCapabilities]:
        return self._model_capabilities

    async def complete(
        self, request: ChatCompletionRequest, *, model: str
    ) -> ChatCompletionResponse:
        if request.stream or request.stream_options is not None:
            raise ProviderInvalidRequestError(self.name)
        self.validate_capabilities(request, model=model)
        return await self._transport.complete(request, model=model)

    async def stream(
        self, request: ChatCompletionRequest, *, model: str
    ) -> AsyncIterator[ChatCompletionChunk]:
        effective = request.model_copy(update={"stream": True})
        self.validate_capabilities(effective, model=model)
        async with aclosing(self._transport.stream(effective, model=model)) as chunks:
            async for chunk in chunks:
                yield chunk
