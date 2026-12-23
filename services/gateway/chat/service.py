"""One authenticated provider operation per chat request."""

import logging
from collections.abc import AsyncIterator

from services.gateway.api.schemas import (
    ChatCompletionChunk,
    ChatCompletionRequest,
    ChatCompletionResponse,
)
from services.gateway.auth.models import AuthenticatedTeam
from services.gateway.providers.registry import ProviderRegistry

from .errors import ChatConfigurationError, ChatRequestError
from .resolver import ModelResolver

_logger = logging.getLogger("tomato.gateway")


class ChatService:
    def __init__(self, registry: ProviderRegistry, resolver: ModelResolver) -> None:
        self._registry = registry
        self._resolver = resolver

    async def complete(
        self, request: ChatCompletionRequest, *, team: AuthenticatedTeam
    ) -> ChatCompletionResponse:
        if request.stream:
            raise ChatRequestError
        target = self._resolver.resolve(request, team=team)
        try:
            adapter = self._registry.get(target.provider)
        except LookupError:
            raise ChatConfigurationError from None
        adapter.validate_capabilities(request, model=target.model)
        return await adapter.complete(request, model=target.model)

    async def stream(
        self, request: ChatCompletionRequest, *, team: AuthenticatedTeam
    ) -> AsyncIterator[ChatCompletionChunk]:
        """Resolve and validate before yielding; always close the delegated stream."""
        target = self._resolver.resolve(request, team=team)
        try:
            adapter = self._registry.get(target.provider)
        except LookupError:
            raise ChatConfigurationError from None
        adapter.validate_capabilities(request, model=target.model)
        chunks = adapter.stream(request, model=target.model)
        try:
            async for chunk in chunks:
                yield chunk
        except BaseException:
            try:
                await chunks.aclose()
            except Exception:
                _logger.error("Streaming cleanup failed; internal_error")
            raise
        else:
            await chunks.aclose()
