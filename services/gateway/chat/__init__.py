"""Authenticated chat orchestration and deterministic model resolution."""

from .errors import ChatConfigurationError, ChatRequestError
from .resolver import ModelResolver, ResolvedTarget

__all__ = [
    "ChatConfigurationError",
    "ChatRequestError",
    "ChatService",
    "ModelResolver",
    "ResolvedTarget",
]


def __getattr__(name: str):
    if name == "ChatService":
        from .service import ChatService

        return ChatService
    raise AttributeError(name)
