"""Application-scoped chat-service dependency; no per-request resources."""

from fastapi import Request

from .errors import ChatConfigurationError
from .service import ChatService


def get_chat_service(request: Request) -> ChatService:
    service = getattr(request.app.state, "chat_service", None)
    if not isinstance(service, ChatService):
        raise ChatConfigurationError
    return service
