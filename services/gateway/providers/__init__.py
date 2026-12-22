"""Provider contracts and explicitly configured concrete integrations."""

from .base import ModelCapabilities, ProviderAdapter
from .errors import (
    ProviderAuthenticationError,
    ProviderCapabilityError,
    ProviderConnectionError,
    ProviderError,
    ProviderInvalidRequestError,
    ProviderProtocolError,
    ProviderRateLimitError,
    ProviderServerError,
    ProviderTimeoutError,
)
from .gemini import GeminiAdapter
from .registry import ProviderRegistry

__all__ = [
    "ModelCapabilities",
    "ProviderAdapter",
    "GeminiAdapter",
    "ProviderAuthenticationError",
    "ProviderCapabilityError",
    "ProviderConnectionError",
    "ProviderError",
    "ProviderInvalidRequestError",
    "ProviderProtocolError",
    "ProviderRateLimitError",
    "ProviderRegistry",
    "ProviderServerError",
    "ProviderTimeoutError",
]
