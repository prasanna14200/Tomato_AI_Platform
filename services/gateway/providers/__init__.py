"""Provider contracts; concrete integrations are intentionally absent."""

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
from .registry import ProviderRegistry

__all__ = [
    "ModelCapabilities",
    "ProviderAdapter",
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
