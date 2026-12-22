"""Normalized provider failures with fixed, safe public diagnostics.

Concrete adapters must never place provider bodies, request text, headers, or
credentials in these errors. Retryable is classification, not permission to replay.
"""

import math
import re
from typing import ClassVar

_PROVIDER_NAME = re.compile(r"[a-z][a-z0-9_-]*\Z")


class ProviderError(Exception):
    code: ClassVar[str] = "provider_error"
    safe_message: ClassVar[str] = "Provider request failed."
    retryable: ClassVar[bool] = False

    def __init__(
        self,
        provider: str,
        *,
        http_status: int | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        if not isinstance(provider, str) or not _PROVIDER_NAME.fullmatch(provider):
            raise ValueError("provider must be a stable lowercase identifier")
        if http_status is not None and (
            type(http_status) is not int or not 100 <= http_status <= 599
        ):
            raise ValueError("http_status must be a valid HTTP status")
        if retry_after_seconds is not None and (
            isinstance(retry_after_seconds, bool)
            or not isinstance(retry_after_seconds, (int, float))
            or not math.isfinite(retry_after_seconds)
            or retry_after_seconds < 0
        ):
            raise ValueError("retry_after_seconds must be finite and non-negative")
        self.provider = provider
        self.http_status = http_status
        self.retry_after_seconds = retry_after_seconds
        super().__init__(self.safe_message)


class ProviderRateLimitError(ProviderError):
    code = "provider_rate_limited"
    safe_message = "Provider rate limit reached."
    retryable = True


class ProviderTimeoutError(ProviderError):
    code = "provider_timeout"
    safe_message = "Provider request timed out."
    retryable = True


class ProviderConnectionError(ProviderError):
    code = "provider_connection_error"
    safe_message = "Provider connection failed."
    retryable = True


class ProviderServerError(ProviderError):
    code = "provider_server_error"
    safe_message = "Provider server error."
    retryable = True


class ProviderAuthenticationError(ProviderError):
    code = "provider_authentication_error"
    safe_message = "Provider authentication failed."


class ProviderInvalidRequestError(ProviderError):
    code = "provider_invalid_request"
    safe_message = "Provider rejected the request."


class ProviderCapabilityError(ProviderError):
    code = "provider_capability_unsupported"
    safe_message = "Requested provider capability is unsupported."


class ProviderProtocolError(ProviderError):
    code = "provider_protocol_error"
    safe_message = "Provider response was invalid."
