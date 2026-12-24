"""Pure provider-failure classification and potential replay eligibility."""

import math
from dataclasses import dataclass

from services.gateway.providers.errors import (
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

_KNOWN_ERRORS = frozenset(
    {
        ProviderError,
        ProviderRateLimitError,
        ProviderTimeoutError,
        ProviderConnectionError,
        ProviderServerError,
        ProviderAuthenticationError,
        ProviderInvalidRequestError,
        ProviderCapabilityError,
        ProviderProtocolError,
    }
)
_CATEGORIES = frozenset(error_type.code for error_type in _KNOWN_ERRORS)
_RETRYABLE_CATEGORIES = frozenset(
    error_type.code for error_type in _KNOWN_ERRORS if error_type.retryable
)
_REASONS = frozenset(
    {"non_retryable", "response_committed", "replay_not_permitted", "eligible_for_policy_checks"}
)


@dataclass(frozen=True, slots=True)
class RetryClassification:
    """Safe normalized category, retryability, and optional Retry-After seconds."""

    category: str
    potentially_retryable: bool
    retry_after_seconds: float | None = None

    def __post_init__(self) -> None:
        if type(self.category) is not str or self.category not in _CATEGORIES:
            raise ValueError("invalid provider failure category")
        if type(self.potentially_retryable) is not bool or self.potentially_retryable != (
            self.category in _RETRYABLE_CATEGORIES
        ):
            raise ValueError("retryability must match the normalized provider category")
        delay = self.retry_after_seconds
        # Diagnostic repr must not invoke a caller-defined numeric subclass repr.
        if delay is not None and (
            type(delay) not in (int, float)
            or (type(delay) is float and not math.isfinite(delay))
            or delay < 0
        ):
            raise ValueError("retry_after_seconds must be finite and non-negative")


@dataclass(frozen=True, slots=True)
class RetryDecision:
    """Whether a later policy may consider another attempt; never authorization."""

    eligible: bool
    reason: str

    def __post_init__(self) -> None:
        if (
            type(self.eligible) is not bool
            or type(self.reason) is not str
            or self.reason not in _REASONS
        ):
            raise ValueError("invalid retry decision")
        if self.eligible != (self.reason == "eligible_for_policy_checks"):
            raise ValueError("retry eligibility and reason disagree")


def classify_failure(error: ProviderError) -> RetryClassification:
    """Classify only known normalized provider errors, without reading messages."""
    if not isinstance(error, ProviderError):
        raise TypeError("error must be a ProviderError")
    error_type = type(error)
    if error_type not in _KNOWN_ERRORS:
        # Unknown provider subclasses cannot introduce retryable behavior implicitly.
        return RetryClassification(ProviderError.code, False)
    return RetryClassification(
        category=error_type.code,
        potentially_retryable=error_type.retryable,
        retry_after_seconds=error.retry_after_seconds,
    )


def evaluate_retry(
    classification: RetryClassification, *, response_committed: bool, replay_permitted: bool
) -> RetryDecision:
    """Gate replay consideration without scheduling or executing another attempt."""
    if not isinstance(classification, RetryClassification):
        raise TypeError("classification must be RetryClassification")
    if type(response_committed) is not bool or type(replay_permitted) is not bool:
        raise TypeError("response_committed and replay_permitted must be booleans")
    if not classification.potentially_retryable:
        return RetryDecision(False, "non_retryable")
    if response_committed:
        return RetryDecision(False, "response_committed")
    if not replay_permitted:
        return RetryDecision(False, "replay_not_permitted")
    return RetryDecision(True, "eligible_for_policy_checks")
