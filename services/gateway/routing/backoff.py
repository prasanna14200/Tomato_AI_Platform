"""Pure full-jitter backoff and deadline-aware retry consideration."""

import math
from dataclasses import dataclass

from .retry import RetryClassification, RetryDecision

MAX_ATTEMPTS = 32
MIN_BASE_DELAY_SECONDS = 0.001
MAX_BASE_DELAY_SECONDS = 60.0
MAX_BACKOFF_SECONDS = 3600.0
_MAX_DOUBLINGS = 32  # Enough to saturate 3600 / 0.001 without an unbounded power.
_SCHEDULE_REASONS = frozenset(
    {
        "non_retryable",
        "replay_ineligible",
        "attempts_exhausted",
        "deadline_exhausted",
        "delay_exceeds_deadline",
        "eligible_for_policy_checks",
    }
)


def _finite_number(value: object, label: str) -> float | int:
    if type(value) is int or (type(value) is float and math.isfinite(value)):
        return value
    raise ValueError(f"{label} must be a finite built-in number")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Total attempt limit and bounded local backoff configuration."""

    max_attempts: int = 3
    base_delay_seconds: float = 0.5
    max_backoff_seconds: float = 4.0

    def __post_init__(self) -> None:
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= MAX_ATTEMPTS:
            raise ValueError("max_attempts must be a supported positive built-in integer")
        base = _finite_number(self.base_delay_seconds, "base_delay_seconds")
        maximum = _finite_number(self.max_backoff_seconds, "max_backoff_seconds")
        if not MIN_BASE_DELAY_SECONDS <= base <= MAX_BASE_DELAY_SECONDS:
            raise ValueError("base_delay_seconds is outside supported bounds")
        if not base <= maximum <= MAX_BACKOFF_SECONDS:
            raise ValueError("max_backoff_seconds is outside supported bounds")


@dataclass(frozen=True, slots=True)
class RetrySchedule:
    """Potential schedule only; it does not authorize or execute a provider call."""

    eligible: bool
    delay_seconds: float | None
    reason: str

    def __post_init__(self) -> None:
        if type(self.eligible) is not bool or type(self.reason) is not str:
            raise ValueError("invalid retry schedule")
        if self.reason not in _SCHEDULE_REASONS:
            raise ValueError("invalid retry schedule reason")
        delay = self.delay_seconds
        if self.eligible:
            if self.reason != "eligible_for_policy_checks" or delay is None:
                raise ValueError("eligible schedule requires a delay and eligible reason")
            if _finite_number(delay, "delay_seconds") < 0:
                raise ValueError("delay_seconds must be non-negative")
        elif self.reason == "eligible_for_policy_checks" or delay is not None:
            raise ValueError("ineligible schedule cannot carry a delay")


def calculate_backoff_delay(
    policy: RetryPolicy, *, retry_number: int, jitter_sample: float
) -> float:
    """Calculate capped exponential full jitter; retry_number one follows the original call."""
    if not isinstance(policy, RetryPolicy):
        raise TypeError("policy must be RetryPolicy")
    if type(retry_number) is not int or retry_number < 1:
        raise ValueError("retry_number must be a positive built-in integer")
    sample = _finite_number(jitter_sample, "jitter_sample")
    if not 0 <= sample <= 1:
        raise ValueError("jitter_sample must be between zero and one")
    ceiling = min(
        policy.max_backoff_seconds,
        math.ldexp(policy.base_delay_seconds, min(retry_number - 1, _MAX_DOUBLINGS)),
    )
    return float(ceiling * sample)


def schedule_retry(
    classification: RetryClassification,
    decision: RetryDecision,
    policy: RetryPolicy,
    *,
    attempts_made: int,
    remaining_seconds: float,
    jitter_sample: float,
) -> RetrySchedule:
    """Decline or propose a delay within remaining time, without sleeping or retrying."""
    if not isinstance(classification, RetryClassification):
        raise TypeError("classification must be RetryClassification")
    if not isinstance(decision, RetryDecision):
        raise TypeError("decision must be RetryDecision")
    if not isinstance(policy, RetryPolicy):
        raise TypeError("policy must be RetryPolicy")
    if type(attempts_made) is not int or attempts_made < 1:
        raise ValueError("attempts_made must count at least the original execution")
    remaining = _finite_number(remaining_seconds, "remaining_seconds")
    if remaining < 0:
        raise ValueError("remaining_seconds must be non-negative")
    # Validate even when an earlier gate will reject scheduling.
    sample = _finite_number(jitter_sample, "jitter_sample")
    if not 0 <= sample <= 1:
        raise ValueError("jitter_sample must be between zero and one")
    if not classification.potentially_retryable:
        return RetrySchedule(False, None, "non_retryable")
    if not decision.eligible:
        return RetrySchedule(False, None, "replay_ineligible")
    if attempts_made >= policy.max_attempts:
        return RetrySchedule(False, None, "attempts_exhausted")
    if remaining == 0:
        return RetrySchedule(False, None, "deadline_exhausted")
    jittered = calculate_backoff_delay(policy, retry_number=attempts_made, jitter_sample=sample)
    provider_minimum = classification.retry_after_seconds
    effective_delay = max(jittered, provider_minimum) if provider_minimum is not None else jittered
    if effective_delay >= remaining:
        return RetrySchedule(False, None, "delay_exceeds_deadline")
    return RetrySchedule(True, effective_delay, "eligible_for_policy_checks")
