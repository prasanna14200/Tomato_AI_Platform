"""Offline provider classification and replay-consideration contracts."""

import asyncio
from dataclasses import FrozenInstanceError

import anyio
import pytest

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
from services.gateway.routing import (
    RetryClassification,
    RetryDecision,
    classify_failure,
    evaluate_retry,
)


@pytest.mark.parametrize(
    ("error_type", "category", "retryable"),
    [
        (ProviderError, "provider_error", False),
        (ProviderRateLimitError, "provider_rate_limited", True),
        (ProviderTimeoutError, "provider_timeout", True),
        (ProviderConnectionError, "provider_connection_error", True),
        (ProviderServerError, "provider_server_error", True),
        (ProviderAuthenticationError, "provider_authentication_error", False),
        (ProviderInvalidRequestError, "provider_invalid_request", False),
        (ProviderCapabilityError, "provider_capability_unsupported", False),
        (ProviderProtocolError, "provider_protocol_error", False),
    ],
)
def test_known_provider_categories_preserve_normalized_retryability(
    error_type, category, retryable
):
    error = error_type("gemini", http_status=429)
    result = classify_failure(error)
    assert result.category == category
    assert result.potentially_retryable is retryable
    assert result.retry_after_seconds is None
    assert "http_status" not in repr(result)


@pytest.mark.parametrize("delay", [None, 0, 0.0, 2.5, 3601.0])
def test_retry_after_metadata_is_preserved_without_inventing_or_capping_delay(delay):
    error = ProviderRateLimitError("groq", http_status=429, retry_after_seconds=delay)
    result = classify_failure(error)
    assert result.retry_after_seconds == delay
    assert type(result.retry_after_seconds) is type(delay)


def test_very_large_finite_built_in_retry_after_is_validated_without_float_overflow():
    delay = 10**1000
    error = ProviderRateLimitError("groq", retry_after_seconds=delay)
    assert classify_failure(error).retry_after_seconds == delay
    assert RetryClassification("provider_rate_limited", True, delay).retry_after_seconds == delay


@pytest.mark.parametrize("delay", [-1, float("nan"), float("inf"), True, "5"])
def test_invalid_retry_after_cannot_enter_error_or_classification(delay):
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ProviderRateLimitError("gemini", retry_after_seconds=delay)
    with pytest.raises(ValueError, match="retry_after_seconds"):
        RetryClassification("provider_rate_limited", True, delay)


def test_mutated_error_metadata_is_revalidated_at_classification_boundary():
    error = ProviderRateLimitError("gemini", retry_after_seconds=1)
    error.retry_after_seconds = float("nan")
    with pytest.raises(ValueError, match="retry_after_seconds"):
        classify_failure(error)


def test_custom_numeric_retry_after_representation_is_rejected():
    class MarkedFloat(float):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    class MarkedInt(int):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    for value in (MarkedFloat(2.5), MarkedInt(2)):
        with pytest.raises(ValueError, match="retry_after_seconds") as direct_error:
            RetryClassification("provider_rate_limited", True, value)
        with pytest.raises(ValueError, match="retry_after_seconds") as provider_error:
            classify_failure(ProviderRateLimitError("gemini", retry_after_seconds=value))
        assert "synthetic-sensitive-marker" not in str(direct_error.value)
        assert "synthetic-sensitive-marker" not in str(provider_error.value)


@pytest.mark.parametrize(
    ("error", "committed", "permitted", "eligible", "reason"),
    [
        (ProviderRateLimitError("gemini"), False, True, True, "eligible_for_policy_checks"),
        (ProviderTimeoutError("gemini"), False, False, False, "replay_not_permitted"),
        (ProviderConnectionError("gemini"), True, True, False, "response_committed"),
        (ProviderServerError("gemini"), True, False, False, "response_committed"),
        (ProviderAuthenticationError("gemini"), False, True, False, "non_retryable"),
        (ProviderProtocolError("gemini"), True, True, False, "non_retryable"),
    ],
)
def test_replay_consideration_requires_transience_uncommitted_response_and_permission(
    error, committed, permitted, eligible, reason
):
    result = evaluate_retry(
        classify_failure(error), response_committed=committed, replay_permitted=permitted
    )
    assert result == RetryDecision(eligible, reason)


def test_internal_provider_chunk_does_not_by_itself_commit_gateway_response():
    classification = classify_failure(ProviderTimeoutError("gemini"))
    assert evaluate_retry(classification, response_committed=False, replay_permitted=True).eligible
    assert not evaluate_retry(
        classification, response_committed=True, replay_permitted=True
    ).eligible


def test_unknown_exceptions_and_cancellation_are_never_classified_as_retryable():
    for error in (RuntimeError("sensitive-marker"), asyncio.CancelledError()):
        with pytest.raises(TypeError, match="ProviderError"):
            classify_failure(error)

    class UnknownProviderError(ProviderError):
        code = "sensitive-marker"
        retryable = True

    result = classify_failure(UnknownProviderError("gemini", retry_after_seconds=10))
    assert result == RetryClassification("provider_error", False)
    assert "sensitive-marker" not in repr(result)

    class InheritedRetryableError(ProviderRateLimitError):
        pass

    assert classify_failure(InheritedRetryableError("gemini")) == RetryClassification(
        "provider_error", False
    )


@pytest.mark.asyncio
async def test_anyio_cancellation_class_is_not_a_provider_failure():
    cancellation_type = anyio.get_cancelled_exc_class()
    with pytest.raises(TypeError, match="ProviderError"):
        classify_failure(cancellation_type())


def test_mutable_instance_metadata_and_message_cannot_change_classification():
    error = ProviderAuthenticationError("gemini")
    error.retryable = True
    error.code = "synthetic-sensitive-marker"
    error.args = ("synthetic-sensitive-marker",)
    error.provider = "synthetic-sensitive-marker"
    result = classify_failure(error)
    assert result == RetryClassification("provider_authentication_error", False)
    assert "synthetic-sensitive-marker" not in repr(result)


def test_contracts_are_immutable_consistent_and_safe_to_represent():
    classification = classify_failure(ProviderRateLimitError("gemini", retry_after_seconds=0))
    decision = evaluate_retry(classification, response_committed=False, replay_permitted=True)
    with pytest.raises(FrozenInstanceError):
        classification.category = "other"
    with pytest.raises(FrozenInstanceError):
        decision.eligible = False
    assert "gemini" not in repr(classification)
    assert "gemini" not in repr(decision)
    with pytest.raises(ValueError):
        RetryClassification("provider_authentication_error", True)
    with pytest.raises(ValueError):
        RetryDecision(True, "non_retryable")
    with pytest.raises(ValueError):
        RetryDecision(False, "sensitive-marker")
    with pytest.raises(ValueError):
        RetryDecision(False, [])


@pytest.mark.parametrize("value", [0, 1, None, "false"])
def test_replay_inputs_require_actual_booleans(value):
    classification = classify_failure(ProviderTimeoutError("gemini"))
    with pytest.raises(TypeError):
        evaluate_retry(classification, response_committed=value, replay_permitted=True)
    with pytest.raises(TypeError):
        evaluate_retry(classification, response_committed=False, replay_permitted=value)


@pytest.mark.parametrize("retryable", [False, True])
@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.parametrize("permitted", [False, True])
def test_complete_replay_truth_table(retryable, committed, permitted):
    error = ProviderTimeoutError("gemini") if retryable else ProviderAuthenticationError("gemini")
    result = evaluate_retry(
        classify_failure(error), response_committed=committed, replay_permitted=permitted
    )
    assert result.eligible is (retryable and not committed and permitted)
    expected_reason = (
        "non_retryable"
        if not retryable
        else "response_committed"
        if committed
        else "replay_not_permitted"
        if not permitted
        else "eligible_for_policy_checks"
    )
    assert result.reason == expected_reason
