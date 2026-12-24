"""Deterministic offline backoff and deadline-aware retry consideration."""

import math
import random
import socket
import time
from dataclasses import FrozenInstanceError

import pytest

from services.gateway.providers.errors import ProviderAuthenticationError, ProviderRateLimitError
from services.gateway.routing import (
    RetryDecision,
    RetryPolicy,
    RetrySchedule,
    calculate_backoff_delay,
    classify_failure,
    evaluate_retry,
    schedule_retry,
)


def permitted_rate_limit(*, retry_after=None):
    classification = classify_failure(
        ProviderRateLimitError("gemini", retry_after_seconds=retry_after)
    )
    decision = evaluate_retry(classification, response_committed=False, replay_permitted=True)
    return classification, decision


def schedule(
    *, policy=None, attempts_made=1, remaining_seconds=10.0, jitter_sample=1.0, retry_after=None
):
    classification, decision = permitted_rate_limit(retry_after=retry_after)
    return schedule_retry(
        classification,
        decision,
        policy or RetryPolicy(),
        attempts_made=attempts_made,
        remaining_seconds=remaining_seconds,
        jitter_sample=jitter_sample,
    )


def test_default_and_custom_policy_are_immutable_and_bounded():
    default = RetryPolicy()
    custom = RetryPolicy(max_attempts=5, base_delay_seconds=1, max_backoff_seconds=8)
    assert (default.max_attempts, default.base_delay_seconds, default.max_backoff_seconds) == (
        3,
        0.5,
        4.0,
    )
    assert (custom.max_attempts, custom.base_delay_seconds, custom.max_backoff_seconds) == (5, 1, 8)
    assert RetryPolicy(1).max_attempts == 1
    with pytest.raises(FrozenInstanceError):
        default.max_attempts = 9


def test_supported_policy_endpoints_and_local_ceiling():
    assert RetryPolicy(1, 0.001, 0.001).max_backoff_seconds == 0.001
    maximum = RetryPolicy(32, 60, 3600)
    assert calculate_backoff_delay(maximum, retry_number=32, jitter_sample=1) == 3600
    fractional = RetryPolicy(32, 0.1, 0.3)
    assert [
        calculate_backoff_delay(fractional, retry_number=n, jitter_sample=1) for n in (1, 2, 3)
    ] == [0.1, 0.2, 0.3]
    for sample in (0, 0.5, math.nextafter(1, 0), 1):
        assert calculate_backoff_delay(fractional, retry_number=32, jitter_sample=sample) <= 0.3


@pytest.mark.parametrize("value", [-1, 0, 33, True, 1.5, "3", None, 10**1000])
def test_invalid_attempt_limit_is_rejected(value):
    with pytest.raises(ValueError, match="max_attempts"):
        RetryPolicy(max_attempts=value)


@pytest.mark.parametrize(
    "field,value",
    [
        ("base_delay_seconds", -1),
        ("base_delay_seconds", 0),
        ("base_delay_seconds", 0.0001),
        ("base_delay_seconds", 61),
        ("base_delay_seconds", True),
        ("base_delay_seconds", float("nan")),
        ("base_delay_seconds", float("inf")),
        ("base_delay_seconds", "1"),
        ("base_delay_seconds", 10**1000),
        ("max_backoff_seconds", 0.1),
        ("max_backoff_seconds", 3601),
        ("max_backoff_seconds", False),
        ("max_backoff_seconds", float("nan")),
        ("max_backoff_seconds", float("inf")),
        ("max_backoff_seconds", "4"),
        ("max_backoff_seconds", 10**1000),
    ],
)
def test_invalid_policy_delays_are_rejected(field, value):
    with pytest.raises(ValueError, match=field):
        RetryPolicy(**{field: value})


def test_numeric_subclasses_are_rejected_by_policy_and_jitter():
    class MarkedFloat(float):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    class MarkedInt(int):
        def __repr__(self):
            return "synthetic-sensitive-marker"

    value = MarkedFloat(1)
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=MarkedInt(3))
    with pytest.raises(ValueError):
        RetryPolicy(base_delay_seconds=value)
    with pytest.raises(ValueError):
        RetryPolicy(max_backoff_seconds=value)
    with pytest.raises(ValueError):
        calculate_backoff_delay(RetryPolicy(), retry_number=1, jitter_sample=value)
    with pytest.raises(ValueError):
        schedule(remaining_seconds=value)
    with pytest.raises(ValueError):
        RetrySchedule(True, value, "eligible_for_policy_checks")


def test_exponential_ceiling_saturates_and_retry_one_follows_original_attempt():
    policy = RetryPolicy()
    assert [
        calculate_backoff_delay(policy, retry_number=n, jitter_sample=1) for n in range(1, 6)
    ] == [
        0.5,
        1.0,
        2.0,
        4.0,
        4.0,
    ]
    assert schedule(attempts_made=1).delay_seconds == 0.5
    assert schedule(attempts_made=2).delay_seconds == 1.0
    assert schedule(attempts_made=3).reason == "attempts_exhausted"
    assert schedule(policy=RetryPolicy(max_attempts=1)).reason == "attempts_exhausted"


def test_final_permitted_retry_uses_last_remaining_attempt():
    policy = RetryPolicy(max_attempts=32)
    assert schedule(policy=policy, attempts_made=31, remaining_seconds=5).eligible
    assert schedule(policy=policy, attempts_made=32, remaining_seconds=5).reason == (
        "attempts_exhausted"
    )


def test_extreme_retry_number_saturates_without_unbounded_exponent():
    policy = RetryPolicy(max_attempts=32, base_delay_seconds=0.001, max_backoff_seconds=3600)
    assert calculate_backoff_delay(policy, retry_number=10**1000, jitter_sample=1) == 3600
    assert (
        schedule_retry(
            *permitted_rate_limit(),
            policy,
            attempts_made=10**1000,
            remaining_seconds=10,
            jitter_sample=1,
        ).reason
        == "attempts_exhausted"
    )


@pytest.mark.parametrize("sample,expected", [(0, 0.0), (0.5, 1.0), (1, 2.0)])
def test_full_jitter_uses_injected_sample(sample, expected):
    policy = RetryPolicy(base_delay_seconds=1, max_backoff_seconds=4)
    assert calculate_backoff_delay(policy, retry_number=2, jitter_sample=sample) == expected
    assert schedule(policy=policy, attempts_made=2, jitter_sample=sample).delay_seconds == expected


@pytest.mark.parametrize("sample", [-0.1, 1.1, True, None, "0.5", float("nan"), float("inf")])
def test_invalid_jitter_is_rejected_even_when_an_earlier_gate_would_decline(sample):
    policy = RetryPolicy()
    with pytest.raises(ValueError, match="jitter_sample"):
        calculate_backoff_delay(policy, retry_number=1, jitter_sample=sample)
    with pytest.raises(ValueError, match="jitter_sample"):
        schedule(policy=policy, attempts_made=policy.max_attempts, jitter_sample=sample)


@pytest.mark.parametrize("retry_number", [0, -1, True, 1.5, "1", None])
def test_invalid_retry_number_is_rejected(retry_number):
    with pytest.raises(ValueError, match="retry_number"):
        calculate_backoff_delay(RetryPolicy(), retry_number=retry_number, jitter_sample=0.5)


def test_retry_after_none_zero_positive_and_above_local_cap():
    assert permitted_rate_limit(retry_after=None)[0].retry_after_seconds is None
    assert permitted_rate_limit(retry_after=0)[0].retry_after_seconds == 0
    assert schedule(retry_after=None, jitter_sample=0).delay_seconds == 0.0
    assert schedule(retry_after=0, jitter_sample=0).delay_seconds == 0.0
    assert schedule(retry_after=2.5, jitter_sample=0.5).delay_seconds == 2.5
    assert schedule(retry_after=10, remaining_seconds=20).delay_seconds == 10


def test_deadline_equality_and_provider_minimum_beyond_deadline_decline():
    assert schedule(remaining_seconds=0).reason == "deadline_exhausted"
    assert schedule(remaining_seconds=0.5).reason == "delay_exceeds_deadline"
    assert schedule(retry_after=10, remaining_seconds=10).reason == "delay_exceeds_deadline"
    assert schedule(retry_after=10, remaining_seconds=5).reason == "delay_exceeds_deadline"
    assert schedule(retry_after=10, remaining_seconds=11).delay_seconds == 10


def test_adjacent_representable_deadlines_enforce_strict_inequality():
    delay = 0.5
    assert schedule(remaining_seconds=math.nextafter(delay, 0)).reason == ("delay_exceeds_deadline")
    assert schedule(remaining_seconds=delay).reason == "delay_exceeds_deadline"
    assert schedule(remaining_seconds=math.nextafter(delay, math.inf)).delay_seconds == delay
    assert schedule(retry_after=delay, jitter_sample=0, remaining_seconds=delay).reason == (
        "delay_exceeds_deadline"
    )
    assert (
        schedule(
            retry_after=delay,
            jitter_sample=0,
            remaining_seconds=math.nextafter(delay, math.inf),
        ).delay_seconds
        == delay
    )


def test_very_large_retry_after_declines_without_shortening_provider_minimum():
    assert schedule(retry_after=10**1000, remaining_seconds=3601).reason == (
        "delay_exceeds_deadline"
    )


@pytest.mark.parametrize("value", [-1, True, None, "10", float("nan"), float("inf")])
def test_invalid_remaining_time_is_rejected(value):
    with pytest.raises(ValueError, match="remaining_seconds"):
        schedule(remaining_seconds=value)


@pytest.mark.parametrize("value", [0, -1, True, None, 1.5, "1"])
def test_attempts_made_requires_positive_built_in_integer(value):
    with pytest.raises(ValueError, match="attempts_made"):
        schedule(attempts_made=value)


def test_rejection_precedence_and_inconsistent_positive_decision_fail_closed():
    non_retryable = classify_failure(ProviderAuthenticationError("gemini"))
    positive = RetryDecision(True, "eligible_for_policy_checks")
    assert (
        schedule_retry(
            non_retryable,
            positive,
            RetryPolicy(max_attempts=1),
            attempts_made=1,
            remaining_seconds=0,
            jitter_sample=1,
        ).reason
        == "non_retryable"
    )
    classification, _ = permitted_rate_limit()
    committed = evaluate_retry(classification, response_committed=True, replay_permitted=True)
    prohibited = evaluate_retry(classification, response_committed=False, replay_permitted=False)
    for decision in (committed, prohibited):
        assert (
            schedule_retry(
                classification,
                decision,
                RetryPolicy(max_attempts=1),
                attempts_made=1,
                remaining_seconds=0,
                jitter_sample=1,
            ).reason
            == "replay_ineligible"
        )
    assert schedule(policy=RetryPolicy(max_attempts=1), remaining_seconds=0).reason == (
        "attempts_exhausted"
    )


def test_schedule_contract_rejects_inconsistent_or_unsafe_direct_values():
    scheduled = RetrySchedule(True, 0.0, "eligible_for_policy_checks")
    with pytest.raises(FrozenInstanceError):
        scheduled.delay_seconds = 1
    for args in (
        (True, None, "eligible_for_policy_checks"),
        (False, 1, "attempts_exhausted"),
        (False, None, "eligible_for_policy_checks"),
        (True, -1, "eligible_for_policy_checks"),
        (True, float("nan"), "eligible_for_policy_checks"),
        (True, float("inf"), "eligible_for_policy_checks"),
        (True, True, "eligible_for_policy_checks"),
        (True, 1, "synthetic-sensitive-marker"),
        (1, 1, "eligible_for_policy_checks"),
    ):
        with pytest.raises(ValueError):
            RetrySchedule(*args)
    assert "synthetic-sensitive-marker" not in repr(scheduled)


def test_identical_inputs_need_no_global_random_sleep_or_network(monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("scheduler must remain pure")

    monkeypatch.setattr(random, "random", forbidden)
    monkeypatch.setattr(time, "sleep", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    first = schedule(attempts_made=2, jitter_sample=0.75)
    second = schedule(attempts_made=2, jitter_sample=0.75)
    assert first == second == RetrySchedule(True, 0.75, "eligible_for_policy_checks")
