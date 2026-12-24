"""Strict immutable contracts for future routing policies and metadata."""

from dataclasses import FrozenInstanceError
from decimal import Decimal

import pytest

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing import ModelProfile, RoutingCandidate, RoutingPlan, RoutingPolicy


def candidate(provider="gemini", model="model-a"):
    target = ResolvedTarget(provider, model)
    caps = ModelCapabilities(True, True, True, True, False, False, False, False)
    return RoutingCandidate(ModelProfile(target), caps)


@pytest.mark.parametrize("strategy", ["cheapest", "fastest", "quality"])
def test_supported_policy_ids_and_immutable_provider_snapshot(strategy):
    providers = {"gemini"}
    policy = RoutingPolicy(strategy, providers)
    providers.add("groq")
    assert policy.allowed_providers == frozenset({"gemini"})
    with pytest.raises(FrozenInstanceError):
        policy.strategy = "quality"


@pytest.mark.parametrize("strategy", ["CHEAPEST", "balanced", "", None, 1, True])
def test_invalid_policy_ids_are_rejected(strategy):
    with pytest.raises(ValueError):
        RoutingPolicy(strategy)


@pytest.mark.parametrize("allowed", ["gemini", {"Gemini"}, {""}, [1], 42])
def test_invalid_allowed_providers_are_rejected(allowed):
    with pytest.raises(ValueError):
        RoutingPolicy("cheapest", allowed)


def test_missing_and_zero_metadata_are_distinct_and_exact():
    target = ResolvedTarget("gemini", "model-a")
    missing = ModelProfile(target)
    zero = ModelProfile(
        target,
        input_inr_per_million_tokens=Decimal("0.00"),
        output_inr_per_million_tokens=Decimal("0.0001"),
        latency_estimate_ms=Decimal("0"),
        quality_score=Decimal("0"),
        metadata_provenance="synthetic-test",
    )
    assert missing.input_inr_per_million_tokens is None
    assert zero.input_inr_per_million_tokens == Decimal("0.00")
    assert zero.output_inr_per_million_tokens == Decimal("0.0001")
    assert zero.quality_score == 0
    assert "synthetic-test" not in repr(zero)
    with pytest.raises(FrozenInstanceError):
        zero.quality_score = Decimal(99)


@pytest.mark.parametrize(
    "field,value",
    [
        ("input_inr_per_million_tokens", Decimal("-1")),
        ("output_inr_per_million_tokens", Decimal("NaN")),
        ("latency_estimate_ms", Decimal("Infinity")),
        ("latency_estimate_ms", Decimal("-0.01")),
        ("quality_score", Decimal("100.01")),
        ("quality_score", Decimal("-1")),
        ("quality_score", Decimal("NaN")),
        ("quality_score", Decimal("Infinity")),
        ("quality_score", 1.5),
        ("input_inr_per_million_tokens", 1.2),
        ("input_inr_per_million_tokens", True),
        ("output_inr_per_million_tokens", False),
        ("latency_estimate_ms", True),
        ("quality_score", False),
    ],
)
def test_invalid_metric_values_are_rejected(field, value):
    with pytest.raises(ValueError):
        ModelProfile(
            ResolvedTarget("groq", "model-b"), **{field: value}, metadata_provenance="test"
        )


def test_metrics_require_provenance_and_quality_scale_is_inclusive():
    target = ResolvedTarget("groq", "model-b")
    with pytest.raises(ValueError):
        ModelProfile(target, quality_score=Decimal(50))
    assert (
        ModelProfile(target, quality_score=Decimal(100), metadata_provenance="test").quality_score
        == 100
    )


@pytest.mark.parametrize("provenance", [None, "", "   ", 1, "x" * 201])
def test_supplied_metric_requires_valid_provenance(provenance):
    with pytest.raises(ValueError):
        ModelProfile(
            ResolvedTarget("gemini", "model-a"),
            input_inr_per_million_tokens=Decimal("0"),
            metadata_provenance=provenance,
        )


def test_plan_rejects_duplicate_or_unsorted_candidates_and_allows_empty():
    first, second = candidate("gemini"), candidate("groq")
    policy = RoutingPolicy("quality")
    assert RoutingPlan(policy, ()).candidates == ()
    assert RoutingPlan(None, ()).candidates == ()
    assert RoutingPlan(policy, (first, second)).candidates == (first, second)
    with pytest.raises(ValueError):
        RoutingPlan(policy, (first, first))
    with pytest.raises(ValueError):
        RoutingPlan(policy, (second, first))
    with pytest.raises(ValueError):
        RoutingPlan(None, (first,))
    with pytest.raises(ValueError):
        RoutingPlan(policy, [first])


def test_plan_representation_contains_no_request_or_credentials():
    plan = RoutingPlan(RoutingPolicy("fastest"), (candidate(),))
    assert "Authorization" not in repr(plan)
    assert "synthetic-sensitive-request-marker" not in repr(plan)
    with pytest.raises(FrozenInstanceError):
        plan.candidates[0].profile = ModelProfile(ResolvedTarget("groq", "other"))
