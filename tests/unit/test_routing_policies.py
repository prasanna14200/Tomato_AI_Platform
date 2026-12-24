"""Exact cheapest ranking over lexical, capability-eligible discovery plans."""

from dataclasses import FrozenInstanceError
from decimal import ROUND_DOWN, Decimal, Inexact, localcontext

import pytest

from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.providers.base import ModelCapabilities
from services.gateway.routing import (
    ModelProfile,
    RankedCandidate,
    RankedPlan,
    RoutingCandidate,
    RoutingPlan,
    RoutingPolicy,
    TokenEstimate,
    estimate_cost_inr,
    rank_cheapest,
)

CAPS = ModelCapabilities(True, True, False, False, False, False, False, False)


def candidate(provider, model, input_price=None, output_price=None):
    target = ResolvedTarget(provider, model)
    return RoutingCandidate(
        ModelProfile(
            target,
            input_inr_per_million_tokens=input_price,
            output_inr_per_million_tokens=output_price,
            metadata_provenance="synthetic-test"
            if input_price is not None or output_price is not None
            else None,
        ),
        CAPS,
    )


def plan(*candidates, strategy="cheapest"):
    return RoutingPlan(RoutingPolicy(strategy), tuple(candidates))


def test_exact_cost_zero_and_missing_prices():
    estimate = TokenEstimate(2, 3)
    priced = candidate("gemini", "a", Decimal("0.50"), Decimal("1.25"))
    assert estimate_cost_inr(estimate, priced.profile) == Decimal("0.00000475")
    assert estimate_cost_inr(estimate, candidate("gemini", "b").profile) is None
    assert (
        estimate_cost_inr(estimate, candidate("gemini", "c", Decimal(0), Decimal(0)).profile) == 0
    )
    assert estimate_cost_inr(estimate, candidate("gemini", "d", Decimal(0)).profile) is None


def test_input_output_workload_changes_cheapest_and_preserves_discovery():
    first = candidate("gemini", "a", Decimal("1"), Decimal("9"))
    second = candidate("groq", "b", Decimal("5"), Decimal("1"))
    discovery = plan(first, second)
    input_heavy = rank_cheapest(discovery, TokenEstimate(100, 1))
    output_heavy = rank_cheapest(discovery, TokenEstimate(1, 100))
    assert [item.target for item in input_heavy.candidates] == [first.target, second.target]
    assert [item.target for item in output_heavy.candidates] == [second.target, first.target]
    assert input_heavy.discovery_plan is discovery
    assert discovery.candidates == (first, second)


def test_ties_are_lexical_and_small_differences_are_not_rounded():
    a = candidate("gemini", "a", Decimal("1"), Decimal("0"))
    b = candidate("groq", "b", Decimal("1"), Decimal("0"))
    tied = rank_cheapest(plan(a, b), TokenEstimate(1, 1))
    assert [item.target for item in tied.candidates] == [a.target, b.target]
    close = candidate("groq", "b", Decimal("0.999999999999999999"), Decimal("0"))
    ranked = rank_cheapest(plan(a, close), TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [close.target, a.target]
    assert ranked.candidates[0].estimated_cost_inr == Decimal("0.000000999999999999999999")


def test_unpriced_and_empty_plans_are_safe():
    a = candidate("gemini", "a", Decimal("0"), None)
    b = candidate("groq", "b", None, Decimal("0"))
    assert rank_cheapest(plan(a, b), TokenEstimate(1, 1)).candidates == ()
    assert rank_cheapest(plan(), TokenEstimate(1, 1)).candidates == ()
    with pytest.raises(ValueError):
        rank_cheapest(RoutingPlan(None, ()), TokenEstimate(1, 1))


def test_incorrect_strategy_and_price_bounds_are_rejected():
    a = candidate("gemini", "a", Decimal("1"), Decimal("1"))
    with pytest.raises(ValueError):
        rank_cheapest(plan(a, strategy="fastest"), TokenEstimate(1, 1))
    for price in (
        Decimal("1000000000.01"),
        Decimal("1E+1000000"),
        Decimal("0.0000000000000000001"),
        Decimal("1E-1000000"),
    ):
        with pytest.raises(ValueError):
            estimate_cost_inr(
                TokenEstimate(1, 1), candidate("gemini", "a", price, Decimal(0)).profile
            )
    assert estimate_cost_inr(
        TokenEstimate(1_000_000_000, 1_000_000_000),
        candidate("gemini", "a", Decimal("1000000000"), Decimal("1000000000")).profile,
    ) == Decimal("2000000000000")


def test_cost_is_independent_of_caller_decimal_exponent_limits():
    profile = candidate("gemini", "a", Decimal("1000000000"), Decimal("1000000000")).profile
    estimate = TokenEstimate(1_000_000_000, 1_000_000_000)
    expected = Decimal("2000000000000")
    with localcontext() as context:
        context.prec = 3
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        assert estimate_cost_inr(estimate, profile) == expected


def test_zero_with_large_decimal_exponent_keeps_exact_cost():
    profile = candidate("gemini", "a", Decimal("0E-1000"), Decimal("1")).profile
    assert str(estimate_cost_inr(TokenEstimate(1, 1), profile)) == "0.000001"


def test_inexact_cost_fails_explicitly(monkeypatch):
    import services.gateway.routing.policies as policies

    monkeypatch.setattr(policies, "_MILLION", Decimal(3))
    with pytest.raises(Inexact):
        estimate_cost_inr(
            TokenEstimate(1, 0), candidate("gemini", "a", Decimal(1), Decimal(0)).profile
        )


def test_ranked_contract_is_immutable_and_rejects_duplicates_or_foreign_candidates():
    a = candidate("gemini", "a", Decimal(1), Decimal(1))
    discovery = plan(a)
    estimate = TokenEstimate(1, 1)
    ranked = rank_cheapest(discovery, estimate)
    with pytest.raises(FrozenInstanceError):
        ranked.candidates = ()
    with pytest.raises(ValueError):
        RankedPlan(discovery, estimate, (ranked.candidates[0], ranked.candidates[0]))
    foreign = RankedCandidate(candidate("groq", "b"), Decimal(1), Decimal(1))
    with pytest.raises(ValueError):
        RankedPlan(discovery, estimate, (foreign,))
    with pytest.raises(ValueError):
        RankedPlan(discovery, estimate, [ranked.candidates[0]])


def test_ranked_plan_rejects_replaced_metadata_and_preserves_input_collection():
    original = candidate("gemini", "a", Decimal("1"), Decimal("2"))
    discovery = plan(original)
    estimate = TokenEstimate(4, 5)
    replaced = candidate("gemini", "a", Decimal("9"), Decimal("2"))
    with pytest.raises(ValueError, match="not in the discovery plan"):
        RankedPlan(discovery, estimate, (RankedCandidate(replaced, Decimal(1)),))
    caller_candidates = [original]
    snapshot = plan(*caller_candidates)
    ranked = rank_cheapest(snapshot, estimate)
    caller_candidates.clear()
    assert ranked.discovery_plan.candidates == (original,)
    assert ranked.candidates[0].candidate is original
    assert ranked.candidates[0].score == ranked.candidates[0].estimated_cost_inr


@pytest.mark.parametrize("bad", [Decimal("NaN"), Decimal("Infinity"), Decimal("-1"), 1.0])
def test_ranked_candidate_rejects_invalid_scores(bad):
    original = candidate("gemini", "a")
    with pytest.raises(ValueError):
        RankedCandidate(original, bad)
    with pytest.raises(ValueError):
        RankedCandidate(original, Decimal(0), bad)
