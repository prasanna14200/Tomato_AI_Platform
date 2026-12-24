"""Exact cheapest, fastest, and quality ranking over eligible discovery plans."""

from dataclasses import FrozenInstanceError
from decimal import ROUND_DOWN, Decimal, Inexact, Overflow, Rounded, localcontext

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
    rank_fastest,
    rank_quality,
)

CAPS = ModelCapabilities(True, True, False, False, False, False, False, False)


def candidate(provider, model, input_price=None, output_price=None, latency=None, quality=None):
    target = ResolvedTarget(provider, model)
    return RoutingCandidate(
        ModelProfile(
            target,
            input_inr_per_million_tokens=input_price,
            output_inr_per_million_tokens=output_price,
            latency_estimate_ms=latency,
            quality_score=quality,
            metadata_provenance="synthetic-test"
            if any(value is not None for value in (input_price, output_price, latency, quality))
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


def test_fastest_orders_decimal_latency_with_lexical_ties_and_keeps_discovery():
    a = candidate("gemini", "a", Decimal("1"), Decimal("1"), Decimal("20"))
    b = candidate("gemini", "b", Decimal("10"), Decimal("10"), Decimal("10"))
    c = candidate("groq", "c", Decimal("0.1"), Decimal("0.1"), Decimal("10"))
    estimate = TokenEstimate(10, 10)
    discovery = plan(a, b, c, strategy="fastest")
    ranked = rank_fastest(discovery, estimate)
    assert [item.target for item in ranked.candidates] == [b.target, c.target, a.target]
    assert [item.score for item in ranked.candidates] == [Decimal(10), Decimal(10), Decimal(20)]
    assert ranked.candidates[0].estimated_cost_inr == Decimal("0.0002")
    assert ranked.discovery_plan is discovery and ranked.token_estimate is estimate
    assert discovery.candidates == (a, b, c)
    assert ranked.candidates[0].candidate is b
    assert ranked.candidates[0].candidate.profile.metadata_provenance == "synthetic-test"
    with pytest.raises(FrozenInstanceError):
        ranked.candidates = ()
    assert rank_cheapest(plan(a, b, c), estimate).candidates[0].target == c.target


def test_fastest_excludes_missing_latency_but_preserves_zero_and_missing_prices():
    with pytest.raises(ValueError, match="metric provenance"):
        ModelProfile(ResolvedTarget("gemini", "unproven"), latency_estimate_ms=Decimal("1"))
    zero = candidate("gemini", "a", latency=Decimal("0"))
    unmeasured = candidate("gemini", "b", Decimal("0"), Decimal("0"))
    partial_price = candidate("groq", "a", Decimal("1"), latency=Decimal("2"))
    priced = candidate("groq", "b", Decimal("1"), Decimal("2"), Decimal("3"))
    ranked = rank_fastest(
        plan(zero, unmeasured, partial_price, priced, strategy="fastest"),
        TokenEstimate(2, 3),
    )
    assert [item.target for item in ranked.candidates] == [
        zero.target,
        partial_price.target,
        priced.target,
    ]
    assert [item.estimated_cost_inr for item in ranked.candidates] == [
        None,
        None,
        Decimal("0.000008"),
    ]
    assert ranked.candidates[0].score == Decimal(0)


def test_fastest_empty_and_incorrect_strategy_behavior():
    estimate = TokenEstimate(1, 1)
    assert rank_fastest(plan(strategy="fastest"), estimate).candidates == ()
    assert (
        rank_fastest(plan(candidate("gemini", "a"), strategy="fastest"), estimate).candidates == ()
    )
    for discovery in (
        RoutingPlan(None, ()),
        plan(strategy="cheapest"),
        plan(strategy="quality"),
    ):
        with pytest.raises(ValueError, match="fastest routing policy"):
            rank_fastest(discovery, estimate)
    with pytest.raises(TypeError):
        rank_fastest("not a plan", estimate)
    with pytest.raises(TypeError):
        rank_fastest(plan(strategy="fastest"), "not an estimate")


def test_fastest_optional_cost_keeps_supported_bounds_and_context_isolation():
    priced = candidate("gemini", "a", Decimal("1000000000"), Decimal("1000000000"), Decimal("0.5"))
    estimate = TokenEstimate(1_000_000_000, 1_000_000_000)
    with localcontext() as context:
        context.prec = 3
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        ranked = rank_fastest(plan(priced, strategy="fastest"), estimate)
    assert ranked.candidates[0].score == Decimal("0.5")
    assert ranked.candidates[0].estimated_cost_inr == Decimal("2000000000000")
    unsupported = candidate("gemini", "a", Decimal("1000000001"), Decimal(0), Decimal(1))
    with pytest.raises(ValueError, match="supported ranking bound"):
        rank_fastest(plan(unsupported, strategy="fastest"), TokenEstimate(1, 1))


def test_fastest_preserves_tiny_latency_differences_under_caller_context():
    slower = candidate("gemini", "a", latency=Decimal("1.000000000000000000000000000001"))
    faster = candidate("groq", "a", latency=Decimal("1"))
    discovery = plan(slower, faster, strategy="fastest")
    with localcontext() as context:
        context.prec = 2
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        ranked = rank_fastest(discovery, TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [faster.target, slower.target]
    assert ranked.candidates[1].score == Decimal("1.000000000000000000000000000001")
    assert discovery.candidates == (slower, faster)


def test_fastest_equal_latency_models_from_same_provider_are_lexical():
    first = candidate("gemini", "a", latency=Decimal("4"))
    second = candidate("gemini", "b", latency=Decimal("4"))
    third = candidate("groq", "a", latency=Decimal("4"))
    ranked = rank_fastest(plan(first, second, third, strategy="fastest"), TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [
        first.target,
        second.target,
        third.target,
    ]


def test_fastest_invalid_optional_price_fails_entire_plan():
    valid = candidate("gemini", "a", Decimal(1), Decimal(1), Decimal("2"))
    invalid = candidate("groq", "b", Decimal("1000000001"), Decimal(1), Decimal("1"))
    discovery = plan(valid, invalid, strategy="fastest")
    with pytest.raises(ValueError, match="price exceeds supported ranking bound"):
        rank_fastest(discovery, TokenEstimate(1, 1))
    assert discovery.candidates == (valid, invalid)


def test_quality_descends_and_differs_from_cheapest_and_fastest():
    a = candidate("gemini", "a", Decimal(1), Decimal(1), Decimal(30), Decimal(80))
    b = candidate("gemini", "b", Decimal(10), Decimal(10), Decimal(5), Decimal(90))
    c = candidate("groq", "c", Decimal(5), Decimal(5), Decimal(10), Decimal(100))
    estimate = TokenEstimate(10, 10)
    discovery = plan(a, b, c, strategy="quality")
    ranked = rank_quality(discovery, estimate)
    assert [item.target for item in ranked.candidates] == [c.target, b.target, a.target]
    assert [item.score for item in ranked.candidates] == [Decimal(100), Decimal(90), Decimal(80)]
    assert ranked.candidates[0].candidate is c
    assert ranked.candidates[0].estimated_cost_inr == Decimal("0.0001")
    assert ranked.discovery_plan is discovery and ranked.token_estimate is estimate
    assert discovery.candidates == (a, b, c)
    with pytest.raises(FrozenInstanceError):
        ranked.candidates = ()
    assert rank_cheapest(plan(a, b, c), estimate).candidates[0].target == a.target
    assert (
        rank_fastest(plan(a, b, c, strategy="fastest"), estimate).candidates[0].target == b.target
    )


def test_quality_ties_are_lexical_even_with_different_cost_and_latency():
    a = candidate("gemini", "a", Decimal(10), Decimal(10), Decimal(50), Decimal(90))
    b = candidate("gemini", "b", Decimal(1), Decimal(1), Decimal(1), Decimal(90))
    c = candidate("groq", "a", Decimal(0), Decimal(0), Decimal(0), Decimal(90))
    ranked = rank_quality(plan(a, b, c, strategy="quality"), TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [a.target, b.target, c.target]
    assert [item.estimated_cost_inr for item in ranked.candidates] == [
        Decimal("0.00002"),
        Decimal("0.000002"),
        Decimal(0),
    ]


def test_quality_missing_zero_and_empty_plans():
    unscored = candidate("gemini", "a", Decimal(1), Decimal(1))
    zero = candidate("groq", "b", quality=Decimal(0))
    ranked = rank_quality(plan(unscored, zero, strategy="quality"), TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [zero.target]
    assert ranked.candidates[0].score == Decimal(0)
    assert ranked.candidates[0].estimated_cost_inr is None
    assert rank_quality(plan(unscored, strategy="quality"), TokenEstimate(1, 1)).candidates == ()
    assert rank_quality(plan(strategy="quality"), TokenEstimate(1, 1)).candidates == ()


def test_quality_tiny_difference_survives_restrictive_caller_context():
    lower = candidate("gemini", "a", quality=Decimal("99"))
    higher = candidate("groq", "b", quality=Decimal("99.000000000000000000000000000001"))
    discovery = plan(lower, higher, strategy="quality")
    with localcontext() as context:
        context.prec = 2
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        ranked = rank_quality(discovery, TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [higher.target, lower.target]
    assert ranked.candidates[0].score == Decimal("99.000000000000000000000000000001")
    assert discovery.candidates == (lower, higher)


def test_quality_order_and_optional_cost_ignore_caller_arithmetic_traps():
    lower = candidate("gemini", "a", quality=Decimal("99"))
    higher = candidate(
        "groq",
        "b",
        Decimal("0.123456789012345678"),
        Decimal(0),
        quality=Decimal("99.000000000000000000000000000001"),
    )
    discovery = plan(lower, higher, strategy="quality")
    with localcontext() as context:
        context.prec = 2
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        context.traps[Overflow] = True
        ranked = rank_quality(discovery, TokenEstimate(1, 1))
    assert [item.target for item in ranked.candidates] == [higher.target, lower.target]
    assert ranked.candidates[0].score == Decimal("99.000000000000000000000000000001")
    assert ranked.candidates[0].estimated_cost_inr == Decimal("0.000000123456789012345678")
    assert ranked.candidates[1].estimated_cost_inr is None
    assert discovery.candidates == (lower, higher)


def test_quality_optional_cost_is_exact_and_invalid_price_fails_entire_plan():
    valid = candidate(
        "gemini", "a", Decimal("1000000000"), Decimal("1000000000"), quality=Decimal(50)
    )
    invalid = candidate("groq", "b", Decimal("1000000001"), Decimal(0), quality=Decimal(100))
    unscored_invalid = candidate("groq", "c", Decimal("1000000001"), Decimal(0))
    estimate = TokenEstimate(1_000_000_000, 1_000_000_000)
    with localcontext() as context:
        context.prec = 3
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        ranked = rank_quality(plan(valid, strategy="quality"), estimate)
    assert ranked.candidates[0].estimated_cost_inr == Decimal("2000000000000")
    assert (
        len(
            rank_quality(
                plan(valid, unscored_invalid, strategy="quality"), TokenEstimate(1, 1)
            ).candidates
        )
        == 1
    )
    with pytest.raises(ValueError, match="price exceeds supported ranking bound"):
        rank_quality(plan(valid, invalid, strategy="quality"), TokenEstimate(1, 1))


def test_quality_rejects_missing_or_wrong_policy_and_invalid_arguments():
    estimate = TokenEstimate(1, 1)
    for discovery in (
        RoutingPlan(None, ()),
        plan(strategy="cheapest"),
        plan(strategy="fastest"),
    ):
        with pytest.raises(ValueError, match="quality routing policy"):
            rank_quality(discovery, estimate)
    with pytest.raises(TypeError):
        rank_quality("not a plan", estimate)
    with pytest.raises(TypeError):
        rank_quality(plan(strategy="quality"), "not an estimate")
