"""Pure policy ranking over an already eligible discovery plan."""

from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Context, Decimal, Inexact, localcontext

from .estimator import TokenEstimate
from .models import ModelProfile, RoutingCandidate, RoutingPlan

MAX_PRICE_INR_PER_MILLION_TOKENS = Decimal("1000000000")
MAX_PRICE_FRACTIONAL_DIGITS = 18
_MILLION = Decimal("1000000")


@dataclass(frozen=True, slots=True)
class RankedCandidate:
    """One candidate with a strategy-specific Decimal score and optional INR cost."""

    candidate: RoutingCandidate
    score: Decimal
    estimated_cost_inr: Decimal | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.candidate, RoutingCandidate):
            raise ValueError("ranked candidate requires RoutingCandidate")
        for value in (self.score, self.estimated_cost_inr):
            if value is not None and (
                not isinstance(value, Decimal) or not value.is_finite() or value < 0
            ):
                raise ValueError("ranking values must be finite non-negative Decimals")

    @property
    def target(self):
        return self.candidate.target


@dataclass(frozen=True, slots=True)
class RankedPlan:
    """Policy-ordered candidates separate from the lexical discovery plan."""

    discovery_plan: RoutingPlan
    token_estimate: TokenEstimate
    candidates: tuple[RankedCandidate, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.discovery_plan, RoutingPlan) or not isinstance(
            self.token_estimate, TokenEstimate
        ):
            raise ValueError("ranked plan requires discovery plan and token estimate")
        if not isinstance(self.candidates, tuple) or any(
            not isinstance(item, RankedCandidate) for item in self.candidates
        ):
            raise ValueError("ranked candidates must be a tuple")
        targets = [item.target for item in self.candidates]
        if len(set(targets)) != len(targets):
            raise ValueError("ranked plan contains duplicate targets")
        eligible = {item.target: item for item in self.discovery_plan.candidates}
        if any(eligible.get(item.target) != item.candidate for item in self.candidates):
            raise ValueError("ranked candidate is not in the discovery plan")


def _supported_price(value: Decimal) -> None:
    if value > MAX_PRICE_INR_PER_MILLION_TOKENS:
        raise ValueError("price exceeds supported ranking bound")
    if value != 0 and value.as_tuple().exponent < -MAX_PRICE_FRACTIONAL_DIGITS:
        raise ValueError("price exceeds supported decimal scale")


def estimate_cost_inr(estimate: TokenEstimate, profile: ModelProfile) -> Decimal | None:
    """Return exact INR estimate, or None when either price is unknown."""
    if not isinstance(estimate, TokenEstimate) or not isinstance(profile, ModelProfile):
        raise TypeError("estimate and profile have invalid types")
    input_price = profile.input_inr_per_million_tokens
    output_price = profile.output_inr_per_million_tokens
    if input_price is None or output_price is None:
        return None
    _supported_price(input_price)
    _supported_price(output_price)
    # A fresh context fixes precision, rounding and exponent limits regardless of caller state.
    input_price = Decimal(0) if input_price.is_zero() else input_price
    output_price = Decimal(0) if output_price.is_zero() else output_price
    with localcontext(Context(prec=64, rounding=ROUND_HALF_EVEN, Emin=-100, Emax=100)) as context:
        context.traps[Inexact] = True
        return (
            Decimal(estimate.input_tokens) * input_price
            + Decimal(estimate.output_token_limit) * output_price
        ) / _MILLION


def rank_cheapest(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan:
    """Exclude unpriced candidates, then sort exact costs with lexical ties."""
    if not isinstance(plan, RoutingPlan) or not isinstance(estimate, TokenEstimate):
        raise TypeError("plan and estimate have invalid types")
    if plan.policy is None or plan.policy.strategy != "cheapest":
        raise ValueError("cheapest ranking requires a cheapest routing policy")
    priced: list[RankedCandidate] = []
    for candidate in plan.candidates:
        cost = estimate_cost_inr(estimate, candidate.profile)
        if cost is not None:
            priced.append(RankedCandidate(candidate, score=cost, estimated_cost_inr=cost))
    priced.sort(key=lambda item: (item.score, item.target.provider, item.target.model))
    return RankedPlan(plan, estimate, tuple(priced))


def rank_fastest(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan:
    """Order latency-known candidates by estimated milliseconds with lexical ties."""
    if not isinstance(plan, RoutingPlan) or not isinstance(estimate, TokenEstimate):
        raise TypeError("plan and estimate have invalid types")
    if plan.policy is None or plan.policy.strategy != "fastest":
        raise ValueError("fastest ranking requires a fastest routing policy")
    ranked: list[RankedCandidate] = []
    for candidate in plan.candidates:
        latency = candidate.profile.latency_estimate_ms
        if latency is None:
            continue
        ranked.append(
            RankedCandidate(
                candidate,
                score=latency,
                estimated_cost_inr=estimate_cost_inr(estimate, candidate.profile),
            )
        )
    ranked.sort(key=lambda item: (item.score, item.target.provider, item.target.model))
    return RankedPlan(plan, estimate, tuple(ranked))


def rank_quality(plan: RoutingPlan, estimate: TokenEstimate) -> RankedPlan:
    """Order quality-known candidates by descending score with lexical ties."""
    if not isinstance(plan, RoutingPlan) or not isinstance(estimate, TokenEstimate):
        raise TypeError("plan and estimate have invalid types")
    if plan.policy is None or plan.policy.strategy != "quality":
        raise ValueError("quality ranking requires a quality routing policy")
    ranked: list[RankedCandidate] = []
    for candidate in plan.candidates:
        quality = candidate.profile.quality_score
        if quality is None:
            continue
        ranked.append(
            RankedCandidate(
                candidate,
                score=quality,
                estimated_cost_inr=estimate_cost_inr(estimate, candidate.profile),
            )
        )
    # Decimal unary negation rounds in the caller's context; copy_negate does not.
    ranked.sort(
        key=lambda item: (item.score.copy_negate(), item.target.provider, item.target.model)
    )
    return RankedPlan(plan, estimate, tuple(ranked))
