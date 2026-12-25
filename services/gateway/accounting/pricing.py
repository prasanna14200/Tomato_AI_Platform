"""Exact modeled attempt costs from trusted prices and validated token counts."""

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

from services.gateway.api.schemas import ChatCompletionRequest, TokenUsage
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.routing.estimator import (
    DEFAULT_OUTPUT_TOKEN_LIMIT,
    TokenEstimate,
    estimate_tokens,
)
from services.gateway.routing.models import ModelProfile
from services.gateway.routing.policies import MAX_PRICE_FRACTIONAL_DIGITS, _supported_price

from .money import (
    AttemptCost,
    InvalidMoneyError,
    InvalidPricingError,
    InvalidUsageError,
    MissingPricingError,
    MoneyBoundsError,
    UnsupportedPrecisionError,
)

MAX_ACTUAL_TOKENS_PER_FIELD = 10_000_000_000
MAX_ACTUAL_TOTAL_TOKENS = 2 * MAX_ACTUAL_TOKENS_PER_FIELD
_MAX_PRICE_DIGITS = 28  # 10 integer digits and 18 fractional digits.


@dataclass(frozen=True, slots=True)
class PricingSnapshot:
    target: ResolvedTarget
    input_inr_per_million_tokens: Decimal
    output_inr_per_million_tokens: Decimal
    metadata_provenance: str = field(repr=False)

    def __post_init__(self) -> None:
        if type(self.target) is not ResolvedTarget:
            raise InvalidPricingError from None
        for price in (self.input_inr_per_million_tokens, self.output_inr_per_million_tokens):
            if price is None:
                raise MissingPricingError from None
            if type(price) is not Decimal or not price.is_finite() or price.as_tuple().sign:
                raise InvalidPricingError from None
            if not price.is_zero() and len(price.as_tuple().digits) > _MAX_PRICE_DIGITS:
                raise MoneyBoundsError from None
            try:
                _supported_price(price)
            except ValueError:
                if price.as_tuple().exponent < -MAX_PRICE_FRACTIONAL_DIGITS:
                    raise UnsupportedPrecisionError from None
                raise MoneyBoundsError from None
        if (
            type(self.metadata_provenance) is not str
            or not self.metadata_provenance.strip()
            or len(self.metadata_provenance) > 200
        ):
            raise InvalidPricingError from None

    @classmethod
    def from_profile(cls, profile: ModelProfile) -> "PricingSnapshot":
        if type(profile) is not ModelProfile:
            raise InvalidPricingError from None
        if (
            profile.input_inr_per_million_tokens is None
            or profile.output_inr_per_million_tokens is None
        ):
            raise MissingPricingError from None
        return cls(
            profile.target,
            profile.input_inr_per_million_tokens,
            profile.output_inr_per_million_tokens,
            profile.metadata_provenance,
        )


def _per_token_units(price: Decimal) -> int:
    if price.is_zero():
        return 0
    parts = price.as_tuple()
    shift = parts.exponent + 18
    if shift < 0:
        raise UnsupportedPrecisionError from None
    return int("".join(map(str, parts.digits))) * 10**shift


def _cost(input_tokens: int, output_tokens: int, prices: PricingSnapshot) -> AttemptCost:
    units = input_tokens * _per_token_units(
        prices.input_inr_per_million_tokens
    ) + output_tokens * _per_token_units(prices.output_inr_per_million_tokens)
    return AttemptCost(units)


def estimated_cost(tokens: TokenEstimate, prices: PricingSnapshot) -> AttemptCost:
    if type(tokens) is not TokenEstimate or type(prices) is not PricingSnapshot:
        raise InvalidMoneyError from None
    return _cost(tokens.input_tokens, tokens.output_token_limit, prices)


@dataclass(frozen=True, slots=True)
class EstimatedRequestCost:
    tokens: TokenEstimate
    output_limit_source: Literal["max_tokens", "max_completion_tokens", "default"]
    cost: AttemptCost

    def __post_init__(self) -> None:
        if (
            type(self.tokens) is not TokenEstimate
            or type(self.output_limit_source) is not str
            or self.output_limit_source not in {"max_tokens", "max_completion_tokens", "default"}
            or type(self.cost) is not AttemptCost
        ):
            raise InvalidMoneyError from None


def estimate_request_cost(
    request: ChatCompletionRequest,
    prices: PricingSnapshot,
    *,
    default_output_tokens: int = DEFAULT_OUTPUT_TOKEN_LIMIT,
) -> EstimatedRequestCost:
    if type(prices) is not PricingSnapshot:
        raise MissingPricingError from None
    tokens = estimate_tokens(request, default_output_tokens=default_output_tokens)
    source: Literal["max_tokens", "max_completion_tokens", "default"] = (
        "max_tokens"
        if request.max_tokens is not None
        else "max_completion_tokens"
        if request.max_completion_tokens is not None
        else "default"
    )
    return EstimatedRequestCost(tokens, source, estimated_cost(tokens, prices))


def actual_cost(usage: TokenUsage | None, prices: PricingSnapshot) -> AttemptCost:
    if type(prices) is not PricingSnapshot:
        raise MissingPricingError from None
    if type(usage) is not TokenUsage:
        raise InvalidUsageError from None
    prompt, completion, total = usage.prompt_tokens, usage.completion_tokens, usage.total_tokens
    if (
        type(prompt) is not int
        or type(completion) is not int
        or type(total) is not int
        or not 0 <= prompt <= MAX_ACTUAL_TOKENS_PER_FIELD
        or not 0 <= completion <= MAX_ACTUAL_TOKENS_PER_FIELD
        or not 0 <= total <= MAX_ACTUAL_TOTAL_TOKENS
        or total != prompt + completion
    ):
        raise InvalidUsageError from None
    return _cost(prompt, completion, prices)
