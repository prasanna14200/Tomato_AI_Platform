"""Exact per-attempt money and pricing, with no Redis or provider calls."""

from dataclasses import FrozenInstanceError
from decimal import (
    ROUND_DOWN,
    Clamped,
    Decimal,
    Inexact,
    Overflow,
    Rounded,
    Subnormal,
    Underflow,
    localcontext,
)

import pytest

from services.gateway.accounting.money import (
    MAX_ATTEMPT_COST_UNITS,
    AttemptCost,
    InvalidMoneyError,
    InvalidPricingError,
    MoneyBoundsError,
    UnsupportedPrecisionError,
)
from services.gateway.accounting.pricing import (
    MAX_ACTUAL_TOKENS_PER_FIELD,
    EstimatedRequestCost,
    InvalidUsageError,
    MissingPricingError,
    PricingSnapshot,
    actual_cost,
    estimate_request_cost,
    estimated_cost,
)
from services.gateway.api.schemas import ChatCompletionRequest, TokenUsage
from services.gateway.chat.resolver import ResolvedTarget
from services.gateway.routing.estimator import TokenEstimate, estimate_tokens
from services.gateway.routing.models import ModelProfile
from services.gateway.routing.policies import estimate_cost_inr


def prices(input_price: str, output_price: str) -> PricingSnapshot:
    return PricingSnapshot(
        ResolvedTarget("gemini", "synthetic-model"),
        Decimal(input_price),
        Decimal(output_price),
        "synthetic-test",
    )


def request(**changes: object) -> ChatCompletionRequest:
    raw: dict[str, object] = {"model": "auto", "messages": [{"role": "user", "content": "Hi"}]}
    raw.update(changes)
    return ChatCompletionRequest.model_validate(raw)


def test_exact_inr_units_storage_roundtrip_and_smallest_positive() -> None:
    for raw, units in (
        ("0", 0),
        ("0.000000000000000000000001", 1),
        ("1.25", 1_250_000_000_000_000_000_000_000),
        ("1.0000000000000000000000000", 10**24),
        ("20000000000000", MAX_ATTEMPT_COST_UNITS),
    ):
        amount = AttemptCost.from_inr(Decimal(raw))
        assert amount.units == units
        assert AttemptCost.from_storage(amount.to_storage()) == amount
        assert amount.to_inr() == Decimal(raw)


@pytest.mark.parametrize(
    "raw", [Decimal("-0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity"), True, 1.0]
)
def test_invalid_monetary_values_have_fixed_errors(raw: object) -> None:
    with pytest.raises(InvalidMoneyError) as caught:
        AttemptCost.from_inr(raw)  # type: ignore[arg-type]
    assert "synthetic-secret" not in repr(caught.value)


def test_decimal_subclass_is_rejected_without_using_its_representation() -> None:
    class DecimalSubclass(Decimal):
        def __repr__(self) -> str:
            return "synthetic-secret"

    with pytest.raises(InvalidMoneyError) as caught:
        AttemptCost.from_inr(DecimalSubclass("1"))
    assert "synthetic-secret" not in repr(caught.value)


def test_precision_magnitude_and_extreme_exponents_fail_before_conversion() -> None:
    maximum = Decimal("20000000000000")
    assert AttemptCost.from_inr(maximum).units == MAX_ATTEMPT_COST_UNITS
    assert AttemptCost.from_inr(Decimal("19999999999999.999999999999999999999999")).units == (
        MAX_ATTEMPT_COST_UNITS - 1
    )
    with pytest.raises(MoneyBoundsError):
        AttemptCost.from_inr(Decimal("20000000000000.000000000000000000000001"))
    with pytest.raises(UnsupportedPrecisionError):
        AttemptCost.from_inr(Decimal("0.0000000000000000000000001"))
    with pytest.raises(UnsupportedPrecisionError):
        AttemptCost.from_inr(Decimal("1E-1000000"))
    with pytest.raises(MoneyBoundsError):
        AttemptCost.from_inr(Decimal("1E+1000000"))
    with pytest.raises(MoneyBoundsError):
        AttemptCost.from_inr(Decimal("20000000000001"))
    with pytest.raises(MoneyBoundsError):
        AttemptCost.from_inr(Decimal("1." + "0" * 129))


@pytest.mark.parametrize(
    "raw", ["", "00", "01", "-0", "-1", "+1", "1.0", "1e2", " 1", "١", "9" * 1000, True]
)
def test_storage_requires_bounded_canonical_ascii_digits(raw: object) -> None:
    with pytest.raises(InvalidMoneyError):
        AttemptCost.from_storage(raw)  # type: ignore[arg-type]
    assert AttemptCost.from_storage("0").to_storage() == "0"


def test_storage_rejects_numeric_overflow_and_string_subclasses() -> None:
    class StringSubclass(str):
        def __repr__(self) -> str:
            return "synthetic-secret"

    for raw in (str(MAX_ATTEMPT_COST_UNITS + 1), StringSubclass("1")):
        with pytest.raises((MoneyBoundsError, InvalidMoneyError)) as caught:
            AttemptCost.from_storage(raw)
        assert "synthetic-secret" not in repr(caught.value)


def test_direct_cost_validation_and_immutability() -> None:
    class IntSubclass(int):
        pass

    for units in (True, 1.0, Decimal(1), IntSubclass(1), -1):
        with pytest.raises(InvalidMoneyError):
            AttemptCost(units)  # type: ignore[arg-type]
    assert AttemptCost(MAX_ATTEMPT_COST_UNITS).units == MAX_ATTEMPT_COST_UNITS
    with pytest.raises(MoneyBoundsError):
        AttemptCost(MAX_ATTEMPT_COST_UNITS + 1)
    with pytest.raises(FrozenInstanceError):
        AttemptCost(1).units = 2  # type: ignore[misc]


def test_pricing_snapshot_missing_zero_scale_bounds_and_immutability() -> None:
    target = ResolvedTarget("gemini", "synthetic-model")
    missing = ModelProfile(
        target,
        input_inr_per_million_tokens=Decimal(0),
        metadata_provenance="synthetic-test",
    )
    with pytest.raises(MissingPricingError):
        PricingSnapshot.from_profile(missing)
    complete = ModelProfile(
        target,
        input_inr_per_million_tokens=Decimal(0),
        output_inr_per_million_tokens=Decimal(0),
        metadata_provenance="synthetic-test",
    )
    snapshot = PricingSnapshot.from_profile(complete)
    assert estimated_cost(TokenEstimate(1, 1), snapshot).units == 0
    with pytest.raises(FrozenInstanceError):
        snapshot.metadata_provenance = "changed"  # type: ignore[misc]
    with pytest.raises(UnsupportedPrecisionError):
        prices("0.0000000000000000001", "0")
    with pytest.raises(MoneyBoundsError):
        prices("1000000001", "0")
    with pytest.raises(InvalidPricingError):
        prices("-0", "0")
    for malformed in (True, 1.0, Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(InvalidPricingError):
            PricingSnapshot(target, malformed, Decimal(0), "synthetic-test")
    with pytest.raises(InvalidPricingError):
        PricingSnapshot(target, Decimal(0), Decimal(0), "   ")
    with pytest.raises(UnsupportedPrecisionError):
        prices("1E-1000000", "0")
    with pytest.raises(MoneyBoundsError):
        prices("1E+1000000", "0")
    assert "synthetic-secret" not in repr(
        PricingSnapshot(target, Decimal(0), Decimal(0), "synthetic-secret")
    )


def test_exact_estimate_matches_existing_routing_cost_and_maximum() -> None:
    snapshot = prices("0.50", "1.25")
    tokens = TokenEstimate(2, 3)
    amount = estimated_cost(tokens, snapshot)
    assert amount.units == 4_750_000_000_000_000_000
    profile = ModelProfile(
        snapshot.target,
        snapshot.input_inr_per_million_tokens,
        snapshot.output_inr_per_million_tokens,
        metadata_provenance="synthetic-test",
    )
    assert amount.to_inr() == estimate_cost_inr(tokens, profile)
    maximum = estimated_cost(
        TokenEstimate(1_000_000_000, 1_000_000_000), prices("1000000000", "1000000000")
    )
    assert maximum.units == 2 * 10**36
    assert estimated_cost(TokenEstimate(1, 0), prices("0.000000000000000001", "0")).units == 1


def test_estimate_request_identifies_output_limit_source_without_mutating_request() -> None:
    snapshot = prices("1", "2")
    for raw, source, output in (
        ({}, "default", 256),
        ({"max_tokens": 7}, "max_tokens", 7),
        ({"max_completion_tokens": 9}, "max_completion_tokens", 9),
    ):
        value = request(**raw)
        before = value.model_dump(mode="json", by_alias=True)
        estimated = estimate_request_cost(value, snapshot)
        assert estimated.output_limit_source == source
        assert estimated.tokens == estimate_tokens(value)
        assert estimated.tokens.output_token_limit == output
        assert value.model_dump(mode="json", by_alias=True) == before


def test_estimated_request_cost_rejects_invalid_direct_construction() -> None:
    tokens = TokenEstimate(1, 1)
    cost = AttemptCost(0)
    for values in (
        ("wrong", "default", cost),
        (tokens, "invalid", cost),
        (tokens, 1, cost),
        (tokens, "default", "wrong"),
    ):
        with pytest.raises(InvalidMoneyError):
            EstimatedRequestCost(*values)  # type: ignore[arg-type]
    assert EstimatedRequestCost(tokens, "default", cost).tokens is tokens


def test_actual_usage_zero_missing_inconsistent_and_distinct_prices() -> None:
    snapshot = prices("1", "3")
    assert (
        actual_cost(
            TokenUsage(prompt_tokens=0, completion_tokens=0, total_tokens=0), snapshot
        ).units
        == 0
    )
    assert actual_cost(
        TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5), snapshot
    ).to_inr() == Decimal("0.000011")
    with pytest.raises(InvalidUsageError):
        actual_cost(None, snapshot)
    with pytest.raises(InvalidUsageError):
        actual_cost(TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=6), snapshot)
    with pytest.raises(InvalidUsageError):
        actual_cost(
            TokenUsage(
                prompt_tokens=MAX_ACTUAL_TOKENS_PER_FIELD + 1,
                completion_tokens=0,
                total_tokens=MAX_ACTUAL_TOKENS_PER_FIELD + 1,
            ),
            snapshot,
        )
    for malformed in (
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1).model_copy(
            update={"prompt_tokens": True}
        ),
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1).model_copy(
            update={"completion_tokens": -1}
        ),
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1).model_copy(
            update={"total_tokens": True}
        ),
        TokenUsage(prompt_tokens=1, completion_tokens=0, total_tokens=1).model_copy(
            update={"prompt_tokens": MAX_ACTUAL_TOKENS_PER_FIELD + 1}
        ),
    ):
        with pytest.raises(InvalidUsageError):
            actual_cost(malformed, snapshot)


def test_actual_usage_specific_bound_is_distinct_from_estimate_bound() -> None:
    maximum = MAX_ACTUAL_TOKENS_PER_FIELD
    usage = TokenUsage(prompt_tokens=maximum, completion_tokens=maximum, total_tokens=2 * maximum)
    assert actual_cost(usage, prices("1000000000", "1000000000")).units == MAX_ATTEMPT_COST_UNITS


def test_decimal_context_is_unchanged_and_does_not_affect_results() -> None:
    snapshot = prices("0.000000000000000001", "1000000000")
    expected = estimated_cost(TokenEstimate(1_000_000_000, 1_000_000_000), snapshot)
    with localcontext() as context:
        context.prec = 2
        context.Emin = -2
        context.Emax = 2
        context.rounding = ROUND_DOWN
        for trap in (Inexact, Rounded, Overflow, Underflow, Clamped, Subnormal):
            context.traps[trap] = True
        before = context.copy()
        assert prices("0.000000000000000001", "1000000000") == snapshot
        amount = estimated_cost(TokenEstimate(1_000_000_000, 1_000_000_000), snapshot)
        assert amount == expected
        assert AttemptCost.from_inr(Decimal("1.0000000000000000000000000")).units == 10**24
        assert amount.to_inr() == expected.to_inr()
        assert (context.prec, context.Emin, context.Emax, context.rounding) == (
            before.prec,
            before.Emin,
            before.Emax,
            before.rounding,
        )
        assert context.traps == before.traps and context.flags == before.flags
