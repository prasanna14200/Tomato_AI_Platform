"""Exact nonnegative per-attempt INR amounts in 10^-24 INR units."""

import re
from dataclasses import dataclass
from decimal import Decimal

SCALE_DIGITS = 24
UNITS_PER_INR = 10**SCALE_DIGITS
# 2 * (10^10 usage tokens * 10^9 INR price) / 10^6 = 2 * 10^13 INR.
MAX_ATTEMPT_COST_UNITS = 2 * 10**37
MAX_DECIMAL_INPUT_DIGITS = 128
_STORAGE = re.compile(r"(?:0|[1-9][0-9]*)\Z")


class AccountingError(ValueError):
    """Base for fixed accounting diagnostics."""


class InvalidMoneyError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Invalid monetary representation.")


class UnsupportedPrecisionError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Monetary precision is unsupported.")


class MoneyBoundsError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Monetary amount exceeds the supported per-attempt bound.")


class MissingPricingError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Trusted model pricing is unavailable.")


class InvalidPricingError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Trusted model pricing is invalid.")


class InvalidUsageError(AccountingError):
    def __init__(self) -> None:
        super().__init__("Actual token usage is unavailable or invalid.")


@dataclass(frozen=True, slots=True)
class AttemptCost:
    """Nonnegative modeled cost for one attempt, not a cumulative balance."""

    units: int

    def __post_init__(self) -> None:
        if type(self.units) is not int or self.units < 0:
            raise InvalidMoneyError from None
        if self.units > MAX_ATTEMPT_COST_UNITS:
            raise MoneyBoundsError from None

    @classmethod
    def from_inr(cls, value: Decimal) -> "AttemptCost":
        if type(value) is not Decimal or not value.is_finite() or value.as_tuple().sign:
            raise InvalidMoneyError from None
        digits = value.as_tuple().digits
        if len(digits) > MAX_DECIMAL_INPUT_DIGITS:
            raise MoneyBoundsError from None
        if value.is_zero():
            return cls(0)
        shift = value.as_tuple().exponent + SCALE_DIGITS
        if shift >= 0:
            if len(digits) + shift > 38:
                raise MoneyBoundsError from None
            units = int("".join(map(str, digits))) * 10**shift
        else:
            places = -shift
            if places >= len(digits) or any(digit != 0 for digit in digits[-places:]):
                raise UnsupportedPrecisionError from None
            if len(digits) - places > 38:
                raise MoneyBoundsError from None
            units = int("".join(map(str, digits[:-places])))
        return cls(units)

    @classmethod
    def from_storage(cls, raw: str) -> "AttemptCost":
        if type(raw) is not str or not raw or len(raw) > 38 or not _STORAGE.fullmatch(raw):
            raise InvalidMoneyError from None
        return cls(int(raw))

    def to_storage(self) -> str:
        return str(self.units)

    def to_inr(self) -> Decimal:
        if self.units == 0:
            return Decimal(0)
        digits = tuple(int(character) for character in str(self.units))
        return Decimal((0, digits, -SCALE_DIGITS))
