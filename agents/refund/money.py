"""Exact synthetic refund amounts in integer INR paise.

This is a refund-domain contract. It is not gateway ``AttemptCost`` and it does
not record provider expenditure, settle a budget, or move real funds.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from types import NotImplementedType

# Provisional engineering ceiling: INR 1,000,000.00, matching the existing
# evaluation budget maximum. It is not an organizer refund limit.
MAX_PAISE = 100_000_000
PAISE_PER_INR = 100
CURRENCY_INR = "INR"

_MESSAGES: dict[str, str] = {
    "invalid_contract": "Invalid refund contract.",
    "invalid_identity": "Invalid refund identity.",
    "invalid_money": "Invalid refund monetary amount.",
    "unsupported_currency": "Unsupported refund currency.",
    "invalid_order": "Invalid order snapshot.",
    "amount_exceeds_original": "Refunded amount exceeds original amount.",
    "invalid_state": "Invalid refund domain state.",
    "invalid_request": "Invalid refund request.",
    "amount_not_positive": "Refund request amount must be positive.",
    "invalid_decision": "Invalid refund decision.",
    "inconsistent_decision": "Refund decision outcome and reason disagree.",
    "unknown_reason": "Unknown refund decision reason.",
    "invalid_record": "Invalid refund record.",
    "identity_mismatch": "Refund identity relationship mismatch.",
}


class RefundContractError(ValueError):
    """Sanitized contract error. The message never echoes the rejected value."""

    def __init__(self, reason: str) -> None:
        code = reason if type(reason) is str and reason in _MESSAGES else "invalid_contract"
        self.reason = code
        super().__init__(_MESSAGES[code])


class _RedactedRepr:
    __slots__ = ()

    def __repr__(self) -> str:
        return f"{type(self).__name__}(<redacted>)"


def _paise_from_decimal(value: object) -> int:
    if type(value) is not Decimal or not value.is_finite():
        raise RefundContractError("invalid_money")
    sign, digits, exponent = value.as_tuple()
    if sign or type(exponent) is not int or type(digits) is not tuple:
        raise RefundContractError("invalid_money")
    if any(type(digit) is not int or not 0 <= digit <= 9 for digit in digits):
        raise RefundContractError("invalid_money")
    # More than two fractional digits is excess precision, including trailing zeros.
    if exponent < -2 or len(digits) > 12:
        raise RefundContractError("invalid_money")
    coefficient = 0 if digits == (0,) else int("".join(str(digit) for digit in digits))
    if coefficient == 0:
        return 0
    power = exponent + 2
    if power < 0 or power > 8:
        raise RefundContractError("invalid_money")
    paise = coefficient * 10**power
    if type(paise) is not int or paise > MAX_PAISE:
        raise RefundContractError("invalid_money")
    return paise


def money_from_inr_decimal(value: object) -> Money:
    """Convert an exact decimal rupee amount to paise without rounding."""
    return Money(_paise_from_decimal(value))


@dataclass(frozen=True, slots=True, repr=False)
class Money(_RedactedRepr):
    """Nonnegative INR amount stored as integer paise. Zero is a valid balance."""

    paise: int
    currency: str = CURRENCY_INR

    def __post_init__(self) -> None:
        if type(self.currency) is not str or self.currency != CURRENCY_INR:
            raise RefundContractError("unsupported_currency")
        if type(self.paise) is not int or self.paise < 0 or self.paise > MAX_PAISE:
            raise RefundContractError("invalid_money")

    def __add__(self, other: object) -> Money | NotImplementedType:
        if type(other) is not Money:
            return NotImplemented
        self.__post_init__()
        other.__post_init__()
        return Money(self.paise + other.paise)

    def __sub__(self, other: object) -> Money | NotImplementedType:
        if type(other) is not Money:
            return NotImplemented
        self.__post_init__()
        other.__post_init__()
        return Money(self.paise - other.paise)
