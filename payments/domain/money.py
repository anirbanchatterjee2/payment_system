"""Money handling.

Floating point arithmetic is never acceptable for money. Every amount in this system is
represented as an integer number of *minor units* (paise, cents, yen) plus an ISO 4217
currency code. :class:`Money` is the single value object allowed to cross the domain
boundary; JSON layers receive/return decimal strings and convert through this type.

Rules encoded here:

* minor units are integers -- addition/subtraction is exact and associative;
* currency exponents follow ISO 4217 (USD -> 2, JPY -> 0, KWD -> 3);
* sub-minor-unit precision is rejected instead of silently rounded;
* fee/percentage maths uses decimal half-up rounding on integers, never floats.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from payments.domain.exceptions import MoneyError

#: ISO 4217 "minor unit" exponents. Anything not listed defaults to 2.
CURRENCY_EXPONENTS: dict[str, int] = {
    "BHD": 3,
    "BIF": 0,
    "CLP": 0,
    "IQD": 3,
    "ISK": 0,
    "JOD": 3,
    "JPY": 0,
    "KMF": 0,
    "KRW": 0,
    "KWD": 3,
    "LYD": 3,
    "OMR": 3,
    "PYG": 0,
    "RWF": 0,
    "TND": 3,
    "UGX": 0,
    "VND": 0,
    "VUV": 0,
    "XAF": 0,
    "XOF": 0,
    "XPF": 0,
}

ZERO_DECIMAL_CURRENCIES = {code for code, exp in CURRENCY_EXPONENTS.items() if exp == 0}


def exponent_for(currency: str) -> int:
    return CURRENCY_EXPONENTS.get(currency.upper(), 2)


def validate_currency(currency: str) -> str:
    if not currency or len(currency) != 3 or not currency.isalpha():
        raise MoneyError("currency must be a 3 letter ISO 4217 code", param="currency")
    return currency.upper()


@dataclass(frozen=True, slots=True)
class Money:
    """An immutable amount of money in minor units."""

    minor: int
    currency: str

    def __post_init__(self) -> None:
        if not isinstance(self.minor, int) or isinstance(self.minor, bool):
            raise MoneyError("minor units must be an integer", param="amount")
        object.__setattr__(self, "currency", validate_currency(self.currency))

    # ------------------------------------------------------------------ constructors
    @classmethod
    def zero(cls, currency: str) -> Money:
        return cls(0, validate_currency(currency))

    @classmethod
    def from_minor(cls, minor: int, currency: str) -> Money:
        return cls(int(minor), validate_currency(currency))

    @classmethod
    def from_decimal(cls, amount: Decimal, currency: str) -> Money:
        currency = validate_currency(currency)
        exponent = exponent_for(currency)
        quantum = Decimal(1).scaleb(-exponent)
        try:
            quantised = amount.quantize(quantum, rounding=ROUND_HALF_UP)
        except (InvalidOperation, ValueError) as exc:  # pragma: no cover - defensive
            raise MoneyError("invalid monetary amount", param="amount") from exc
        if quantised != amount:
            raise MoneyError(
                f"amount has more than {exponent} decimal places for {currency}",
                param="amount",
            )
        return cls(int(quantised * (10**exponent)), currency)

    @classmethod
    def from_string(cls, amount: str, currency: str) -> Money:
        """Parse a user supplied decimal string such as ``"10.50"``."""
        text = amount.strip().replace(",", "") if isinstance(amount, str) else str(amount)
        if not text:
            raise MoneyError("amount must not be empty", param="amount")
        try:
            value = Decimal(text)
        except InvalidOperation as exc:
            raise MoneyError("amount must be a valid decimal number", param="amount") from exc
        if not value.is_finite():
            raise MoneyError("amount must be finite", param="amount")
        if value <= 0:
            raise MoneyError("amount must be greater than zero", param="amount")
        return cls.from_decimal(value, currency)

    # ------------------------------------------------------------------ rendering
    @property
    def exponent(self) -> int:
        return exponent_for(self.currency)

    @property
    def value(self) -> Decimal:
        """The amount as a :class:`~decimal.Decimal` in major units."""
        return Decimal(self.minor).scaleb(-self.exponent)

    def __str__(self) -> str:
        return f"{self.value:.{self.exponent}f}"

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"Money({str(self)!r}, {self.currency!r})"

    def to_dict(self) -> dict[str, object]:
        return {"amount": str(self), "amount_minor": self.minor, "currency": self.currency}

    # ------------------------------------------------------------------ arithmetic
    def _check(self, other: Money) -> None:
        if not isinstance(other, Money):
            return NotImplemented  # type: ignore[return-value]
        if other.currency != self.currency:
            raise MoneyError(
                f"currency mismatch: {self.currency} != {other.currency}", param="currency"
            )

    def __add__(self, other: Money) -> Money:
        result = self._check(other)
        if result is not None:
            return result  # pragma: no cover - type checker only
        return Money(self.minor + other.minor, self.currency)

    def __sub__(self, other: Money) -> Money:
        result = self._check(other)
        if result is not None:
            return result  # pragma: no cover - type checker only
        if other.minor > self.minor:
            raise MoneyError("resulting amount would be negative", param="amount")
        return Money(self.minor - other.minor, self.currency)

    def __neg__(self) -> Money:
        return Money(-self.minor, self.currency)

    def __lt__(self, other: Money) -> bool:
        self._check(other)
        return self.minor < other.minor

    def __le__(self, other: Money) -> bool:
        self._check(other)
        return self.minor <= other.minor

    def __gt__(self, other: Money) -> bool:
        self._check(other)
        return self.minor > other.minor

    def __ge__(self, other: Money) -> bool:
        self._check(other)
        return self.minor >= other.minor

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Money)
            and other.minor == self.minor
            and other.currency == self.currency
        )

    def __hash__(self) -> int:
        return hash((self.minor, self.currency))

    # ------------------------------------------------------------------ derived amounts
    def percentage(self, basis_points: int) -> Money:
        """Take ``basis_points`` (1 bp = 0.01%) of this amount, half-up rounded.

        Computed entirely in integer/decimal space: ``(minor * bps) / 10_000``.
        """
        if basis_points < 0:
            raise MoneyError("basis points must not be negative", param="basis_points")
        raw = (Decimal(self.minor) * Decimal(basis_points)) / Decimal(10_000)
        return Money(int(raw.to_integral_value(rounding=ROUND_HALF_UP)), self.currency)

    def allocate(self, ratios: Iterable[int]) -> list[Money]:
        """Split this amount proportionally without losing or inventing minor units.

        The classic "penny reconciliation" problem: ``100`` split ``[1, 1, 1]`` must yield
        ``[34, 33, 33]`` and not ``[33.33, 33.33, 33.33]``.
        """
        parts = list(ratios)
        if not parts or any(r < 0 for r in parts) or sum(parts) <= 0:
            raise MoneyError("ratios must be a non-empty list of non-negative integers")
        total = sum(parts)
        base = [self.minor * p // total for p in parts]
        remainder = self.minor - sum(base)
        # Distribute leftover minor units one at a time, biggest remainder first.
        leftovers = sorted(
            range(len(parts)),
            key=lambda i: ((self.minor * parts[i]) % total, parts[i]),
            reverse=True,
        )
        for i in range(remainder):
            base[leftovers[i % len(base)]] += 1
        return [Money(v, self.currency) for v in base]
