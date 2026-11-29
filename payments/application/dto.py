"""Application-level command objects.

Commands are plain dataclasses: they are validated at the API boundary (Pydantic) and
then converted once, so services never see raw HTTP payloads.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from payments.domain.enums import CaptureMethod, PaymentMethodType


@dataclass(slots=True)
class PaymentMethodDetails:
    type: str = PaymentMethodType.CARD.value
    token: str = ""
    last4: str | None = None
    brand: str | None = None
    exp_month: int | None = None
    exp_year: int | None = None


@dataclass(slots=True)
class RiskContext:
    ip_address: str | None = None
    email: str | None = None
    user_agent: str | None = None
    country: str | None = None
    device_id: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            key: value
            for key, value in (
                ("ip_address", self.ip_address),
                ("email", self.email),
                ("user_agent", self.user_agent),
                ("country", self.country),
                ("device_id", self.device_id),
            )
            if value
        }


@dataclass(slots=True)
class CreatePaymentCommand:
    merchant_id: str
    amount_minor: int
    currency: str
    payment_method: PaymentMethodDetails
    customer_id: str | None = None
    capture_method: CaptureMethod = CaptureMethod.AUTOMATIC
    description: str | None = None
    statement_descriptor: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    idempotency_key: str | None = None
    risk_context: RiskContext = field(default_factory=RiskContext)


@dataclass(slots=True)
class CapturePaymentCommand:
    payment_id: str
    merchant_id: str
    #: Decimal string in major units; ``None`` captures the full authorised amount.
    #: Kept as a string until the payment is loaded so the payment's own currency
    #: exponent (USD=2, JPY=0, ...) is what performs the conversion.
    amount: str | None = None
    idempotency_key: str | None = None


@dataclass(slots=True)
class CancelPaymentCommand:
    payment_id: str
    merchant_id: str
    idempotency_key: str | None = None
    reason: str | None = None


@dataclass(slots=True)
class CreateRefundCommand:
    payment_id: str
    merchant_id: str
    #: Decimal string in major units; ``None`` refunds the remaining balance.
    amount: str | None = None
    currency: str | None = None
    reason: str | None = None
    idempotency_key: str | None = None
    created_by: str | None = None


@dataclass(slots=True)
class IdempotencyResult:
    status_code: int
    body: dict[str, Any]
    replayed: bool = False
    resource_id: str | None = None
