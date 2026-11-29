"""Request/response schemas for the v1 API.

Money is exchanged as a decimal *string* (``"10.50"``) in requests and is echoed back
alongside ``amount_minor`` so clients never have to guess how a float was rounded.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from payments.domain.enums import ApiKeyScope, CaptureMethod
from payments.domain.money import Money


# --------------------------------------------------------------------------------------
# Requests
# --------------------------------------------------------------------------------------
class PaymentMethodIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    type: Literal["card", "bank_transfer", "wallet"] = "card"
    token: str = Field(min_length=1, max_length=128, description="Processor payment-method token")
    last4: str | None = Field(default=None, max_length=4)
    brand: str | None = Field(default=None, max_length=24)
    exp_month: int | None = Field(default=None, ge=1, le=12)
    exp_year: int | None = Field(default=None, ge=2000, le=2100)


class RiskContextIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    ip_address: str | None = None
    email: str | None = None
    user_agent: str | None = None
    country: str | None = Field(default=None, min_length=2, max_length=2)
    device_id: str | None = None


class CreatePaymentIn(BaseModel):
    """``POST /v1/payments``."""

    model_config = ConfigDict(
        extra="ignore",
        json_schema_extra={
            "example": {
                "amount": "10.50",
                "currency": "USD",
                "customer_id": "cus_demo",
                "payment_method": {
                    "type": "card",
                    "token": "tok_visa",
                    "brand": "visa",
                    "last4": "4242",
                },
                "description": "Demo payment",
                "metadata": {"order_id": "order_demo_001"},
            }
        },
    )

    amount: str = Field(description='Decimal string in major units, e.g. "10.50"')
    currency: str = Field(min_length=3, max_length=3, description="ISO 4217 code")
    payment_method: PaymentMethodIn
    customer_id: str | None = Field(default=None, max_length=64)
    capture_method: CaptureMethod = CaptureMethod.AUTOMATIC
    description: str | None = Field(default=None, max_length=500)
    statement_descriptor: str | None = Field(default=None, max_length=64)
    metadata: dict[str, Any] = Field(default_factory=dict)
    risk_context: RiskContextIn = Field(default_factory=RiskContextIn)

    @field_validator("currency")
    @classmethod
    def _upper(cls, value: str) -> str:
        return value.upper()

    def amount_minor(self) -> int:
        return Money.from_string(self.amount, self.currency).minor


class CapturePaymentIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    amount: str | None = Field(
        default=None,
        description="Optional amount in major units; must equal the authorised amount today.",
    )


class CancelPaymentIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    reason: str | None = Field(default=None, max_length=64)


class CreateRefundIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    amount: str | None = Field(
        default=None,
        description="Major units; omit to refund the full remaining balance.",
    )
    currency: str | None = Field(default=None, min_length=3, max_length=3)
    reason: str | None = Field(default=None, max_length=64)

    @field_validator("currency")
    @classmethod
    def _upper(cls, value: str | None) -> str | None:
        return value.upper() if value else value


class CreateSubscriptionIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    url: str = Field(max_length=2000, description="HTTPS endpoint that will receive events")
    event_types: list[str] = Field(default_factory=lambda: ["*"])
    description: str | None = Field(default=None, max_length=200)
    secret: str | None = Field(
        default=None,
        min_length=16,
        max_length=128,
        description="Signing secret; generated when omitted",
    )


class CreateApiKeyIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(min_length=1, max_length=120)
    merchant_id: str = Field(min_length=1, max_length=64)
    scopes: list[ApiKeyScope] = Field(default_factory=lambda: [ApiKeyScope.PAYMENTS_READ])
    expires_at: datetime | None = None


class SettleIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    merchant_id: str
    currency: str = Field(min_length=3, max_length=3)
    reference: str | None = Field(default=None, max_length=128)

    @field_validator("currency")
    @classmethod
    def _upper(cls, value: str) -> str:
        return value.upper()


class ReconcileIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    merchant_id: str | None = None
    lookback_minutes: int | None = Field(default=None, ge=1, le=10_080)


class ListQuery(BaseModel):
    model_config = ConfigDict(extra="ignore")

    limit: int = Field(default=25, ge=1, le=100)
    cursor: str | None = None


# --------------------------------------------------------------------------------------
# Responses
# --------------------------------------------------------------------------------------
class ErrorBody(BaseModel):
    type: str
    code: str
    message: str
    param: str | None = None
    details: dict[str, Any] | None = None
    request_id: str | None = None


class ErrorResponse(BaseModel):
    error: ErrorBody


class PaymentOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "payment"
    status: str
    amount: str
    amount_minor: int
    currency: str
    created_at: datetime | None = None


class RefundOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "refund"
    status: str
    amount: str
    amount_minor: int
    currency: str
    payment_id: str


class ListOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    object: str = "list"
    data: list[dict[str, Any]]
    has_more: bool = False
    next_cursor: str | None = None


class HealthOut(BaseModel):
    status: str
    checks: dict[str, Any] = Field(default_factory=dict)


class BalanceOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    merchant_id: str
    currency: str
    payable_minor: int
    settled_to_date_minor: int
    as_of: str


class ApiKeyOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "api_key"
    name: str
    prefix: str
    scopes: list[str]
    status: str
    secret: str | None = None


class SubscriptionOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "webhook_subscription"
    url: str
    event_types: list[str]
    status: str


class DeliveryOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "webhook_delivery"
    status: str
    attempts: int
    event_type: str


class SettlementOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "settlement"
    amount: str
    amount_minor: int
    currency: str
    status: str


class ReconciliationOut(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str
    object: str = "reconciliation_report"
    status: str
    matched: int
    discrepancies: int
