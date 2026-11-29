"""Domain enumerations.

These are the vocabulary of the payment domain. They are intentionally free of any
infrastructure import so they can be used by the domain layer, the persistence layer and
the API layer alike.
"""

from __future__ import annotations

from enum import StrEnum


class PaymentStatus(StrEnum):
    """Lifecycle of a payment intent.

    The full state machine lives in :mod:`payments.domain.state_machine`.
    """

    PROCESSING = "processing"
    REQUIRES_ACTION = "requires_action"
    AUTHORIZED = "authorized"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELED = "canceled"
    PARTIALLY_REFUNDED = "partially_refunded"
    REFUNDED = "refunded"

    @property
    def is_terminal(self) -> bool:
        return self in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED, PaymentStatus.CANCELED}

    @property
    def is_final_money_movement(self) -> bool:
        """Statuses that represent money actually having moved."""
        return self in {
            PaymentStatus.SUCCEEDED,
            PaymentStatus.PARTIALLY_REFUNDED,
            PaymentStatus.REFUNDED,
        }


class RefundStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class CaptureMethod(StrEnum):
    AUTOMATIC = "automatic"
    MANUAL = "manual"


class PaymentMethodType(StrEnum):
    CARD = "card"
    BANK_TRANSFER = "bank_transfer"
    WALLET = "wallet"


class PspOutcome(StrEnum):
    """Normalised outcome returned by a payment service provider adapter."""

    SUCCEEDED = "succeeded"
    AUTHORIZED = "authorized"
    PROCESSING = "processing"
    REQUIRES_ACTION = "requires_action"
    FAILED = "failed"


class FailureReason(StrEnum):
    CARD_DECLINED = "card_declined"
    INSUFFICIENT_FUNDS = "insufficient_funds"
    EXPIRED_CARD = "expired_card"
    CVC_CHECK_FAILED = "cvc_check_failed"
    PROCESSOR_ERROR = "processor_error"
    DO_NOT_HONOR = "do_not_honor"
    RISK_DECLINED = "risk_declined"
    PROVIDER_TIMEOUT = "provider_timeout"
    PROVIDER_UNAVAILABLE = "provider_unavailable"
    INVALID_PAYMENT_METHOD = "invalid_payment_method"
    AMOUNT_EXCEEDS_LIMIT = "amount_exceeds_limit"
    VELOCITY_EXCEEDED = "velocity_exceeded"
    BLOCKED_CUSTOMER = "blocked_customer"
    CANCELED_BY_MERCHANT = "canceled_by_merchant"


class OutboxStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"  # claimed by a worker; must be reaped if that worker dies
    PUBLISHED = "published"
    FAILED = "failed"  # exhausted its attempts; parked for manual replay


class DeliveryStatus(StrEnum):
    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"


class LedgerAccountType(StrEnum):
    """Double-entry ledger account categories.

    ``INTERNAL`` accounts track money held by the platform itself, ``MERCHANT`` accounts
    track funds owed to a connected merchant, ``FEE`` accounts track revenue recognised by
    the platform and ``SUSPENSE`` absorbs anything that cannot be classified yet (it must
    always net to zero after a settlement cycle).
    """

    INTERNAL = "internal"
    MERCHANT = "merchant"
    FEE = "fee"
    SUSPENSE = "suspense"


class EntryDirection(StrEnum):
    DEBIT = "debit"
    CREDIT = "credit"


class IdempotencyScope(StrEnum):
    PAYMENT_CREATE = "payment_create"
    PAYMENT_CAPTURE = "payment_capture"
    PAYMENT_CANCEL = "payment_cancel"
    REFUND_CREATE = "refund_create"
    SETTLEMENT_RUN = "settlement_run"


class RiskDecision(StrEnum):
    APPROVE = "approve"
    REVIEW = "review"
    DECLINE = "decline"


class ReconciliationStatus(StrEnum):
    MATCHED = "matched"
    MISSING_LOCALLY = "missing_locally"
    MISSING_AT_PSP = "missing_at_psp"
    AMOUNT_MISMATCH = "amount_mismatch"
    STATUS_MISMATCH = "status_mismatch"


class ApiKeyScope(StrEnum):
    PAYMENTS_READ = "payments:read"
    PAYMENTS_WRITE = "payments:write"
    REFUNDS_WRITE = "refunds:write"
    LEDGER_READ = "ledger:read"
    ADMIN = "admin"


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"
