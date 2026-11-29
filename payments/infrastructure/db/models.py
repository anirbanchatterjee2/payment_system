"""SQLAlchemy 2.0 ORM models.

Design notes
------------
* Every money column is a **BIGINT of minor units**. No floats, no ``NUMERIC`` rounding
  surprises, no dialect differences between Postgres and SQLite.
* Timestamps are timezone-aware and always written in UTC from Python, never from the
  database clock, so a container in a different region cannot skew ordering.
* ``payments.version`` implements optimistic concurrency: any code path that mutates a
  payment must increment it, and a stale writer gets a clean ``StaleDataError``.
* JSON columns use the portable ``sa.JSON`` type so the same schema runs on Postgres in
  production and SQLite in a laptop's single-process dev mode.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from payments.domain.enums import (
    ApiKeyScope,
    CaptureMethod,
    DeliveryStatus,
    EntryDirection,
    OutboxStatus,
    PaymentMethodType,
    PaymentStatus,
    RefundStatus,
)


def utcnow() -> datetime:
    return datetime.now(UTC)


def generate_uuid() -> str:
    return uuid.uuid4().hex


class Base(DeclarativeBase):
    type_annotation_map = {dict[str, Any]: JSON, list[str]: JSON}


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow, nullable=False
    )


# --------------------------------------------------------------------------------------
# API keys / tenancy
# --------------------------------------------------------------------------------------
class ApiKey(Base, TimestampMixin):
    __tablename__ = "api_keys"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    key_prefix: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    key_hash: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="active")
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @property
    def scope_values(self) -> list[str]:
        return [str(s) for s in (self.scopes or [])]

    def has_scope(self, scope: ApiKeyScope | str) -> bool:
        wanted = str(scope)
        values = self.scope_values
        return "admin" in values or wanted in values


# --------------------------------------------------------------------------------------
# Payments
# --------------------------------------------------------------------------------------
class Payment(Base, TimestampMixin):
    __tablename__ = "payments"
    __table_args__ = (
        Index("ix_payments_merchant_created", "merchant_id", "created_at"),
        Index("ix_payments_customer_created", "customer_id", "created_at"),
        Index("ix_payments_status_created", "status", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    customer_id: Mapped[str | None] = mapped_column(String(64), index=True)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    capture_method: Mapped[str] = mapped_column(
        String(16), nullable=False, default=CaptureMethod.AUTOMATIC.value
    )

    payment_method_type: Mapped[str] = mapped_column(
        String(32), nullable=False, default=PaymentMethodType.CARD.value
    )
    payment_method_token: Mapped[str] = mapped_column(String(128), nullable=False)
    card_last4: Mapped[str | None] = mapped_column(String(4))
    card_brand: Mapped[str | None] = mapped_column(String(24))
    card_exp_month: Mapped[int | None] = mapped_column(Integer)
    card_exp_year: Mapped[int | None] = mapped_column(Integer)

    description: Mapped[str | None] = mapped_column(Text)
    statement_descriptor: Mapped[str | None] = mapped_column(String(64))
    #: In-flight PSP operation (``capture`` / ``cancel``) that a worker is responsible
    #: for. Cleared when the operation reaches a terminal outcome; the sweeper uses it to
    #: redispatch work interrupted by a crash.
    pending_action: Mapped[str | None] = mapped_column(String(24))
    #: Named ``metadata_json`` because the ORM attribute ``metadata`` is reserved for the
    #: table metadata object; the column name stays ``metadata`` for the SQL schema.
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSON, nullable=False, default=dict
    )

    #: Provider (PSP) identifier, assigned once the PSP accepts the charge.
    provider_ref: Mapped[str | None] = mapped_column(String(128), index=True)
    provider_status: Mapped[str | None] = mapped_column(String(48))
    failure_reason: Mapped[str | None] = mapped_column(String(64))
    failure_message: Mapped[str | None] = mapped_column(Text)

    refunded_minor: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    #: Platform fee recognised when the capture was posted; used to refund fees
    #: proportionally instead of recomputing a rate at refund time.
    fee_minor: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    captured_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    authorized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    #: Optimistic concurrency token.
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    #: Dispatch bookkeeping for the "call the PSP" worker.
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    #: Monotonic lease token; a worker that lost its lease cannot write the result back.
    lease_token: Mapped[str | None] = mapped_column(String(64))

    risk_decision: Mapped[str | None] = mapped_column(String(16))
    risk_reasons: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)

    idempotency_key: Mapped[str | None] = mapped_column(String(128))

    refunds: Mapped[list[Refund]] = relationship(
        back_populates="payment", cascade="all, delete-orphan", lazy="selectin"
    )

    @property
    def refundable_minor(self) -> int:
        return max(self.amount_minor - self.refunded_minor, 0)

    @property
    def is_refundable(self) -> bool:
        return self.status in {
            PaymentStatus.SUCCEEDED.value,
            PaymentStatus.PARTIALLY_REFUNDED.value,
        }


# --------------------------------------------------------------------------------------
# Refunds
# --------------------------------------------------------------------------------------
class Refund(Base, TimestampMixin):
    __tablename__ = "refunds"
    __table_args__ = (
        Index("ix_refunds_status_created", "status", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    payment_id: Mapped[str] = mapped_column(
        ForeignKey("payments.id", ondelete="CASCADE"), nullable=False, index=True
    )
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default=RefundStatus.PENDING.value)
    reason: Mapped[str | None] = mapped_column(String(64))
    failure_reason: Mapped[str | None] = mapped_column(String(64))
    provider_ref: Mapped[str | None] = mapped_column(String(128), index=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(128))
    created_by: Mapped[str | None] = mapped_column(String(64))
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    payment: Mapped[Payment] = relationship(back_populates="refunds")


# --------------------------------------------------------------------------------------
# Double-entry ledger
# --------------------------------------------------------------------------------------
class LedgerAccount(Base, TimestampMixin):
    __tablename__ = "ledger_accounts"
    __table_args__ = (
        UniqueConstraint("account_type", "owner_id", "currency", name="uq_ledger_account"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    account_type: Mapped[str] = mapped_column(String(24), nullable=False)
    #: ``platform`` for house accounts, a merchant id for merchant accounts.
    owner_id: Mapped[str] = mapped_column(String(64), nullable=False, default="platform")
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    #: Denormalised cache of ``SUM(entries.amount_minor)`` maintained inside the same
    #: transaction that writes the entries, under a row lock.
    balance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")

    entries: Mapped[list[LedgerEntry]] = relationship(back_populates="account")


class LedgerEntry(Base):
    """One side of a balanced double-entry transfer."""

    __tablename__ = "ledger_entries"
    __table_args__ = (
        Index("ix_ledger_entries_account_created", "account_id", "created_at"),
        Index("ix_ledger_entries_ref", "ref_type", "ref_id"),
        Index("ix_ledger_entries_transfer", "transfer_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    #: All entries belonging to one atomic movement share this id and MUST sum to zero.
    transfer_id: Mapped[str] = mapped_column(String(64), nullable=False)
    account_id: Mapped[str] = mapped_column(
        ForeignKey("ledger_accounts.id", ondelete="RESTRICT"), nullable=False
    )
    direction: Mapped[str] = mapped_column(String(8), nullable=False)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    purpose: Mapped[str] = mapped_column(String(48), nullable=False)
    ref_type: Mapped[str] = mapped_column(String(32), nullable=False)
    ref_id: Mapped[str] = mapped_column(String(64), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSON, nullable=False, default=dict
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )

    account: Mapped[LedgerAccount] = relationship(back_populates="entries")

    @property
    def signed_minor(self) -> int:
        return self.amount_minor if self.direction == EntryDirection.DEBIT.value else -self.amount_minor


# --------------------------------------------------------------------------------------
# Transactional outbox
# --------------------------------------------------------------------------------------
class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        Index("ix_outbox_poll", "status", "next_attempt_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    topic: Mapped[str] = mapped_column(String(96), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(48), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default=OutboxStatus.PENDING.value)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=20)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )
    last_error: Mapped[str | None] = mapped_column(Text)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )


# --------------------------------------------------------------------------------------
# Merchant-facing webhook subscriptions and deliveries
# --------------------------------------------------------------------------------------
class WebhookSubscription(Base, TimestampMixin):
    __tablename__ = "webhook_subscriptions"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str | None] = mapped_column(String(200))
    #: Stored, then used to sign outbound payloads. Rotated via the subscriptions API.
    secret: Mapped[str] = mapped_column(String(128), nullable=False)
    event_types: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WebhookDelivery(Base):
    __tablename__ = "webhook_deliveries"
    __table_args__ = (
        Index("ix_webhook_deliveries_poll", "status", "next_attempt_at"),
        UniqueConstraint("subscription_id", "event_id", name="uq_webhook_delivery_per_sub"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    subscription_id: Mapped[str] = mapped_column(
        ForeignKey("webhook_subscriptions.id", ondelete="CASCADE"), nullable=False, index=True
    )
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    event_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    event_type: Mapped[str] = mapped_column(String(96), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default=DeliveryStatus.PENDING.value)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )
    last_error: Mapped[str | None] = mapped_column(Text)
    response_status: Mapped[int | None] = mapped_column(Integer)
    dead_letter: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )


# --------------------------------------------------------------------------------------
# Inbound PSP events (replay protection / audit)
# --------------------------------------------------------------------------------------
class PspEvent(Base):
    """Every webhook we accept from the PSP, stored once, keyed by the PSP's event id."""

    __tablename__ = "psp_events"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(96), nullable=False)
    provider_ref: Mapped[str | None] = mapped_column(String(128), index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    signature_valid: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    payment_id: Mapped[str | None] = mapped_column(String(64), index=True)
    applied: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )


# --------------------------------------------------------------------------------------
# Idempotency records
# --------------------------------------------------------------------------------------
class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    __table_args__ = (
        UniqueConstraint("merchant_id", "scope", "key", name="uq_idempotency_key"),
        Index("ix_idempotency_expires", "expires_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False)
    scope: Mapped[str] = mapped_column(String(48), nullable=False)
    key: Mapped[str] = mapped_column(String(128), nullable=False)
    #: SHA-256 of the canonicalised request body -- a reused key with a different body is
    #: a client bug and must be rejected loudly rather than silently returning a stale row.
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="in_progress")
    response_status: Mapped[int | None] = mapped_column(Integer)
    response_body: Mapped[dict[str, Any] | None] = mapped_column(JSON)
    resource_id: Mapped[str | None] = mapped_column(String(64), index=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


# --------------------------------------------------------------------------------------
# Reconciliation
# --------------------------------------------------------------------------------------
class ReconciliationReport(Base):
    __tablename__ = "reconciliation_reports"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str | None] = mapped_column(String(64), index=True)
    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    window_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="running")
    matched: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    discrepancies: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )
    items: Mapped[list[ReconciliationItem]] = relationship(
        back_populates="report", cascade="all, delete-orphan", lazy="selectin"
    )


class ReconciliationItem(Base):
    __tablename__ = "reconciliation_items"
    __table_args__ = (UniqueConstraint("report_id", "ref", name="uq_recon_item"),)

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    report_id: Mapped[str] = mapped_column(
        ForeignKey("reconciliation_reports.id", ondelete="CASCADE"), nullable=False, index=True
    )
    ref: Mapped[str] = mapped_column(String(128), nullable=False)
    payment_id: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    local_amount_minor: Mapped[int | None] = mapped_column(BigInteger)
    psp_amount_minor: Mapped[int | None] = mapped_column(BigInteger)
    currency: Mapped[str | None] = mapped_column(String(3))
    detail: Mapped[str | None] = mapped_column(Text)

    report: Mapped[ReconciliationReport] = relationship(back_populates="items")


# --------------------------------------------------------------------------------------
# Settlements (merchant payouts)
# --------------------------------------------------------------------------------------
class Settlement(Base, TimestampMixin):
    __tablename__ = "settlements"
    __table_args__ = (Index("ix_settlements_merchant_created", "merchant_id", "created_at"),)

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    merchant_id: Mapped[str] = mapped_column(String(64), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="paid")
    transfer_id: Mapped[str] = mapped_column(String(64), nullable=False)
    reference: Mapped[str | None] = mapped_column(String(128))
    settled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
