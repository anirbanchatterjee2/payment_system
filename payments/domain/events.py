"""Domain events.

Two families of events exist:

* ``internal.*`` events are work items for our own workers (e.g. "please authorise this
  payment against the PSP"). They travel through the transactional outbox so that a crash
  between "row committed" and "job scheduled" can never lose work.
* Everything else is a public webhook event that can be fanned out to merchant
  subscriptions. Their payload shape is part of our public API contract and must stay
  backwards compatible.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

API_VERSION = "2026-11-29"

# --- internal work items (consumed by our own workers) -----------------------------
TOPIC_PAYMENT_DISPATCH = "internal.payment.dispatch"
TOPIC_REFUND_DISPATCH = "internal.refund.dispatch"
TOPIC_RECONCILIATION = "internal.reconciliation.scan"

# --- public, merchant-visible events --------------------------------------------------
EVENT_PAYMENT_PROCESSING = "payment.processing"
EVENT_PAYMENT_REQUIRES_ACTION = "payment.requires_action"
EVENT_PAYMENT_AUTHORIZED = "payment.authorized"
EVENT_PAYMENT_SUCCEEDED = "payment.succeeded"
EVENT_PAYMENT_FAILED = "payment.failed"
EVENT_PAYMENT_CANCELED = "payment.canceled"
EVENT_PAYMENT_PARTIALLY_REFUNDED = "payment.partially_refunded"
EVENT_PAYMENT_REFUNDED = "payment.refunded"
EVENT_REFUND_SUCCEEDED = "refund.succeeded"
EVENT_REFUND_FAILED = "refund.failed"
EVENT_RECONCILIATION_COMPLETED = "reconciliation.completed"

PUBLIC_EVENT_TYPES: frozenset[str] = frozenset(
    {
        EVENT_PAYMENT_PROCESSING,
        EVENT_PAYMENT_REQUIRES_ACTION,
        EVENT_PAYMENT_AUTHORIZED,
        EVENT_PAYMENT_SUCCEEDED,
        EVENT_PAYMENT_FAILED,
        EVENT_PAYMENT_CANCELED,
        EVENT_PAYMENT_PARTIALLY_REFUNDED,
        EVENT_PAYMENT_REFUNDED,
        EVENT_REFUND_SUCCEEDED,
        EVENT_REFUND_FAILED,
        EVENT_RECONCILIATION_COMPLETED,
    }
)

#: Map from payment status to the event emitted when the payment reaches it.
PAYMENT_STATUS_EVENTS = {
    "processing": EVENT_PAYMENT_PROCESSING,
    "requires_action": EVENT_PAYMENT_REQUIRES_ACTION,
    "authorized": EVENT_PAYMENT_AUTHORIZED,
    "succeeded": EVENT_PAYMENT_SUCCEEDED,
    "failed": EVENT_PAYMENT_FAILED,
    "canceled": EVENT_PAYMENT_CANCELED,
    "partially_refunded": EVENT_PAYMENT_PARTIALLY_REFUNDED,
    "refunded": EVENT_PAYMENT_REFUNDED,
}


def utcnow() -> datetime:
    return datetime.now(UTC)


def new_event_id() -> str:
    return f"evt_{uuid.uuid4().hex}"


def new_resource_id(prefix: str) -> str:
    """Generate a sortable, prefixed, URL-safe identifier (``pay_6b3f...``).

    The timestamp prefix gives us roughly chronological ordering, which makes keyset
    pagination and log grepping dramatically cheaper at scale.
    """
    now = datetime.now(UTC)
    stamp = f"{now.year:04d}{now.month:02d}{now.day:02d}{now.hour:02d}{now.minute:02d}{now.second:02d}"
    return f"{prefix}_{stamp}{uuid.uuid4().hex[:16]}"


def build_event(
    event_type: str,
    data: dict[str, Any],
    *,
    event_id: str | None = None,
    occurred_at: datetime | None = None,
    previous_status: str | None = None,
    new_status: str | None = None,
) -> dict[str, Any]:
    """Build the canonical webhook envelope sent to merchants."""
    return {
        "id": event_id or new_event_id(),
        "type": event_type,
        "api_version": API_VERSION,
        "created": (occurred_at or utcnow()).isoformat(),
        "livemode": False,
        "data": {
            "object": data,
            "previous_status": previous_status,
            "new_status": new_status,
        },
    }
