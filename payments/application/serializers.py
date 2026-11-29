"""Serialisation of domain objects to API / webhook payloads.

One place defines "what a payment looks like as JSON", so the REST response, the stored
idempotency response and the outbound webhook body can never drift apart.
"""

from __future__ import annotations

from typing import Any

from payments.domain.state_machine import available_actions
from payments.infrastructure.db.models import (
    ApiKey,
    Payment,
    Refund,
    Settlement,
    WebhookDelivery,
    WebhookSubscription,
)


def _iso(value: object) -> str | None:
    return value.isoformat() if value is not None else None


def payment_to_dict(payment: Payment, *, include_actions: bool = True) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": payment.id,
        "object": "payment",
        "merchant_id": payment.merchant_id,
        "customer_id": payment.customer_id,
        "amount": _minor_to_str(payment.amount_minor, payment.currency),
        "amount_minor": payment.amount_minor,
        "currency": payment.currency,
        "status": payment.status,
        "capture_method": payment.capture_method,
        "pending_action": payment.pending_action,
        "refunded_minor": payment.refunded_minor,
        "refundable_minor": payment.refundable_minor,
        "description": payment.description,
        "statement_descriptor": payment.statement_descriptor,
        "metadata": payment.metadata_json or {},
        "payment_method": {
            "type": payment.payment_method_type,
            "brand": payment.card_brand,
            "last4": payment.card_last4,
            "exp_month": payment.card_exp_month,
            "exp_year": payment.card_exp_year,
        },
        "provider_ref": payment.provider_ref,
        "failure": (
            {"reason": payment.failure_reason, "message": payment.failure_message}
            if payment.failure_reason
            else None
        ),
        "risk": (
            {"decision": payment.risk_decision, "reasons": payment.risk_reasons or []}
            if payment.risk_decision
            else None
        ),
        "created_at": _iso(payment.created_at),
        "updated_at": _iso(payment.updated_at),
        "captured_at": _iso(payment.captured_at),
        "authorized_at": _iso(payment.authorized_at),
        "failed_at": _iso(payment.failed_at),
        "expires_at": _iso(payment.expires_at),
        "version": payment.version,
    }
    if include_actions:
        payload["actions"] = available_actions_payment(payment.status)
    payload["links"] = {"self": f"/v1/payments/{payment.id}"}
    return payload


def available_actions_payment(status: str) -> list[str]:
    from payments.domain.enums import PaymentStatus

    try:
        return available_actions(PaymentStatus(status))
    except ValueError:  # pragma: no cover - unknown status from a future migration
        return []


def refund_to_dict(refund: Refund) -> dict[str, Any]:
    return {
        "id": refund.id,
        "object": "refund",
        "payment_id": refund.payment_id,
        "merchant_id": refund.merchant_id,
        "amount": _minor_to_str(refund.amount_minor, refund.currency),
        "amount_minor": refund.amount_minor,
        "currency": refund.currency,
        "status": refund.status,
        "reason": refund.reason,
        "failure_reason": refund.failure_reason,
        "provider_ref": refund.provider_ref,
        "created_by": refund.created_by,
        "created_at": _iso(refund.created_at),
        "updated_at": _iso(refund.updated_at),
        "settled_at": _iso(refund.settled_at),
        "links": {
            "self": f"/v1/refunds/{refund.id}",
            "payment": f"/v1/payments/{refund.payment_id}",
        },
    }


def subscription_to_dict(sub: WebhookSubscription) -> dict[str, Any]:
    return {
        "id": sub.id,
        "object": "webhook_subscription",
        "merchant_id": sub.merchant_id,
        "url": sub.url,
        "description": sub.description,
        "event_types": sub.event_types or [],
        "status": sub.status,
        "consecutive_failures": sub.consecutive_failures,
        "last_success_at": _iso(sub.last_success_at),
        "created_at": _iso(sub.created_at),
        # The secret is returned exactly once, at creation time, by the API layer.
        "secret": None,
    }


def delivery_to_dict(delivery: WebhookDelivery) -> dict[str, Any]:
    return {
        "id": delivery.id,
        "object": "webhook_delivery",
        "subscription_id": delivery.subscription_id,
        "event_id": delivery.event_id,
        "event_type": delivery.event_type,
        "status": delivery.status,
        "attempts": delivery.attempts,
        "response_status": delivery.response_status,
        "last_error": delivery.last_error,
        "dead_letter": delivery.dead_letter,
        "next_attempt_at": _iso(delivery.next_attempt_at),
        "delivered_at": _iso(delivered_at(delivery)),
        "created_at": _iso(delivery.created_at),
    }


def delivered_at(delivery: WebhookDelivery) -> object:
    return delivery.delivered_at


def api_key_to_dict(api_key: ApiKey, *, secret: str | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": api_key.id,
        "object": "api_key",
        "merchant_id": api_key.merchant_id,
        "name": api_key.name,
        "prefix": api_key.key_prefix,
        "scopes": api_key.scope_values,
        "status": api_key.status,
        "last_used_at": _iso(api_key.last_used_at),
        "expires_at": _iso(api_key.expires_at),
        "created_at": _iso(api_key.created_at),
    }
    if secret is not None:
        payload["secret"] = secret  # only on creation; never returned again
    return payload


def settlement_to_dict(settlement: Settlement) -> dict[str, Any]:
    return {
        "id": settlement.id,
        "object": "settlement",
        "merchant_id": settlement.merchant_id,
        "currency": settlement.currency,
        "amount": _minor_to_str(settlement.amount_minor, settlement.currency),
        "amount_minor": settlement.amount_minor,
        "status": settlement.status,
        "transfer_id": settlement.transfer_id,
        "reference": settlement.reference,
        "created_at": _iso(settlement.created_at),
        "settled_at": _iso(settlement.settled_at),
    }


def _minor_to_str(minor: int, currency: str) -> str:
    from payments.domain.money import exponent_for

    exponent = exponent_for(currency)
    value = minor / (10**exponent)
    return f"{value:.{exponent}f}"


__all__ = [
    "api_key_to_dict",
    "delivery_to_dict",
    "payment_to_dict",
    "refund_to_dict",
    "settlement_to_dict",
    "subscription_to_dict",
]
