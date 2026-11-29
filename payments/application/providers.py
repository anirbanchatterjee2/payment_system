"""Adapters between our domain objects and the provider port's request shapes."""

from __future__ import annotations

from payments.infrastructure.db.models import Payment
from payments.infrastructure.providers.base import AuthorizeRequest


def build_authorize_request(payment: Payment) -> AuthorizeRequest:
    return AuthorizeRequest(
        payment_id=payment.id,
        amount_minor=payment.amount_minor,
        currency=payment.currency,
        payment_method_token=payment.payment_method_token,
        customer_id=payment.customer_id,
        capture=payment.capture_method == "automatic",
        description=payment.description,
        statement_descriptor=payment.statement_descriptor,
        metadata=dict(payment.metadata_json or {}),
    )
