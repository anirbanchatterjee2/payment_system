"""Inbound webhooks from the payment service provider.

Pipeline: verify signature -> deduplicate by PSP event id -> apply to the payment.

Why apply inline (in the request) rather than enqueue?
    The processor needs a fast, reliable 2xx, and every state change we make here is
    idempotent and row-locked, so re-delivery is harmless. We still persist the event
    first (``psp_events``) so support can answer "did we receive it, and did we act on
    it?" without guessing.

Why the event id is the primary key:
    Webhooks are delivered at least once, and often more than that during processor
    incidents. The unique constraint turns a replay into an automatic no-op.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy.exc import IntegrityError

from payments.application.container import AppContainer
from payments.domain.enums import PspOutcome
from payments.domain.exceptions import ValidationError
from payments.infrastructure.db.models import PspEvent, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.providers.base import ProviderResult
from payments.infrastructure.security.signatures import verify_signature
from payments.logging import get_logger

logger = get_logger(__name__)

#: Processor event type -> our normalised outcome.
CHARGE_EVENTS: dict[str, PspOutcome] = {
    "charge.succeeded": PspOutcome.SUCCEEDED,
    "charge.captured": PspOutcome.SUCCEEDED,
    "charge.authorized": PspOutcome.AUTHORIZED,
    "charge.processing": PspOutcome.PROCESSING,
    "charge.pending": PspOutcome.PROCESSING,
    "charge.requires_action": PspOutcome.REQUIRES_ACTION,
    "charge.failed": PspOutcome.FAILED,
    "charge.declined": PspOutcome.FAILED,
    "charge.canceled": PspOutcome.FAILED,
    "charge.expired": PspOutcome.FAILED,
}

REFUND_EVENTS: dict[str, PspOutcome] = {
    "refund.succeeded": PspOutcome.SUCCEEDED,
    "refund.processing": PspOutcome.PROCESSING,
    "refund.failed": PspOutcome.FAILED,
}


class PspWebhookService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container
        self.settings = container.settings

    def verify(self, raw_body: bytes, signature_header: str | None) -> int:
        return verify_signature(
            self.settings.psp_webhook_secret,
            signature_header,
            raw_body,
            tolerance_seconds=self.settings.webhook_tolerance_seconds,
        )

    async def handle(
        self, raw_body: bytes, payload: dict[str, Any], signature_header: str | None
    ) -> tuple[int, dict[str, Any]]:
        """Returns ``(http_status, body)``; raises on invalid signature."""
        self.verify(raw_body, signature_header)

        event_id = payload.get("id")
        event_type = str(payload.get("type", ""))
        if not event_id or not isinstance(event_id, str):
            raise ValidationError("webhook payload must include an 'id'", param="id")

        # Deduplicate inside a savepoint so a replay can be answered without aborting
        # the surrounding transaction.
        try:
            async with self.uow.begin_nested():
                created = await self.uow.psp_events.add(
                    PspEvent(
                        id=event_id,
                        event_type=event_type,
                        provider_ref=str(payload.get("provider_ref") or "") or None,
                        payload=payload,
                        signature_valid=True,
                        received_at=utcnow(),
                    )
                )
        except IntegrityError:
            created = False

        if not created:
            metrics.INBOUND_PSP_EVENTS.labels(
                event_type=event_type, disposition="duplicate"
            ).inc()
            logger.info("psp_webhook_duplicate", event_id=event_id, event_type=event_type)
            return 200, {"received": True, "duplicate": True}

        disposition = await self._apply(event_type, payload, event_id)
        metrics.INBOUND_PSP_EVENTS.labels(
            event_type=event_type, disposition=disposition
        ).inc()
        return 202, {"received": True, "disposition": disposition}

    async def _apply(self, event_type: str, payload: dict[str, Any], event_id: str) -> str:
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        object_payload = data.get("object") if isinstance(data.get("object"), dict) else data

        if event_type in REFUND_EVENTS:
            refund_id = object_payload.get("refund_id") or object_payload.get("id")
            provider_ref = object_payload.get("provider_ref") or object_payload.get(
                "charge_provider_ref"
            )
            if not refund_id and provider_ref:
                refund = await self.uow.refunds.get_by_provider_ref(str(provider_ref))
                refund_id = refund.id if refund else None
            if not refund_id:
                return "ignored_unmatched"
            result = _to_result(object_payload, REFUND_EVENTS[event_type])
            await self.container.refunds(self.uow).apply_refund_result(
                str(refund_id), result, source="psp_webhook"
            )
            await self.uow.psp_events.mark_applied(event_id, payment_id=None)
            return "applied"

        if event_type in CHARGE_EVENTS:
            payment_id = object_payload.get("payment_id") or object_payload.get("metadata", {}).get(
                "payment_id"
            )
            provider_ref = object_payload.get("provider_ref") or object_payload.get("id")
            payment = None
            if payment_id:
                payment = await self.uow.payments.get(str(payment_id))
            if payment is None and provider_ref:
                payment = await self.uow.payments.get_by_provider_ref(str(provider_ref))
            if payment is None:
                logger.warning(
                    "psp_webhook_unmatched",
                    event_id=payload_id(payload),
                    event_type=event_type,
                    provider_ref=provider_ref,
                )
                return "ignored_unmatched"

            result = _to_result(object_payload, CHARGE_EVENTS[event_type])
            await self.container.payments(self.uow).apply_provider_result(
                payment.id, result, source="psp_webhook"
            )
            await self.uow.psp_events.mark_applied(event_id, payment_id=payment.id)
            return "applied"

        return "ignored_unknown_type"


def payload_id(payload: dict[str, Any]) -> str:
    return str(payload.get("id", ""))


def _to_result(object_payload: dict[str, Any], outcome: PspOutcome) -> ProviderResult:
    failure = object_payload.get("failure") or {}
    if isinstance(failure, str):
        failure = {"reason": failure}
    return ProviderResult(
        outcome=outcome,
        provider_ref=object_payload.get("provider_ref")
        or (object_payload.get("charge", {}) or {}).get("id")
        or object_payload.get("id"),
        failure_reason=failure.get("reason") or object_payload.get("failure_reason"),
        failure_message=failure.get("message") or object_payload.get("failure_message"),
        action_url=object_payload.get("action_url"),
        raw=object_payload,
    )


__all__ = ["CHARGE_EVENTS", "REFUND_EVENTS", "PspWebhookService"]
