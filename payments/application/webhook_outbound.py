"""Outbound webhooks to merchants.

Fan-out happens in the same transaction as the state change's outbox event, so an event
can never be emitted without its deliveries being queued. Delivery itself is asynchronous
and retried with exponential backoff + full jitter; after ``delivery_max_attempts`` the
delivery is parked in the dead-letter state and surfaced on the admin endpoint instead of
retrying forever.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import timedelta
from typing import Any

import httpx
from sqlalchemy.exc import IntegrityError

from payments.application.container import AppContainer
from payments.domain.events import PUBLIC_EVENT_TYPES
from payments.domain.exceptions import ValidationError
from payments.infrastructure.db.models import WebhookDelivery, WebhookSubscription, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.security.signatures import SIGNATURE_HEADER, build_signature_header
from payments.logging import get_logger

logger = get_logger(__name__)

DELIVERY_TIMEOUT_SECONDS = 10.0
BASE_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 900.0  # 15 minutes


def delivery_backoff(attempts: int) -> float:
    """Full jitter backoff: ``random(0, min(15min, 1s * 2**attempts))``."""
    import random

    ceiling = min(MAX_BACKOFF_SECONDS, BASE_BACKOFF_SECONDS * (2**attempts))
    return random.uniform(0, ceiling)


class OutboundWebhookService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container
        self.settings = container.settings

    # ------------------------------------------------------------------ fan-out
    async def fanout(self, event: dict[str, Any], *, merchant_id: str) -> int:
        event_type = str(event.get("type", ""))
        if event_type not in PUBLIC_EVENT_TYPES:
            raise ValidationError(f"unknown public event type '{event_type}'")

        subscriptions = await self.uow.webhooks.subscriptions_for_event(
            merchant_id=merchant_id, event_type=event_type
        )
        created = 0
        for subscription in subscriptions:
            delivery = WebhookDelivery(
                id=f"whd_{uuid.uuid4().hex}",
                subscription_id=subscription.id,
                merchant_id=merchant_id,
                event_id=str(event.get("id")),
                event_type=event_type,
                payload=event,
                status="pending",
                next_attempt_at=utcnow(),
            )
            try:
                async with self.uow.begin_nested():
                    await self.uow.webhooks.add_delivery(delivery)
            except IntegrityError:
                # The (subscription, event) pair already exists: at-least-once outbox
                # delivery must not duplicate work.
                continue
            created += 1
        if created:
            logger.info(
                "webhook_fanned_out",
                event_type=event_type,
                event_id=event.get("id"),
                deliveries=created,
            )
        return created


class WebhookDeliveryWorker:
    """Sends queued deliveries; owns retries, backoff and dead-lettering."""

    def __init__(self, container: AppContainer) -> None:
        self.container = container
        self.settings = container.settings
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(DELIVERY_TIMEOUT_SECONDS),
            follow_redirects=False,
        )

    async def run_once(self, *, limit: int | None = None) -> dict[str, int]:
        batch_size = limit or self.settings.delivery_batch_size
        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            deliveries = await uow.webhooks.claim_deliveries(limit=batch_size)
            # Detach the payloads we need before the session closes.
            claimed = [
                (
                    d.id,
                    d.subscription_id,
                    d.merchant_id,
                    d.event_type,
                    dict(d.payload),
                    d.attempts,
                )
                for d in deliveries
            ]
            await uow.commit()

        stats = {"delivered": 0, "retry": 0, "dead_letter": 0, "skipped": 0}
        for delivery_id, subscription_id, merchant_id, event_type, payload, attempts in claimed:
            outcome = await self._deliver_one(
                delivery_id=delivery_id,
                subscription_id=subscription_id,
                merchant_id=merchant_id,
                event_type=event_type,
                payload=payload,
                attempts=attempts,
            )
            stats[outcome] += 1
        return stats

    async def _deliver_one(
        self,
        *,
        delivery_id: str,
        subscription_id: str,
        merchant_id: str,
        event_type: str,
        payload: dict[str, Any],
        attempts: int,
    ) -> str:
        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            subscription = await uow.webhooks.get_subscription(subscription_id)
            if subscription is None or subscription.status != "active":
                await uow.webhooks.mark_delivery_retry(
                    delivery_id,
                    error="subscription is inactive",
                    response_status=None,
                    next_attempt_at=utcnow(),
                    dead_letter=True,
                )
                await uow.commit()
                return "dead_letter"
            url = subscription.url
            secret = subscription.secret
            await uow.commit()

        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "payments-webhooks/1.0",
            SIGNATURE_HEADER: build_signature_header(secret, body),
            "X-Event-ID": str(payload.get("id", "")),
            "X-Event-Type": event_type,
            "X-Webhook-ID": delivery_id,
        }

        started = time.perf_counter()
        status_code: int | None = None
        error: str | None = None
        try:
            response = await self._client.post(url, content=body, headers=headers)
            status_code = response.status_code
        except Exception as exc:  # network / DNS / TLS
            error = f"{type(exc).__name__}: {exc}"[:500]

        metrics.WEBHOOK_LATENCY.observe(time.perf_counter() - started)

        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            if status_code is not None and 200 <= status_code < 300:
                await uow.webhooks.mark_delivered(delivery_id, response_status=status_code)
                await uow.webhooks.record_subscription_outcome(subscription_id, success=True)
                metrics.WEBHOOK_DELIVERIES.labels(outcome="delivered").inc()
                await uow.commit()
                return "delivered"

            attempts_made = attempts + 1
            exhausted = attempts_made >= self.settings.delivery_max_attempts
            if status_code == 410:
                # Subscriber told us they are gone: stop sending.
                from sqlalchemy import update

                await session.execute(
                    update(WebhookSubscription)
                    .where(WebhookSubscription.id == subscription_id)
                    .values(status="disabled")
                )
                exhausted = True

            delay = delivery_backoff(attempts_made)
            await uow.webhooks.mark_delivery_retry(
                delivery_id,
                error=error or f"HTTP {status_code}",
                response_status=status_code,
                next_attempt_at=utcnow() + timedelta(seconds=delay),
                dead_letter=exhausted,
            )
            await uow.webhooks.record_subscription_outcome(
                subscription_id, success=False
            )
            await uow.commit()

        if exhausted:
            metrics.WEBHOOK_DELIVERIES.labels(outcome="dead_letter").inc()
            logger.error(
                "webhook_delivery_dead_lettered",
                delivery_id=delivery_id,
                event_type=event_type,
                attempts=attempts + 1,
                response_status=status_code,
                error=error,
            )
            return "dead_letter"
        metrics.WEBHOOK_DELIVERIES.labels(outcome="retry").inc()
        logger.warning(
            "webhook_delivery_retry",
            delivery_id=delivery_id,
            merchant_id=merchant_id,
            attempts=attempts + 1,
            response_status=status_code,
            error=error,
        )
        return "retry"

    async def close(self) -> None:
        await self._client.aclose()


async def fanout_from_outbox(payload: dict[str, Any], container: AppContainer) -> None:
    """Handler for every public event topic."""
    event = payload.get("event")
    merchant_id = payload.get("merchant_id")
    if not isinstance(event, dict) or not merchant_id:
        raise ValidationError("public outbox event is missing 'event' or 'merchant_id'")
    async with container.new_session() as session:
        uow = container.uow(session)
        service = OutboundWebhookService(uow, container)
        await service.fanout(event, merchant_id=str(merchant_id))
        await uow.commit()


__all__ = [
    "OutboundWebhookService",
    "WebhookDeliveryWorker",
    "delivery_backoff",
    "fanout_from_outbox",
]
