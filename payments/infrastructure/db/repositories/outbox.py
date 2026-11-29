"""Outbox + webhook delivery repositories.

Both tables follow the same *claim* protocol:

1. ``SELECT ... WHERE status = 'pending' AND next_attempt_at <= now``
   ``ORDER BY created_at FOR UPDATE SKIP LOCKED`` (Postgres) -- workers never fight over
   the same row;
2. flip the row to ``'processing'`` and commit (short transaction);
3. do the work;
4. mark ``'published'``/``'delivered'`` or schedule the next attempt with backoff.

Rows left in ``'processing'`` by a killed process are reaped back to ``'pending'`` by the
sweeper, which is what makes the pipeline *at-least-once* rather than *at-most-once*.
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import DeliveryStatus, OutboxStatus
from payments.infrastructure.db.models import (
    OutboxEvent,
    WebhookDelivery,
    WebhookSubscription,
    utcnow,
)


class OutboxRepository:
    def __init__(self, session: AsyncSession, *, supports_skip_locked: bool) -> None:
        self.session = session
        self.supports_skip_locked = supports_skip_locked

    async def add(self, event: OutboxEvent) -> OutboxEvent:
        self.session.add(event)
        await self.session.flush()
        return event

    async def claim_batch(self, *, limit: int, now: datetime | None = None) -> list[OutboxEvent]:
        now = now or utcnow()
        stmt = (
            select(OutboxEvent)
            .where(
                OutboxEvent.status == OutboxStatus.PENDING.value,
                OutboxEvent.next_attempt_at <= now,
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(limit)
        )
        if self.supports_skip_locked:
            stmt = stmt.with_for_update(skip_locked=True)
        rows = list((await self.session.execute(stmt)).scalars().all())
        if not rows:
            return []
        ids = [row.id for row in rows]
        await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(ids), OutboxEvent.status == OutboxStatus.PENDING.value)
            .values(status=OutboxStatus.PROCESSING.value, attempts=OutboxEvent.attempts + 1)
        )
        return rows

    async def mark_published(self, event_id: str) -> None:
        await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == event_id)
            .values(
                status=OutboxStatus.PUBLISHED.value,
                published_at=utcnow(),
                last_error=None,
            )
        )

    async def mark_retry(self, event_id: str, *, error: str, next_attempt_at: datetime) -> None:
        await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == event_id)
            .values(
                status=OutboxStatus.PENDING.value,
                last_error=error[:4000],
                next_attempt_at=next_attempt_at,
            )
        )

    async def mark_failed(self, event_id: str, *, error: str) -> None:
        await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == event_id)
            .values(status=OutboxStatus.FAILED.value, last_error=error[:4000])
        )

    async def reap_stuck(self, *, cutoff: datetime, limit: int = 100) -> int:
        """Return abandoned ``processing`` rows to the queue (crash recovery)."""
        stale_ids = select(OutboxEvent.id).where(
            OutboxEvent.status == OutboxStatus.PROCESSING.value,
            OutboxEvent.updated_at < cutoff,
        ).limit(limit)
        result = await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(stale_ids))
            .values(status=OutboxStatus.PENDING.value, next_attempt_at=utcnow())
        )
        return int(result.rowcount or 0)

    async def requeue_topic(self, topic: str, *, limit: int = 500) -> int:
        """Operator tool: replay every parked (failed) event for a topic."""
        failed_ids = select(OutboxEvent.id).where(
            OutboxEvent.topic == topic,
            OutboxEvent.status == OutboxStatus.FAILED.value,
        ).limit(limit)
        result = await self.session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(failed_ids))
            .values(
                status=OutboxStatus.PENDING.value,
                next_attempt_at=utcnow(),
                attempts=0,
                last_error=None,
            )
        )
        return int(result.rowcount or 0)

    async def stats(self) -> dict[str, int]:
        result = await self.session.execute(
            select(OutboxEvent.status, func.count()).group_by(OutboxEvent.status)
        )
        return {str(status): int(count) for status, count in result.all()}

    async def pending_age_seconds(self) -> int:
        result = await self.session.execute(
            select(func.min(OutboxEvent.created_at)).where(
                OutboxEvent.status == OutboxStatus.PENDING.value
            )
        )
        oldest = result.scalar_one_or_none()
        if oldest is None:
            return 0
        delta = utcnow() - oldest
        return max(int(delta.total_seconds()), 0)

    async def get(self, event_id: str) -> OutboxEvent | None:
        result = await self.session.execute(
            select(OutboxEvent).where(OutboxEvent.id == event_id)
        )
        return result.scalar_one_or_none()


class WebhookRepository:
    def __init__(self, session: AsyncSession, *, supports_skip_locked: bool) -> None:
        self.session = session
        self.supports_skip_locked = supports_skip_locked

    # ---------------------------------------------------------------- subscriptions
    async def add_subscription(self, subscription: WebhookSubscription) -> WebhookSubscription:
        self.session.add(subscription)
        await self.session.flush()
        return subscription

    async def get_subscription(
        self, subscription_id: str, *, merchant_id: str | None = None
    ) -> WebhookSubscription | None:
        stmt = select(WebhookSubscription).where(WebhookSubscription.id == subscription_id)
        if merchant_id:
            stmt = stmt.where(WebhookSubscription.merchant_id == merchant_id)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_subscriptions(
        self, *, merchant_id: str | None = None, active_only: bool = False
    ) -> list[WebhookSubscription]:
        stmt = select(WebhookSubscription).order_by(WebhookSubscription.created_at.asc())
        if merchant_id:
            stmt = stmt.where(WebhookSubscription.merchant_id == merchant_id)
        if active_only:
            stmt = stmt.where(WebhookSubscription.status == "active")
        return list((await self.session.execute(stmt)).scalars().all())

    async def subscriptions_for_event(
        self, *, merchant_id: str, event_type: str
    ) -> list[WebhookSubscription]:
        """Subscriptions whose ``event_types`` list contains the event or ``["*"]``."""
        result = await self.session.execute(
            select(WebhookSubscription).where(
                WebhookSubscription.merchant_id == merchant_id,
                WebhookSubscription.status == "active",
            )
        )
        matches = []
        for sub in result.scalars().all():
            types = [str(t) for t in (sub.event_types or [])]
            if "*" in types or event_type in types:
                matches.append(sub)
        return matches

    async def record_subscription_outcome(
        self, subscription_id: str, *, success: bool
    ) -> None:
        if success:
            await self.session.execute(
                update(WebhookSubscription)
                .where(WebhookSubscription.id == subscription_id)
                .values(
                    consecutive_failures=0,
                    last_success_at=utcnow(),
                )
            )
        else:
            await self.session.execute(
                update(WebhookSubscription)
                .where(WebhookSubscription.id == subscription_id)
                .values(consecutive_failures=WebhookSubscription.consecutive_failures + 1)
            )

    # ---------------------------------------------------------------- deliveries
    async def add_delivery(self, delivery: WebhookDelivery) -> WebhookDelivery:
        self.session.add(delivery)
        await self.session.flush()
        return delivery

    async def get_delivery(self, delivery_id: str) -> WebhookDelivery | None:
        result = await self.session.execute(
            select(WebhookDelivery).where(WebhookDelivery.id == delivery_id)
        )
        return result.scalar_one_or_none()

    async def list_deliveries(
        self,
        *,
        merchant_id: str | None = None,
        status: str | None = None,
        dead_letter: bool | None = None,
        limit: int = 50,
    ) -> list[WebhookDelivery]:
        stmt = select(WebhookDelivery)
        if merchant_id:
            stmt = stmt.where(WebhookDelivery.merchant_id == merchant_id)
        if status:
            stmt = stmt.where(WebhookDelivery.status == status)
        if dead_letter is not None:
            stmt = stmt.where(WebhookDelivery.dead_letter == dead_letter)
        stmt = stmt.order_by(WebhookDelivery.created_at.desc()).limit(limit)
        return list((await self.session.execute(stmt)).scalars().all())

    async def claim_deliveries(
        self, *, limit: int, now: datetime | None = None
    ) -> list[WebhookDelivery]:
        now = now or utcnow()
        stmt = (
            select(WebhookDelivery)
            .where(
                WebhookDelivery.status == DeliveryStatus.PENDING.value,
                WebhookDelivery.dead_letter.is_(False),
                WebhookDelivery.next_attempt_at <= now,
            )
            .order_by(WebhookDelivery.next_attempt_at.asc())
            .limit(limit)
        )
        if self.supports_skip_locked:
            stmt = stmt.with_for_update(skip_locked=True)
        rows = list((await self.session.execute(stmt)).scalars().all())
        if not rows:
            return []
        ids = [row.id for row in rows]
        await self.session.execute(
            update(WebhookDelivery)
            .where(
                WebhookDelivery.id.in_(ids),
                WebhookDelivery.status == DeliveryStatus.PENDING.value,
            )
            .values(attempts=WebhookDelivery.attempts + 1)
        )
        return rows

    async def mark_delivered(self, delivery_id: str, *, response_status: int) -> None:
        await self.session.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.id == delivery_id)
            .values(
                status=DeliveryStatus.DELIVERED.value,
                response_status=response_status,
                delivered_at=utcnow(),
                last_error=None,
            )
        )

    async def mark_delivery_retry(
        self,
        delivery_id: str,
        *,
        error: str,
        response_status: int | None,
        next_attempt_at: datetime,
        dead_letter: bool,
    ) -> None:
        await self.session.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.id == delivery_id)
            .values(
                status=(
                    DeliveryStatus.FAILED.value
                    if dead_letter
                    else DeliveryStatus.PENDING.value
                ),
                last_error=error[:4000],
                response_status=response_status,
                next_attempt_at=next_attempt_at,
                dead_letter=dead_letter,
            )
        )

    async def reap_stuck_deliveries(self, *, cutoff: datetime, limit: int = 100) -> int:
        stuck_ids = select(WebhookDelivery.id).where(
            WebhookDelivery.status == DeliveryStatus.PENDING.value,
            WebhookDelivery.attempts > 0,
            WebhookDelivery.next_attempt_at < cutoff,
            WebhookDelivery.dead_letter.is_(False),
        ).limit(limit)
        result = await self.session.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.id.in_(stuck_ids))
            .values(next_attempt_at=utcnow())
        )
        return int(result.rowcount or 0)

    async def dead_letter_stats(self) -> dict[str, int]:
        result = await self.session.execute(
            select(WebhookDelivery.status, func.count())
            .where(WebhookDelivery.dead_letter.is_(True))
            .group_by(WebhookDelivery.status)
        )
        return {str(status): int(count) for status, count in result.all()}

    async def pending_delivery_age_seconds(self) -> int:
        result = await self.session.execute(
            select(func.min(WebhookDelivery.created_at)).where(
                WebhookDelivery.status == DeliveryStatus.PENDING.value
            )
        )
        oldest = result.scalar_one_or_none()
        if oldest is None:
            return 0
        return max(int((utcnow() - oldest).total_seconds()), 0)
