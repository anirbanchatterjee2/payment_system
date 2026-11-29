"""Repositories for payment aggregates.

A repository hides *how* rows are fetched (and, crucially, *when a row is locked*). Callers
ask for ``for_update=True`` only when they are about to make a decision that must be
serialised -- paying out a refund against ``refunded_minor`` being the canonical example.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import PaymentStatus, RefundStatus
from payments.infrastructure.db.models import IdempotencyKey, Payment, Refund


def _decode_cursor(cursor: str | None) -> tuple[datetime, str] | None:
    if not cursor:
        return None
    try:
        timestamp_text, _, record_id = cursor.partition("|")
        return datetime.fromisoformat(timestamp_text), record_id
    except ValueError:
        return None


def encode_cursor(created_at: datetime, record_id: str) -> str:
    return f"{created_at.isoformat()}|{record_id}"


class PaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, payment: Payment) -> Payment:
        self.session.add(payment)
        await self.session.flush()
        return payment

    async def get(
        self,
        payment_id: str,
        *,
        merchant_id: str | None = None,
        for_update: bool = False,
    ) -> Payment | None:
        stmt = select(Payment).where(Payment.id == payment_id)
        if merchant_id:
            stmt = stmt.where(Payment.merchant_id == merchant_id)
        if for_update:
            # Row lock: serialises refund/capture decisions for this payment.
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_provider_ref(
        self, provider_ref: str, *, for_update: bool = False
    ) -> Payment | None:
        stmt = select(Payment).where(Payment.provider_ref == provider_ref)
        if for_update:
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def find_existing(
        self, merchant_id: str, idempotency_key: str
    ) -> Payment | None:
        result = await self.session.execute(
            select(Payment).where(
                Payment.merchant_id == merchant_id,
                Payment.idempotency_key == idempotency_key,
            )
        )
        return result.scalars().first()

    async def list(
        self,
        *,
        merchant_id: str | None = None,
        status: Sequence[str] | None = None,
        customer_id: str | None = None,
        currency: str | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        limit: int = 25,
        cursor: str | None = None,
    ) -> tuple[list[Payment], str | None]:
        """Keyset pagination.

        ``WHERE (created_at, id) < (cursor_ts, cursor_id)`` expressed portably: this stays
        O(log n) at a billion rows, unlike ``OFFSET`` which degrades linearly.
        """
        stmt = select(Payment)
        conditions = []
        if merchant_id:
            conditions.append(Payment.merchant_id == merchant_id)
        if status:
            conditions.append(Payment.status.in_(list(status)))
        if customer_id:
            conditions.append(Payment.customer_id == customer_id)
        if currency:
            conditions.append(Payment.currency == currency.upper())
        if created_after:
            conditions.append(Payment.created_at >= created_after)
        if created_before:
            conditions.append(Payment.created_at <= created_before)
        if conditions:
            stmt = stmt.where(*conditions)

        parsed = _decode_cursor(cursor)
        if parsed:
            cursor_ts, cursor_id = parsed
            stmt = stmt.where(
                or_(
                    Payment.created_at < cursor_ts,
                    and_(Payment.created_at == cursor_ts, Payment.id < cursor_id),
                )
            )

        stmt = stmt.order_by(Payment.created_at.desc(), Payment.id.desc()).limit(limit + 1)
        rows = list((await self.session.execute(stmt)).scalars().all())
        has_more = len(rows) > limit
        page = rows[:limit]
        next_cursor = (
            encode_cursor(page[-1].created_at, page[-1].id) if has_more and page else None
        )
        return page, next_cursor

    async def count(self, *, merchant_id: str | None = None) -> int:
        stmt = select(func.count()).select_from(Payment)
        if merchant_id:
            stmt = stmt.where(Payment.merchant_id == merchant_id)
        return int((await self.session.execute(stmt)).scalar_one())

    async def stale_processing(
        self, cutoff: datetime, *, limit: int = 50
    ) -> list[Payment]:
        """Payments stuck in ``processing`` -- the crash-recovery sweeper's queue."""
        result = await self.session.execute(
            select(Payment)
            .where(
                Payment.status.in_([PaymentStatus.PROCESSING.value]),
                or_(
                    Payment.claimed_at.is_(None),
                    Payment.claimed_at < cutoff,
                ),
            )
            .order_by(Payment.created_at.asc())
            .limit(limit)
        )
        return list(result.scalars().all())

    async def set_claim(
        self, payment_id: str, *, claimed_at: datetime, lease_token: str
    ) -> None:
        await self.session.execute(
            update(Payment)
            .where(Payment.id == payment_id)
            .values(
                claimed_at=claimed_at,
                lease_token=lease_token,
                attempt_count=Payment.attempt_count + 1,
            )
        )

    async def release_claim(self, payment_id: str, lease_token: str) -> None:
        """Called when a worker finished (or failed) and must not block future claims."""
        await self.session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.lease_token == lease_token)
            .values(claimed_at=None, lease_token=None)
        )


class RefundRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, refund: Refund) -> Refund:
        self.session.add(refund)
        await self.session.flush()
        return refund

    async def get(
        self, refund_id: str, *, merchant_id: str | None = None, for_update: bool = False
    ) -> Refund | None:
        stmt = select(Refund).where(Refund.id == refund_id)
        if merchant_id:
            stmt = stmt.where(Refund.merchant_id == merchant_id)
        if for_update:
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_provider_ref(self, provider_ref: str) -> Refund | None:
        result = await self.session.execute(
            select(Refund).where(Refund.provider_ref == provider_ref)
        )
        return result.scalars().first()

    async def list_for_payment(
        self, payment_id: str, *, limit: int = 50
    ) -> list[Refund]:
        result = await self.session.execute(
            select(Refund)
            .where(Refund.payment_id == payment_id)
            .order_by(Refund.created_at.asc())
            .limit(limit)
        )
        return list(result.scalars().all())

    async def list(
        self,
        *,
        merchant_id: str | None = None,
        payment_id: str | None = None,
        status: Sequence[str] | None = None,
        limit: int = 25,
        cursor: str | None = None,
    ) -> tuple[list[Refund], str | None]:
        stmt = select(Refund)
        if merchant_id:
            stmt = stmt.where(Refund.merchant_id == merchant_id)
        if payment_id:
            stmt = stmt.where(Refund.payment_id == payment_id)
        if status:
            stmt = stmt.where(Refund.status.in_(list(status)))
        parsed = _decode_cursor(cursor)
        if parsed:
            cursor_ts, cursor_id = parsed
            stmt = stmt.where(
                or_(
                    Refund.created_at < cursor_ts,
                    and_(Refund.created_at == cursor_ts, Refund.id < cursor_id),
                )
            )
        stmt = stmt.order_by(Refund.created_at.desc(), Refund.id.desc()).limit(limit + 1)
        rows = list((await self.session.execute(stmt)).scalars().all())
        has_more = len(rows) > limit
        page = rows[:limit]
        next_cursor = (
            encode_cursor(page[-1].created_at, page[-1].id) if has_more and page else None
        )
        return page, next_cursor

    async def pending(self, *, limit: int = 50) -> list[Refund]:
        result = await self.session.execute(
            select(Refund)
            .where(Refund.status == RefundStatus.PENDING.value)
            .order_by(Refund.created_at.asc())
            .limit(limit)
        )
        return list(result.scalars().all())


class IdempotencyRepository:
    """Persistence for :class:`IdempotencyKey` rows (see :mod:`payments.application.idempotency`)."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, record: IdempotencyKey) -> None:
        self.session.add(record)
        await self.session.flush()

    async def get(
        self, merchant_id: str, scope: str, key: str, *, for_update: bool = False
    ) -> IdempotencyKey | None:
        stmt = select(IdempotencyKey).where(
            IdempotencyKey.merchant_id == merchant_id,
            IdempotencyKey.scope == scope,
            IdempotencyKey.key == key,
        )
        if for_update:
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def purge_expired(self, before: datetime) -> int:
        result = await self.session.execute(
            IdempotencyKey.__table__.delete().where(IdempotencyKey.expires_at < before)
        )
        return int(result.rowcount or 0)


__all__ = [
    "IdempotencyRepository",
    "PaymentRepository",
    "RefundRepository",
    "encode_cursor",
]
