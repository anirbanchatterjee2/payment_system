"""Repositories for supporting aggregates: API keys, inbound PSP events, reconciliation
reports and settlements.
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import ReconciliationStatus
from payments.infrastructure.db.models import (
    ApiKey,
    PspEvent,
    ReconciliationItem,
    ReconciliationReport,
    Settlement,
    utcnow,
)


class ApiKeyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, api_key: ApiKey) -> ApiKey:
        self.session.add(api_key)
        await self.session.flush()
        return api_key

    async def get(self, key_id: str) -> ApiKey | None:
        result = await self.session.execute(select(ApiKey).where(ApiKey.id == key_id))
        return result.scalar_one_or_none()

    async def get_by_prefix(self, prefix: str) -> list[ApiKey]:
        """A lookup by prefix narrows the candidate set before the constant-time compare."""
        result = await self.session.execute(
            select(ApiKey).where(ApiKey.key_prefix == prefix, ApiKey.status == "active")
        )
        return list(result.scalars().all())

    async def list(self, *, merchant_id: str | None = None) -> list[ApiKey]:
        stmt = select(ApiKey).order_by(ApiKey.created_at.desc())
        if merchant_id:
            stmt = stmt.where(ApiKey.merchant_id == merchant_id)
        return list((await self.session.execute(stmt)).scalars().all())

    async def touch_last_used(self, key_id: str) -> None:
        await self.session.execute(
            update(ApiKey).where(ApiKey.id == key_id).values(last_used_at=utcnow())
        )

    async def revoke(self, key_id: str, *, merchant_id: str | None = None) -> bool:
        stmt = update(ApiKey).where(ApiKey.id == key_id).values(status="revoked")
        if merchant_id:
            stmt = stmt.where(ApiKey.merchant_id == merchant_id)
        result = await self.session.execute(stmt)
        return bool(result.rowcount)


class PspEventRepository:
    """Inbox / replay-protection for PSP webhooks.

    The PSP's event id is the primary key, so a redelivered webhook violates the
    constraint and is answered with a 200 without re-applying anything. This is the
    "at-least-once delivery + idempotent consumer" pair in its simplest safe form.
    """

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, event: PspEvent) -> bool:
        """Insert the event; returns ``False`` when we have already seen this event id.

        Callers that need race-safety under concurrency wrap this in a savepoint so a
        duplicate primary key can be converted into a benign "already processed" answer
        instead of aborting the surrounding transaction.
        """
        existing = await self.get(event.id)
        if existing is not None:
            return False
        self.session.add(event)
        await self.session.flush()
        return True

    async def get(self, event_id: str) -> PspEvent | None:
        result = await self.session.execute(select(PspEvent).where(PspEvent.id == event_id))
        return result.scalar_one_or_none()

    async def mark_applied(self, event_id: str, *, payment_id: str | None) -> None:
        await self.session.execute(
            update(PspEvent)
            .where(PspEvent.id == event_id)
            .values(applied=True, payment_id=payment_id)
        )

    async def unapplied(self, *, limit: int = 100) -> list[PspEvent]:
        result = await self.session.execute(
            select(PspEvent)
            .where(PspEvent.applied.is_(False))
            .order_by(PspEvent.received_at.asc())
            .limit(limit)
        )
        return list(result.scalars().all())


class ReconciliationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create_report(
        self, report: ReconciliationReport, items: list[ReconciliationItem]
    ) -> ReconciliationReport:
        self.session.add(report)
        await self.session.flush()
        for item in items:
            item.report_id = report.id
            self.session.add(item)
        await self.session.flush()
        return report

    async def complete_report(
        self,
        report_id: str,
        *,
        matched: int,
        discrepancies: int,
        status: str = "completed",
    ) -> None:
        await self.session.execute(
            update(ReconciliationReport)
            .where(ReconciliationReport.id == report_id)
            .values(
                matched=matched,
                discrepancies=discrepancies,
                status=status,
                completed_at=utcnow(),
            )
        )

    async def get_report(self, report_id: str) -> ReconciliationReport | None:
        result = await self.session.execute(
            select(ReconciliationReport).where(ReconciliationReport.id == report_id)
        )
        return result.scalar_one_or_none()

    async def list_reports(self, *, limit: int = 25) -> list[ReconciliationReport]:
        result = await self.session.execute(
            select(ReconciliationReport)
            .order_by(ReconciliationReport.created_at.desc())
            .limit(limit)
        )
        return list(result.scalars().all())

    async def discrepancy_count_for(self, window_start: datetime) -> int:
        result = await self.session.execute(
            select(ReconciliationItem)
            .join(ReconciliationReport)
            .where(
                ReconciliationReport.created_at >= window_start,
                ReconciliationReport.status != "completed",
            )
        )
        return len(list(result.scalars().all()))


class SettlementRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, settlement: Settlement) -> Settlement:
        self.session.add(settlement)
        await self.session.flush()
        return settlement

    async def get(self, settlement_id: str) -> Settlement | None:
        result = await self.session.execute(
            select(Settlement).where(Settlement.id == settlement_id)
        )
        return result.scalar_one_or_none()

    async def list(
        self, *, merchant_id: str | None = None, limit: int = 25
    ) -> list[Settlement]:
        stmt = select(Settlement).order_by(Settlement.created_at.desc()).limit(limit)
        if merchant_id:
            stmt = stmt.where(Settlement.merchant_id == merchant_id)
        return list((await self.session.execute(stmt)).scalars().all())

    async def total_settled_for(self, merchant_id: str, currency: str) -> int:
        from sqlalchemy import func

        result = await self.session.execute(
            select(func.coalesce(func.sum(Settlement.amount_minor), 0)).where(
                Settlement.merchant_id == merchant_id,
                Settlement.currency == currency.upper(),
            )
        )
        return int(result.scalar_one())


__all__ = [
    "ApiKeyRepository",
    "PspEventRepository",
    "ReconciliationRepository",
    "SettlementRepository",
    "ReconciliationStatus",
]
