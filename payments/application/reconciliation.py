"""Reconciliation.

Every night -- and on demand -- we compare what the processor says happened with what we
believe happened. The three classes of discrepancy that matter:

* ``missing_at_psp``   -- we recorded a capture the processor has no record of (the
                          scary one; usually a bug or a truncated provider_ref);
* ``missing_locally``  -- the processor moved money we never wrote down (usually a
                          webhook we dropped before persisting);
* ``amount_mismatch``  -- same charge, different amount (rounding, currency or a
                          partial-capture bug).

The report is persisted with one row per comparison so it can be graphed, alerted on, and
replayed rather than being a log line nobody sees.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from payments.application.container import AppContainer
from payments.domain.enums import ReconciliationStatus
from payments.domain.events import new_resource_id
from payments.infrastructure.db.models import (
    ReconciliationItem,
    ReconciliationReport,
    utcnow,
)
from payments.infrastructure.db.uow import UnitOfWork
from payments.logging import get_logger

logger = get_logger(__name__)

#: Normalised buckets so our vocabulary and the processor's can be compared.
STATUS_BUCKETS: dict[str, str] = {
    # ours
    "processing": "pending",
    "requires_action": "pending",
    "authorized": "authorized",
    "succeeded": "captured",
    "partially_refunded": "refunded",
    "failed": "failed",
    "canceled": "failed",
    # theirs
    "pending": "pending",
    "captured": "captured",
    "charge": "captured",
    "refunded": "refunded",
}


def bucket(status: str) -> str:
    return STATUS_BUCKETS.get(status.lower(), status.lower())


class ReconciliationService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container

    async def run(
        self, *, merchant_id: str | None = None, lookback_minutes: int | None = None
    ) -> tuple[ReconciliationReport, int]:
        settings = self.container.settings
        minutes = lookback_minutes or settings.reconciliation_lookback_minutes
        window_end = datetime.now(UTC)
        window_start = window_end - timedelta(minutes=minutes)

        psp_charges = await self.container.provider.list_charges(
            since_iso=window_start.isoformat(), limit=100
        )
        local, _cursor = await self.uow.payments.list(
            merchant_id=merchant_id,
            created_after=window_start,
            created_before=window_end,
            limit=100,
        )

        local_by_ref = {p.provider_ref: p for p in local if p.provider_ref}
        local_by_id = {p.id: p for p in local}
        seen_refs: set[str] = set()
        items: list[ReconciliationItem] = []
        matched = 0

        for charge in psp_charges:
            payment = local_by_ref.get(charge.provider_ref)
            if payment is None:
                # Fall back to the payment id we hand the processor in metadata.
                payment = local_by_id.get(str(charge.metadata.get("payment_id", "")))
            if payment is None:
                items.append(
                    _item(
                        ref=charge.provider_ref,
                        status=ReconciliationStatus.MISSING_LOCALLY.value,
                        psp_amount_minor=charge.amount_minor,
                        currency=charge.currency,
                        detail="processor reports a charge we have no record of",
                    )
                )
                continue
            seen_refs.add(payment.provider_ref or payment.id)
            if payment.amount_minor != charge.amount_minor:
                items.append(
                    _item(
                        ref=charge.provider_ref,
                        payment_id=payment.id,
                        status=ReconciliationStatus.AMOUNT_MISMATCH.value,
                        local_amount_minor=payment.amount_minor,
                        psp_amount_minor=charge.amount_minor,
                        currency=charge.currency,
                        detail=(
                            f"local {payment.amount_minor} != psp {charge.amount_minor}"
                        ),
                    )
                )
                continue
            if bucket(payment.status) != bucket(charge.status):
                items.append(
                    _item(
                        ref=charge.provider_ref,
                        payment_id=payment.id,
                        status=ReconciliationStatus.STATUS_MISMATCH.value,
                        local_amount_minor=payment.amount_minor,
                        psp_amount_minor=charge.amount_minor,
                        currency=charge.currency,
                        detail=f"local {payment.status} != psp {charge.status}",
                    )
                )
                continue
            matched += 1

        for payment in local:
            if payment.provider_ref and payment.provider_ref not in seen_refs:
                if payment.status in {"processing", "requires_action"}:
                    continue  # not expected at the processor yet
                items.append(
                    _item(
                        ref=payment.provider_ref or payment.id,
                        payment_id=payment.id,
                        status=ReconciliationStatus.MISSING_AT_PSP.value,
                        local_amount_minor=payment.amount_minor,
                        currency=payment.currency,
                        detail=f"local status {payment.status} has no processor record",
                    )
                )

        report = ReconciliationReport(
            id=new_resource_id("rec"),
            merchant_id=merchant_id,
            window_start=window_start,
            window_end=window_end,
            status="completed",
            matched=matched,
            discrepancies=len(items),
            completed_at=utcnow(),
        )
        await self.uow.reconciliation.create_report(report, items)

        if items:
            logger.warning(
                "reconciliation_discrepancies",
                report_id=report.id,
                discrepancies=len(items),
                matched=matched,
            )
        else:
            logger.info("reconciliation_clean", report_id=report.id, matched=matched)
        return report, 201

    async def get_report(self, report_id: str) -> dict[str, Any]:
        report = await self.uow.reconciliation.get_report(report_id)
        if report is None:
            from payments.domain.exceptions import NotFoundError

            raise NotFoundError(f"reconciliation report '{report_id}' does not exist")
        return {
            "id": report.id,
            "object": "reconciliation_report",
            "status": report.status,
            "merchant_id": report.merchant_id,
            "window_start": report.window_start.isoformat(),
            "window_end": report.window_end.isoformat(),
            "matched": report.matched,
            "discrepancies": report.discrepancies,
            "completed_at": report.completed_at.isoformat() if report.completed_at else None,
            "items": [
                {
                    "ref": item.ref,
                    "payment_id": item.payment_id,
                    "status": item.status,
                    "local_amount_minor": item.local_amount_minor,
                    "psp_amount_minor": item.psp_amount_minor,
                    "currency": item.currency,
                    "detail": item.detail,
                }
                for item in report.items
            ],
        }

    async def list_reports(self, *, limit: int = 25) -> list[dict[str, Any]]:
        reports = await self.uow.reconciliation.list_reports(limit=limit)
        return [
            {
                "id": r.id,
                "status": r.status,
                "merchant_id": r.merchant_id,
                "matched": r.matched,
                "discrepancies": r.discrepancies,
                "window_start": r.window_start.isoformat(),
                "window_end": r.window_end.isoformat(),
                "created_at": r.created_at.isoformat(),
            }
            for r in reports
        ]


def _item(
    *,
    ref: str,
    status: str,
    payment_id: str | None = None,
    local_amount_minor: int | None = None,
    psp_amount_minor: int | None = None,
    currency: str | None = None,
    detail: str | None = None,
) -> ReconciliationItem:
    return ReconciliationItem(
        id=f"rci_{uuid.uuid4().hex}",
        ref=ref,
        payment_id=payment_id,
        status=status,
        local_amount_minor=local_amount_minor,
        psp_amount_minor=psp_amount_minor,
        currency=currency,
        detail=detail,
    )


__all__ = ["ReconciliationService", "bucket"]
