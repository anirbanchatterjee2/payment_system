"""Refund service.

Refunds are deliberately *asynchronous*, exactly like the original charge:

1. validate against the payment (locked) and create a ``pending`` refund row + an outbox
   event in one transaction -- the refund exists durably the instant we return ``202``;
2. a worker calls the processor with an idempotency key derived from the refund id;
3. the outcome is applied under the same row locks, the payment's ``refunded_minor``
   counter is incremented, and the payment moves to ``partially_refunded``/``refunded``.

The money checks happen *before* the processor is ever called and are re-checked under the
lock, so two concurrent partial refunds can never oversell the remaining balance.
"""

from __future__ import annotations

import uuid
from typing import Any

from payments.application.container import AppContainer
from payments.application.dto import CreateRefundCommand
from payments.application.ledger import record_refund
from payments.application.serializers import refund_to_dict
from payments.config import Settings
from payments.domain.enums import FailureReason, PaymentStatus, PspOutcome, RefundStatus
from payments.domain.events import (
    EVENT_REFUND_FAILED,
    EVENT_REFUND_SUCCEEDED,
    PAYMENT_STATUS_EVENTS,
    TOPIC_REFUND_DISPATCH,
    build_event,
    new_resource_id,
)
from payments.domain.exceptions import NotFoundError, ValidationError
from payments.domain.money import Money
from payments.domain.state_machine import (
    assert_refund_transition,
)
from payments.infrastructure.db.models import OutboxEvent, Payment, Refund, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.providers.base import ProviderResult
from payments.logging import get_logger

logger = get_logger(__name__)


class RefundService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container
        self.settings: Settings = container.settings
        self.provider = container.provider

    # ===========================================================================
    # Commands
    # ===========================================================================
    async def create(self, command: CreateRefundCommand) -> tuple[Refund, int]:
        # Lock order is always payment -> refund (see module docstring).
        payment = await self.uow.payments.get(
            command.payment_id, merchant_id=command.merchant_id, for_update=True
        )
        if payment is None:
            raise NotFoundError(f"payment '{command.payment_id}' does not exist")

        if payment.status not in {
            PaymentStatus.SUCCEEDED.value,
            PaymentStatus.PARTIALLY_REFUNDED.value,
        }:
            raise ValidationError(
                f"payment in status '{payment.status}' cannot be refunded",
                code="refund_not_allowed",
                param="payment_id",
                status_code=409,
                details={"current_status": payment.status},
            )

        currency = command.currency or payment.currency
        if currency.upper() != payment.currency:
            raise ValidationError(
                "refund currency must match the payment currency", param="currency"
            )

        if command.amount:
            try:
                amount = Money.from_string(command.amount, payment.currency).minor
            except ValidationError:
                raise
            except Exception as exc:
                raise ValidationError(str(exc), param="amount") from exc
        else:
            amount = payment.refundable_minor
        if amount <= 0:
            raise ValidationError(
                "refund amount must be greater than zero", param="amount"
            )
        if amount > payment.refundable_minor:
            raise ValidationError(
                "refund exceeds the refundable balance",
                param="amount",
                details={
                    "refundable_minor": payment.refundable_minor,
                    "requested_minor": amount,
                },
            )

        refund = Refund(
            id=new_resource_id("re"),
            payment_id=payment.id,
            merchant_id=payment.merchant_id,
            amount_minor=amount,
            currency=payment.currency,
            status=RefundStatus.PENDING.value,
            reason=command.reason,
            idempotency_key=command.idempotency_key,
            created_by=command.created_by,
        )
        await self.uow.refunds.add(refund)

        await self.uow.outbox.add(
            OutboxEvent(
                id=f"out_{uuid.uuid4().hex}",
                topic=TOPIC_REFUND_DISPATCH,
                aggregate_type="refund",
                aggregate_id=refund.id,
                payload={"refund_id": refund.id},
                status="pending",
                next_attempt_at=utcnow(),
            )
        )
        logger.info(
            "refund_created",
            refund_id=refund.id,
            payment_id=payment.id,
            amount_minor=amount,
        )
        return refund, 202

    async def get(self, refund_id: str, *, merchant_id: str | None = None) -> Refund:
        refund = await self.uow.refunds.get(refund_id, merchant_id=merchant_id)
        if refund is None:
            raise NotFoundError(f"refund '{refund_id}' does not exist")
        return refund

    async def list(self, **filters: Any) -> tuple[list[Refund], str | None]:
        return await self.uow.refunds.list(**filters)

    async def list_for_payment(self, payment_id: str) -> list[Refund]:
        return await self.uow.refunds.list_for_payment(payment_id)

    # ===========================================================================
    # Applying processor outcomes (idempotent)
    # ===========================================================================
    async def apply_refund_result(
        self,
        refund_id: str,
        result: ProviderResult,
        *,
        source: str,
    ) -> Refund | None:
        refund = await self.uow.refunds.get(refund_id)
        if refund is None:
            logger.warning("refund_result_unknown", refund_id=refund_id, source=source)
            return None

        # Always take the payment lock first to keep the lock order globally consistent.
        payment = await self.uow.payments.get(refund.payment_id, for_update=True)
        refund = await self.uow.refunds.get(refund_id, for_update=True)
        if payment is None or refund is None:
            return None

        current = RefundStatus(refund.status)
        if current in {RefundStatus.SUCCEEDED, RefundStatus.FAILED}:
            logger.debug("refund_result_duplicate", refund_id=refund_id, status=current.value)
            return refund  # already applied -- webhook/worker raced and lost

        now = utcnow()
        if result.outcome == PspOutcome.SUCCEEDED:
            await self._settle_refund_success(payment, refund, now)
            event_type = EVENT_REFUND_SUCCEEDED
        elif result.outcome == PspOutcome.FAILED:
            assert_refund_transition(current, RefundStatus.FAILED)
            refund.status = RefundStatus.FAILED.value
            refund.failure_reason = self._map_failure(result)
            payment.pending_action = None
            payment.version += 1
            event_type = EVENT_REFUND_FAILED
        else:
            # Still processing at the processor: keep waiting for the webhook.
            return refund

        await self._emit_refund_event(refund, event_type)
        logger.info(
            "refund_status_changed",
            refund_id=refund.id,
            status=refund.status,
            source=source,
        )
        return refund

    async def _settle_refund_success(
        self, payment: Payment, refund: Refund, now: Any
    ) -> None:
        assert_refund_transition(RefundStatus(refund.status), RefundStatus.SUCCEEDED)
        refund.status = RefundStatus.SUCCEEDED.value
        refund.settled_at = now
        refund.failure_reason = None

        previous_payment_status = payment.status
        payment.refunded_minor += refund.amount_minor
        if payment.refunded_minor >= payment.amount_minor:
            target = PaymentStatus.REFUNDED
        else:
            target = PaymentStatus.PARTIALLY_REFUNDED

        if PaymentStatus(payment.status) != target:
            from payments.domain.state_machine import assert_transition

            assert_transition(PaymentStatus(payment.status), target)
            payment.status = target.value
            payment.version += 1

        # Reverse the platform fee proportionally to the refunded share.
        share = refund.amount_minor
        fee_refund = 0
        if payment.fee_minor > 0 and payment.amount_minor > 0:
            fee_refund = (payment.fee_minor * share) // payment.amount_minor
            fee_refund = min(fee_refund, payment.fee_minor, share)

        transfer_id = await record_refund(
            self.container.ledger(self.uow),
            merchant_id=payment.merchant_id,
            currency=payment.currency,
            gross_minor=share,
            fee_refund_minor=fee_refund,
            refund_id=refund.id,
            payment_id=payment.id,
        )
        metrics.PAYMENTS_REFUNDED.labels(currency=payment.currency).inc(share)
        metrics.PAYMENTS_STATUS.labels(
            from_status=previous_payment_status, to_status=payment.status
        ).inc()
        await self._emit_payment_event(payment, previous_payment_status, payment.status)
        logger.info(
            "ledger_refund_recorded",
            refund_id=refund.id,
            transfer_id=transfer_id,
            gross_minor=share,
            fee_refund_minor=fee_refund,
        )

    def _map_failure(self, result: ProviderResult) -> str:
        known = {member.value for member in FailureReason}
        reason = (result.failure_reason or "").lower()
        return reason if reason in known else FailureReason.PROCESSOR_ERROR.value

    # ===========================================================================
    # Events
    # ===========================================================================
    async def _emit_refund_event(self, refund: Refund, event_type: str) -> None:
        envelope = build_event(
            event_type,
            refund_to_dict(refund),
            new_status=refund.status,
        )
        await self.uow.outbox.add(
            OutboxEvent(
                id=f"out_{uuid.uuid4().hex}",
                topic=event_type,
                aggregate_type="refund",
                aggregate_id=refund.id,
                payload={"event": envelope, "merchant_id": refund.merchant_id},
                status="pending",
                next_attempt_at=utcnow(),
            )
        )

    async def _emit_payment_event(self, payment: Payment, previous: str, new: str) -> None:
        from payments.application.serializers import payment_to_dict

        event_type = PAYMENT_STATUS_EVENTS.get(new)
        if event_type is None:
            return
        envelope = build_event(
            event_type,
            payment_to_dict(payment),
            previous_status=previous,
            new_status=new,
        )
        await self.uow.outbox.add(
            OutboxEvent(
                id=f"out_{uuid.uuid4().hex}",
                topic=event_type,
                aggregate_type="payment",
                aggregate_id=payment.id,
                payload={"event": envelope, "merchant_id": payment.merchant_id},
                status="pending",
                next_attempt_at=utcnow(),
            )
        )

    # ===========================================================================
    # Crash recovery
    # ===========================================================================
    async def requeue_pending(self, *, limit: int = 25) -> list[str]:
        """Redis refunds whose worker died between claim and application."""
        cutoff = utcnow().timestamp() - self.settings.stale_payment_seconds
        pending = await self.uow.refunds.pending(limit=limit)
        requeued: list[str] = []
        for refund in pending:
            if refund.created_at.timestamp() > cutoff:
                continue
            await self.uow.outbox.add(
                OutboxEvent(
                    id=f"out_{uuid.uuid4().hex}",
                    topic=TOPIC_REFUND_DISPATCH,
                    aggregate_type="refund",
                    aggregate_id=refund.id,
                    payload={"refund_id": refund.id},
                    status="pending",
                    next_attempt_at=utcnow(),
                )
            )
            requeued.append(refund.id)
            logger.warning("refund_requeued", refund_id=refund.id)
        return requeued


async def dispatch_refund_job(container: AppContainer, refund_id: str) -> None:
    """Outbox handler for ``internal.refund.dispatch`` (claim -> call -> apply)."""
    async with container.new_session() as session:
        uow = container.uow(session)
        refund = await uow.refunds.get(refund_id, for_update=True)
        if refund is None or refund.status != RefundStatus.PENDING.value:
            await uow.commit()
            return
        amount_minor = refund.amount_minor
        currency = refund.currency
        reason = refund.reason
        payment = await uow.payments.get(refund.payment_id, for_update=True)
        if payment is None or payment.provider_ref is None:
            # Nothing we can hand to the processor yet; the payment webhook will drive it.
            await uow.commit()
            return
        provider_ref = payment.provider_ref
        await uow.commit()

    try:
        result = await container.provider.refund(
            provider_ref,
            amount_minor=amount_minor,
            currency=currency,
            idempotency_key=f"ref_{refund_id}",
            reason=reason,
        )
    except Exception:
        logger.exception("refund_dispatch_failed", refund_id=refund_id)
        raise

    async with container.new_session() as session:
        uow = container.uow(session)
        service = container.refunds(uow)
        await service.apply_refund_result(refund_id, result, source="worker")
        await uow.commit()


async def requeue_stale_refunds(container: AppContainer, *, limit: int = 25) -> list[str]:
    async with container.new_session() as session:
        uow = container.uow(session)
        service = container.refunds(uow)
        requeued = await service.requeue_pending(limit=limit)
        await uow.commit()
        return requeued


__all__ = ["RefundService", "dispatch_refund_job", "requeue_stale_refunds"]
