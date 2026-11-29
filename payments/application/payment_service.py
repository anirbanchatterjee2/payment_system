"""Payment service: the core use cases of the platform.

Concurrency model
-----------------
Every decision that can race (create-with-same-idempotency-key, capture, refund,
webhook-vs-worker) serialises on a ``SELECT ... FOR UPDATE`` of the payment row *first*,
then re-reads the status and consults the state machine. Two writers therefore cannot
both "capture" the same authorisation: the second one blocks, re-reads, and finds a state
where capture is no longer legal.

Side effects (ledger entries, outbound events) are written inside the same transaction as
the status change, so a payment can never be ``succeeded`` without its ledger movement.
"""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any

from payments.application.container import AppContainer
from payments.application.dto import (
    CancelPaymentCommand,
    CapturePaymentCommand,
    CreatePaymentCommand,
)
from payments.application.ledger import compute_platform_fee, record_capture
from payments.application.serializers import payment_to_dict
from payments.config import Settings
from payments.domain.enums import (
    CaptureMethod,
    FailureReason,
    PaymentStatus,
    PspOutcome,
)
from payments.domain.events import (
    PAYMENT_STATUS_EVENTS,
    TOPIC_PAYMENT_DISPATCH,
    build_event,
    new_resource_id,
)
from payments.domain.exceptions import (
    IllegalTransitionError,
    NotFoundError,
    ValidationError,
)
from payments.domain.money import Money
from payments.domain.state_machine import assert_can_perform, assert_transition
from payments.infrastructure.db.models import OutboxEvent, Payment, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.providers.base import ProviderResult
from payments.logging import get_logger

logger = get_logger(__name__)

DISPATCH_ACTION_AUTHORIZE = "authorize"
DISPATCH_ACTION_CAPTURE = "capture"
DISPATCH_ACTION_CANCEL = "cancel"


class PaymentService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container
        self.settings: Settings = container.settings
        self.provider = container.provider
        self.risk = container.risk

    # ===========================================================================
    # Commands
    # ===========================================================================
    async def create(self, command: CreatePaymentCommand) -> tuple[Payment, int]:
        if command.amount_minor <= 0:
            raise ValidationError("amount must be greater than zero", param="amount")
        currency = Money.from_minor(command.amount_minor, command.currency).currency
        if not command.payment_method.token:
            raise ValidationError(
                "payment_method.token is required", param="payment_method.token"
            )

        verdict = await self.risk.evaluate(command)
        now = utcnow()
        payment = Payment(
            id=new_resource_id("pay"),
            merchant_id=command.merchant_id,
            customer_id=command.customer_id,
            amount_minor=command.amount_minor,
            currency=currency,
            status=PaymentStatus.PROCESSING.value,
            capture_method=(
                command.capture_method.value
                if isinstance(command.capture_method, CaptureMethod)
                else str(command.capture_method)
            ),
            payment_method_type=command.payment_method.type,
            payment_method_token=command.payment_method.token,
            card_last4=command.payment_method.last4,
            card_brand=command.payment_method.brand,
            card_exp_month=command.payment_method.exp_month,
            card_exp_year=command.payment_method.exp_year,
            description=command.description,
            statement_descriptor=command.statement_descriptor,
            metadata_json=command.metadata or {},
            risk_decision=verdict.decision.value,
            risk_reasons=verdict.reasons,
            idempotency_key=command.idempotency_key,
            version=1,
            attempt_count=0,
        )

        await self.uow.payments.add(payment)

        if verdict.declined:
            # Risk declines are *business outcomes*, not transport errors: we record the
            # attempt (audit + support) and let the caller read ``status: failed``.
            payment.status = PaymentStatus.FAILED.value
            payment.failure_reason = FailureReason.RISK_DECLINED.value
            payment.failure_message = "declined by risk rules: " + ", ".join(verdict.reasons)
            payment.failed_at = now
            await self._emit_public_event(payment, PaymentStatus.PROCESSING.value, payment.status)
            logger.info(
                "payment_risk_declined",
                payment_id=payment.id,
                reasons=verdict.reasons,
            )
            return payment, 201

        await self._enqueue_dispatch(payment.id, DISPATCH_ACTION_AUTHORIZE)
        metrics.PAYMENTS_CREATED.labels(
            currency=payment.currency, capture_method=payment.capture_method
        ).inc()
        logger.info(
            "payment_created",
            payment_id=payment.id,
            amount_minor=payment.amount_minor,
            currency=payment.currency,
            capture_method=payment.capture_method,
        )
        return payment, 201

    async def get(self, payment_id: str, *, merchant_id: str | None = None) -> Payment:
        payment = await self.uow.payments.get(payment_id, merchant_id=merchant_id)
        if payment is None:
            raise NotFoundError(f"payment '{payment_id}' does not exist")
        return payment

    async def list(self, **filters: Any) -> tuple[list[Payment], str | None]:
        return await self.uow.payments.list(**filters)

    async def capture(self, command: CapturePaymentCommand) -> tuple[Payment, int]:
        payment = await self.uow.payments.get(
            command.payment_id, merchant_id=command.merchant_id, for_update=True
        )
        if payment is None:
            raise NotFoundError(f"payment '{command.payment_id}' does not exist")
        assert_can_perform(PaymentStatus(payment.status), "capture")

        if command.amount:
            try:
                amount = Money.from_string(command.amount, payment.currency).minor
            except ValidationError:
                raise
            except Exception as exc:
                raise ValidationError(str(exc), param="amount") from exc
        else:
            amount = payment.amount_minor
        if amount <= 0:
            raise ValidationError("capture amount must be greater than zero", param="amount")
        if amount != payment.amount_minor:
            raise ValidationError(
                "partial capture is not supported by this processor",
                param="amount",
                details={"authorized_minor": payment.amount_minor},
            )

        payment.pending_action = DISPATCH_ACTION_CAPTURE
        payment.provider_status = "capture_requested"
        payment.version += 1
        await self._enqueue_dispatch(payment.id, DISPATCH_ACTION_CAPTURE)
        logger.info("payment_capture_requested", payment_id=payment.id, amount_minor=amount)
        return payment, 202

    async def cancel(self, command: CancelPaymentCommand) -> tuple[Payment, int]:
        payment = await self.uow.payments.get(
            command.payment_id, merchant_id=command.merchant_id, for_update=True
        )
        if payment is None:
            raise NotFoundError(f"payment '{command.payment_id}' does not exist")
        assert_can_perform(PaymentStatus(payment.status), "cancel")

        if payment.provider_ref is None:
            # The processor never saw this payment: cancel locally, no round trip.
            current = PaymentStatus(payment.status)
            assert_transition(current, PaymentStatus.CANCELED)
            previous = payment.status
            payment.status = PaymentStatus.CANCELED.value
            payment.provider_status = "canceled"
            payment.pending_action = None
            payment.version += 1
            await self._emit_public_event(payment, previous, payment.status)
            logger.info("payment_canceled_locally", payment_id=payment.id)
            return payment, 200

        payment.pending_action = DISPATCH_ACTION_CANCEL
        payment.provider_status = "cancel_requested"
        payment.version += 1
        await self._enqueue_dispatch(payment.id, DISPATCH_ACTION_CANCEL)
        logger.info("payment_cancel_requested", payment_id=payment.id)
        return payment, 202

    # ===========================================================================
    # Applying provider outcomes (idempotent)
    # ===========================================================================
    async def apply_provider_result(
        self,
        payment_id: str,
        result: ProviderResult,
        *,
        source: str,
        action: str | None = None,
    ) -> Payment | None:
        """Converge a payment on the outcome reported by the processor.

        Called by the worker (synchronous response) *and* by inbound PSP webhooks, which
        means it routinely runs twice for the same transition. It is safe because the row
        is locked, the status is re-read, and "already there" is a no-op rather than an
        error.
        """
        payment = await self.uow.payments.get(payment_id, for_update=True)
        if payment is None:
            logger.warning("provider_result_unknown_payment", payment_id=payment_id, source=source)
            return None

        current = PaymentStatus(payment.status)
        target = self._target_status(payment, result, action=action)

        if target is None:
            # Processor says "still working": nothing to converge on yet. The lease is
            # released by the caller (the dispatch job) or, for webhook-driven updates,
            # no lease was taken at all.
            return payment

        if current == target:
            if payment.pending_action:
                payment.pending_action = None
                payment.version += 1
            logger.debug(
                "payment_result_duplicate",
                payment_id=payment_id,
                status=target.value,
                source=source,
            )
            return payment

        try:
            assert_transition(current, target)
        except IllegalTransitionError:
            # Late or out-of-order delivery from the processor (a classic during a
            # processor incident). Never move a payment backwards -- record it and move
            # on: reconciliation is what flags genuine discrepancies, not a 500 on the
            # webhook endpoint that the processor would just retry.
            logger.warning(
                "stale_provider_outcome_ignored",
                payment_id=payment_id,
                current_status=current.value,
                target_status=target.value,
                source=source,
            )
            return payment
        previous = payment.status
        now = utcnow()

        payment.status = target.value
        payment.version += 1
        payment.pending_action = None
        if result.provider_ref:
            payment.provider_ref = result.provider_ref
        payment.provider_status = result.outcome.value

        if target == PaymentStatus.SUCCEEDED:
            payment.captured_at = payment.captured_at or now
            payment.failure_reason = None
            payment.failure_message = None
            await self._record_capture_ledger(payment)
        elif target == PaymentStatus.AUTHORIZED:
            payment.authorized_at = now
            payment.expires_at = now + timedelta(days=7)
        elif target == PaymentStatus.FAILED:
            payment.failed_at = now
            payment.failure_reason = self._map_failure(result)
            payment.failure_message = (result.failure_message or result.failure_reason or "declined")[:1000]
        elif target == PaymentStatus.REQUIRES_ACTION and result.action_url:
            payment.metadata_json = {
                **(payment.metadata_json or {}),
                "next_action": {"type": "redirect", "url": result.action_url},
            }

        await self._emit_public_event(payment, previous, payment.status)
        metrics.PAYMENTS_STATUS.labels(from_status=previous, to_status=payment.status).inc()
        logger.info(
            "payment_status_changed",
            payment_id=payment.id,
            from_status=previous,
            to_status=payment.status,
            source=source,
        )
        return payment

    def _target_status(
        self, payment: Payment, result: ProviderResult, *, action: str | None
    ) -> PaymentStatus | None:
        if action == DISPATCH_ACTION_CANCEL:
            if result.outcome == PspOutcome.FAILED:
                # The void was refused; surface it so the outbox retries.
                return None
            return PaymentStatus.CANCELED

        mapping = {
            PspOutcome.SUCCEEDED: PaymentStatus.SUCCEEDED,
            PspOutcome.AUTHORIZED: PaymentStatus.AUTHORIZED,
            PspOutcome.REQUIRES_ACTION: PaymentStatus.REQUIRES_ACTION,
            PspOutcome.FAILED: PaymentStatus.FAILED,
            PspOutcome.PROCESSING: None,
        }
        return mapping.get(result.outcome)

    def _map_failure(self, result: ProviderResult) -> str:
        known = {member.value for member in FailureReason}
        reason = (result.failure_reason or "").lower()
        if reason in known:
            return reason
        return FailureReason.PROCESSOR_ERROR.value

    async def _record_capture_ledger(self, payment: Payment) -> None:
        """Post the double-entry movement for a capture exactly once."""
        fee_minor = compute_platform_fee(self.settings, payment.amount_minor, payment.currency)
        payment.fee_minor = fee_minor
        transfer_id = await record_capture(
            self.container.ledger(self.uow),
            merchant_id=payment.merchant_id,
            currency=payment.currency,
            gross_minor=payment.amount_minor,
            fee_minor=fee_minor,
            payment_id=payment.id,
            description=payment.description,
        )
        logger.info(
            "ledger_capture_recorded",
            payment_id=payment.id,
            transfer_id=transfer_id,
            gross_minor=payment.amount_minor,
            fee_minor=fee_minor,
        )

    # ===========================================================================
    # Outbox helpers
    # ===========================================================================
    async def _enqueue_dispatch(self, payment_id: str, action: str) -> None:
        await self.uow.outbox.add(
            OutboxEvent(
                id=f"out_{uuid.uuid4().hex}",
                topic=TOPIC_PAYMENT_DISPATCH,
                aggregate_type="payment",
                aggregate_id=payment_id,
                payload={"payment_id": payment_id, "action": action},
                status="pending",
                next_attempt_at=utcnow(),
            )
        )

    async def _emit_public_event(self, payment: Payment, previous: str, new: str) -> None:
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
    async def requeue_stale(self, *, limit: int = 25) -> list[str]:
        """Redispatch payments that were interrupted mid-flight.

        A worker can die between "PSP accepted the charge" and "we wrote the result".
        Because the PSP call is keyed by the payment id, replaying it is free of charge --
        the processor returns the original result instead of creating a second one.
        """
        cutoff = utcnow() - timedelta(seconds=self.settings.stale_payment_seconds)
        stale = await self.uow.payments.stale_processing(cutoff, limit=limit)
        requeued: list[str] = []
        for payment in stale:
            if payment.pending_action == DISPATCH_ACTION_CAPTURE:
                action = DISPATCH_ACTION_CAPTURE
            elif payment.pending_action == DISPATCH_ACTION_CANCEL:
                action = DISPATCH_ACTION_CANCEL
            elif payment.status == PaymentStatus.PROCESSING.value:
                action = DISPATCH_ACTION_AUTHORIZE
            else:
                # e.g. an authorisation waiting for an async webhook -- not stale.
                continue
            await self._enqueue_dispatch(payment.id, action)
            requeued.append(payment.id)
            logger.warning("payment_requeued", payment_id=payment.id, action=action)
        metrics.STALE_PAYMENTS.set(len(requeued))
        return requeued


async def dispatch_payment_job(
    container: AppContainer, payment_id: str, action: str
) -> None:
    """The outbox handler for ``internal.payment.dispatch``.

    Three short phases instead of one long transaction:

    1. **claim** -- lock the row, verify the action is still wanted, stamp a lease token;
    2. **call the processor** -- no transaction held, so a slow PSP cannot pin a
       database connection or hold row locks;
    3. **apply** -- lock again, write the outcome, release the lease.

    If the process dies at any point the sweeper re-runs this handler, and because the
    PSP idempotency key is the payment id the replay is a no-op at the processor.
    """
    lease = uuid.uuid4().hex

    async with container.new_session() as session:
        uow = container.uow(session)
        payment = await uow.payments.get(payment_id, for_update=True)
        if payment is None:
            logger.warning("dispatch_missing_payment", payment_id=payment_id)
            return
        wanted = _action_is_wanted(payment, action)
        if not wanted:
            logger.debug(
                "dispatch_skipped",
                payment_id=payment_id,
                action=action,
                status=payment.status,
            )
            await uow.commit()
            return
        await uow.payments.set_claim(payment_id, claimed_at=utcnow(), lease_token=lease)
        await uow.commit()

    from payments.application.providers import build_authorize_request

    try:
        if action == DISPATCH_ACTION_AUTHORIZE:
            async with container.new_session() as session:
                uow = container.uow(session)
                payment = await uow.payments.get(payment_id)
                if payment is None:
                    return
                request = build_authorize_request(payment)
                capture = payment.capture_method == CaptureMethod.AUTOMATIC.value
            result = await container.provider.authorize(
                _with_capture(request, capture), idempotency_key=f"auth_{payment_id}"
            )
        elif action == DISPATCH_ACTION_CAPTURE:
            async with container.new_session() as session:
                uow = container.uow(session)
                payment = await uow.payments.get(payment_id)
                if payment is None or payment.provider_ref is None:
                    return
                provider_ref = payment.provider_ref
                amount_minor = payment.amount_minor
                currency = payment.currency
            result = await container.provider.capture(
                provider_ref,
                amount_minor=amount_minor,
                currency=currency,
                idempotency_key=f"cap_{payment_id}",
            )
        elif action == DISPATCH_ACTION_CANCEL:
            async with container.new_session() as session:
                uow = container.uow(session)
                payment = await uow.payments.get(payment_id)
                if payment is None or payment.provider_ref is None:
                    return
                provider_ref = payment.provider_ref
            result = await container.provider.cancel(
                provider_ref, idempotency_key=f"can_{payment_id}"
            )
        else:  # pragma: no cover - guarded by the handler registry
            raise ValidationError(f"unknown dispatch action '{action}'")
    except Exception as exc:
        # Release the lease so the sweeper/outbox can retry immediately.
        async with container.new_session() as session:
            uow = container.uow(session)
            await uow.payments.release_claim(payment_id, lease)
            await uow.commit()
        raise exc

    async with container.new_session() as session:
        uow = container.uow(session)
        service = container.payments(uow)
        await service.apply_provider_result(
            payment_id, result, source="worker", action=action
        )
        await uow.payments.release_claim(payment_id, lease)
        await uow.commit()


def _action_is_wanted(payment: Payment, action: str) -> bool:
    status = payment.status
    if action == DISPATCH_ACTION_AUTHORIZE:
        return status == PaymentStatus.PROCESSING.value
    if action == DISPATCH_ACTION_CAPTURE:
        return status == PaymentStatus.AUTHORIZED.value and payment.pending_action == "capture"
    if action == DISPATCH_ACTION_CANCEL:
        return status in {
            PaymentStatus.PROCESSING.value,
            PaymentStatus.REQUIRES_ACTION.value,
            PaymentStatus.AUTHORIZED.value,
        } and payment.pending_action == "cancel"
    return False


def _with_capture(request: Any, capture: bool) -> Any:
    request.capture = capture
    return request


__all__ = [
    "DISPATCH_ACTION_AUTHORIZE",
    "DISPATCH_ACTION_CANCEL",
    "DISPATCH_ACTION_CAPTURE",
    "PaymentService",
    "dispatch_payment_job",
]
