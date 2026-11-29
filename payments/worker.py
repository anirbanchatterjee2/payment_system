"""Background worker.

Runs three cooperating loops in one process (they are cheap and independent, so separate
processes are a scaling choice rather than a correctness one):

1. **outbox dispatcher** -- claims pending events with ``FOR UPDATE SKIP LOCKED``, runs
   the registered handler, then marks the event published/retried/failed;
2. **webhook delivery** -- sends queued merchant deliveries with backoff;
3. **sweeper** -- crash recovery: requeues stale payments/refunds, reaps abandoned
   ``processing`` rows, purges expired idempotency keys, refreshes gauges.

Shutdown is graceful: ``SIGINT``/``SIGTERM`` set an event, loops finish their current
iteration, in-flight HTTP calls are given ``PAY_WORKER_SHUTDOWN_GRACE_SECONDS`` to
complete, and only then does the process exit. That is what lets a rolling deploy stop
losing work.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from datetime import timedelta
from typing import Any

from payments.application.container import AppContainer, build_container, dispose_container
from payments.application.outbox_handlers import handle
from payments.application.refund_service import requeue_stale_refunds
from payments.application.webhook_outbound import WebhookDeliveryWorker
from payments.config import Settings, get_settings
from payments.domain.enums import OutboxStatus
from payments.infrastructure.cache.backend import (
    DistributedLock,
    RateLimiter,
    configure_cache,
    dispose_cache,
)
from payments.infrastructure.db.models import utcnow
from payments.infrastructure.db.session import configure_engine, database_ping, dispose_engine
from payments.infrastructure.observability import metrics
from payments.logging import configure_logging, get_logger

logger = get_logger(__name__)

OUTBOX_BACKOFF_BASE_SECONDS = 0.5
OUTBOX_BACKOFF_CAP_SECONDS = 300.0


def outbox_backoff(attempts: int) -> float:
    import random

    ceiling = min(OUTBOX_BACKOFF_CAP_SECONDS, OUTBOX_BACKOFF_BASE_SECONDS * (2**attempts))
    return random.uniform(0, ceiling)


class Worker:
    def __init__(self, container: AppContainer, settings: Settings) -> None:
        self.container = container
        self.settings = settings
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        self.delivery_worker = WebhookDeliveryWorker(container)
        self.rate_limiter = RateLimiter(container.cache, enabled=settings.rate_limit_enabled)

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        loops: list[tuple[str, Any]] = [
            ("outbox", self._loop("outbox", self.settings.outbox_poll_interval_seconds, self.outbox_once)),
            (
                "deliveries",
                self._loop(
                    "deliveries", self.settings.delivery_poll_interval_seconds, self.deliveries_once
                ),
            ),
            (
                "sweeper",
                self._loop(
                    "sweeper",
                    self.settings.sweeper_interval_seconds,
                    self.sweep_once,
                    leader_only=True,
                ),
            ),
        ]
        self._tasks = [asyncio.create_task(coro, name=name) for name, coro in loops]
        logger.info(
            "worker_started",
            loops=[t.get_name() for t in self._tasks],
            database=self.settings.database_url.split("@")[-1],
            redis_configured=self.settings.uses_redis,
        )
        await asyncio.gather(*self._tasks)

    def request_stop(self) -> None:
        if not self._stop.is_set():
            logger.info("worker_shutdown_requested")
            self._stop.set()

    async def stop(self) -> None:
        self.request_stop()
        if self._tasks:
            done, pending = await asyncio.wait(
                self._tasks, timeout=self.settings.worker_shutdown_grace_seconds
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        await self.delivery_worker.close()
        logger.info("worker_stopped")

    async def _loop(
        self, name: str, interval: float, step: Any, *, leader_only: bool = False
    ) -> None:
        while not self._stop.is_set():
            try:
                if leader_only:
                    async with DistributedLock(self.container.cache, name, ttl=int(interval * 3)) as won:
                        if won:
                            await step()
                else:
                    await step()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker_loop_error", loop=name)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=max(interval, 0.05))

    # ------------------------------------------------------------------ steps
    async def outbox_once(self) -> dict[str, int]:
        stats = {"published": 0, "retried": 0, "failed": 0, "claimed": 0}
        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            events = await uow.outbox.claim_batch(limit=self.settings.outbox_batch_size)
            claimed = [(e.id, e.topic, dict(e.payload), e.attempts, e.aggregate_id) for e in events]
            await uow.commit()

        for event_id, topic, payload, prior_attempts, aggregate_id in claimed:
            stats["claimed"] += 1
            attempts = prior_attempts + 1
            try:
                await handle(topic, payload, self.container)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                if attempts >= self.settings.outbox_max_attempts:
                    await self._mark_outbox(event_id, "failed", error=error)
                    metrics.OUTBOX_FAILURES.labels(topic=topic).inc()
                    stats["failed"] += 1
                    logger.error(
                        "outbox_event_dead_lettered",
                        event_id=event_id,
                        topic=topic,
                        aggregate_id=aggregate_id,
                        attempts=attempts,
                        error=error[:300],
                    )
                else:
                    delay = outbox_backoff(attempts)
                    await self._mark_outbox(
                        event_id,
                        "retry",
                        error=error,
                        next_attempt_at=utcnow() + timedelta(seconds=delay),
                    )
                    metrics.OUTBOX_FAILURES.labels(topic=topic).inc()
                    stats["retried"] += 1
                    logger.warning(
                        "outbox_event_retry",
                        event_id=event_id,
                        topic=topic,
                        attempts=attempts,
                        delay_seconds=round(delay, 2),
                        error=error[:300],
                    )
            else:
                await self._mark_outbox(event_id, "published")
                metrics.OUTBOX_PUBLISHED.labels(topic=topic).inc()
                stats["published"] += 1
        return stats

    async def _mark_outbox(
        self,
        event_id: str,
        action: str,
        *,
        error: str | None = None,
        next_attempt_at: Any = None,
    ) -> None:
        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            if action == "published":
                await uow.outbox.mark_published(event_id)
            elif action == "retry":
                await uow.outbox.mark_retry(
                    event_id, error=error or "", next_attempt_at=next_attempt_at or utcnow()
                )
            else:
                await uow.outbox.mark_failed(event_id, error=error or "")
            await uow.commit()

    async def deliveries_once(self) -> dict[str, int]:
        return await self.delivery_worker.run_once()

    async def sweep_once(self) -> dict[str, int]:
        summary: dict[str, int] = {}

        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            cutoff = utcnow() - timedelta(seconds=self.settings.stale_payment_seconds)
            summary["reaped_outbox"] = await uow.outbox.reap_stuck(cutoff=cutoff)
            summary["purged_idempotency"] = await uow.idempotency.purge_expired(utcnow())
            await uow.commit()

        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            from payments.application.payment_service import PaymentService

            service = PaymentService(uow, self.container)
            requeued = await service.requeue_stale()
            summary["requeued_payments"] = len(requeued)
            await uow.commit()

        summary["requeued_refunds"] = len(await requeue_stale_refunds(self.container))

        async with self.container.new_session() as session:
            uow = self.container.uow(session)
            metrics.OUTBOX_PENDING.set(sum(
                count
                for status, count in (await uow.outbox.stats()).items()
                if status in {OutboxStatus.PENDING.value, OutboxStatus.PROCESSING.value}
            ))
            metrics.OUTBOX_LAG.set(await uow.outbox.pending_age_seconds())
            metrics.WEBHOOK_DEAD_LETTER.set(
                sum((await uow.webhooks.dead_letter_stats()).values())
            )
            metrics.STALE_PAYMENTS.set(
                len(
                    await uow.payments.stale_processing(
                        utcnow() - timedelta(seconds=self.settings.stale_payment_seconds),
                        limit=100,
                    )
                )
            )
            await uow.commit()

        if any(summary.values()):
            logger.info("sweeper_summary", **summary)
        return summary


async def _install_signal_handlers(worker: Worker, loop: asyncio.AbstractEventLoop) -> None:
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, worker.request_stop)


async def async_main() -> int:
    settings = get_settings()
    configure_logging(settings)
    settings.assert_secrets_are_safe()

    configure_engine(settings)
    configure_cache(settings)
    container = build_container(settings)

    if not await database_ping():
        logger.error("database_unreachable", database=settings.database_url.split("@")[-1])
        return 1

    worker = Worker(container, settings)
    loop = asyncio.get_running_loop()
    await _install_signal_handlers(worker, loop)

    try:
        await worker.start()
    finally:
        await worker.stop()
        await dispose_container()
        await dispose_cache()
        await dispose_engine()
    return 0


def run() -> None:
    raise SystemExit(asyncio.run(async_main()))


if __name__ == "__main__":  # pragma: no cover
    run()
