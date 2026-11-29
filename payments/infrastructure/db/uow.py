"""Unit of Work.

The Unit of Work is the transaction boundary. Exactly one exists per HTTP request (or per
outbox job), repositories are exposed as properties, and ``commit`` is the only way to
make anything durable. This gives two properties people often assume but rarely get for
free:

* **Atomicity of the "write three places" pattern** -- payment row + outbox event + idempotency
  record either all become visible or none of them do;
* **A single place to enforce the commit/rollback policy** -- the API layer commits only
  after the response has been successfully serialised.
"""

from __future__ import annotations

from types import TracebackType
from typing import Self

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.exceptions import ConflictError
from payments.infrastructure.db.repositories import (
    IdempotencyRepository,
    PaymentRepository,
    RefundRepository,
)
from payments.infrastructure.db.repositories.ledger import LedgerRepository
from payments.infrastructure.db.repositories.outbox import OutboxRepository, WebhookRepository
from payments.infrastructure.db.repositories.support import (
    ApiKeyRepository,
    PspEventRepository,
    ReconciliationRepository,
    SettlementRepository,
)


class UnitOfWork:
    """Async context manager around a single :class:`AsyncSession`."""

    def __init__(self, session: AsyncSession, *, uses_postgres: bool = False) -> None:
        self.session = session
        self.uses_postgres = uses_postgres
        self._payments: PaymentRepository | None = None
        self._refunds: RefundRepository | None = None
        self._idempotency: IdempotencyRepository | None = None
        self._ledger: LedgerRepository | None = None
        self._outbox: OutboxRepository | None = None
        self._webhooks: WebhookRepository | None = None
        self._api_keys: ApiKeyRepository | None = None
        self._psp_events: PspEventRepository | None = None
        self._reconciliation: ReconciliationRepository | None = None
        self._settlements: SettlementRepository | None = None
        self._committed = False

    # ------------------------------------------------------------------ repositories
    @property
    def payments(self) -> PaymentRepository:
        if self._payments is None:
            self._payments = PaymentRepository(self.session)
        return self._payments

    @property
    def refunds(self) -> RefundRepository:
        if self._refunds is None:
            self._refunds = RefundRepository(self.session)
        return self._refunds

    @property
    def idempotency(self) -> IdempotencyRepository:
        if self._idempotency is None:
            self._idempotency = IdempotencyRepository(self.session)
        return self._idempotency

    @property
    def ledger(self) -> LedgerRepository:
        if self._ledger is None:
            self._ledger = LedgerRepository(self.session)
        return self._ledger

    @property
    def outbox(self) -> OutboxRepository:
        if self._outbox is None:
            self._outbox = OutboxRepository(self.session, supports_skip_locked=self.uses_postgres)
        return self._outbox

    @property
    def webhooks(self) -> WebhookRepository:
        if self._webhooks is None:
            self._webhooks = WebhookRepository(
                self.session, supports_skip_locked=self.uses_postgres
            )
        return self._webhooks

    @property
    def api_keys(self) -> ApiKeyRepository:
        if self._api_keys is None:
            self._api_keys = ApiKeyRepository(self.session)
        return self._api_keys

    @property
    def psp_events(self) -> PspEventRepository:
        if self._psp_events is None:
            self._psp_events = PspEventRepository(self.session)
        return self._psp_events

    @property
    def reconciliation(self) -> ReconciliationRepository:
        if self._reconciliation is None:
            self._reconciliation = ReconciliationRepository(self.session)
        return self._reconciliation

    @property
    def settlements(self) -> SettlementRepository:
        if self._settlements is None:
            self._settlements = SettlementRepository(self.session)
        return self._settlements

    # ------------------------------------------------------------------ lifecycle
    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if not self._committed:
            await self.rollback()

    async def commit(self) -> None:
        try:
            await self.session.commit()
        except IntegrityError as exc:
            await self.rollback()
            raise ConflictError(
                "concurrent modification violated a unique constraint",
                details={"reason": str(exc.orig)[:200]},
            ) from exc
        self._committed = True

    async def rollback(self) -> None:
        await self.session.rollback()
        self._committed = False

    async def refresh(self, instance: object) -> None:
        await self.session.refresh(instance)  # type: ignore[arg-type]

    async def flush(self) -> None:
        await self.session.flush()

    def begin_nested(self):  # noqa: ANN201 - returns the session's savepoint context
        """Savepoint helper (used by idempotency to survive a unique violation)."""
        return self.session.begin_nested()
