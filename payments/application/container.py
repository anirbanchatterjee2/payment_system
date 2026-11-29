"""Composition root.

One object holds the process-wide dependencies (settings, cache, provider client) and knows
how to build per-transaction services. Both the HTTP layer and the worker build services
through it, which is what keeps their behaviour identical.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncSession

from payments.application.idempotency import IdempotencyService
from payments.application.risk import RiskEngine
from payments.config import Settings
from payments.infrastructure.cache.backend import CacheBackend, get_cache
from payments.infrastructure.db.session import get_session_factory
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.providers.base import PaymentProvider
from payments.infrastructure.providers.mock_psp_client import build_provider


@dataclass
class AppContainer:
    settings: Settings
    cache: CacheBackend
    provider: PaymentProvider
    _risk: RiskEngine | None = field(default=None, repr=False)
    _idempotency: IdempotencyService | None = field(default=None, repr=False)

    # ------------------------------------------------------------------ factories
    def new_session(self) -> AsyncSession:
        return get_session_factory()()

    def uow(self, session: AsyncSession) -> UnitOfWork:
        return UnitOfWork(session, uses_postgres=self.settings.uses_postgres)

    async def transaction(self) -> UnitOfWork:
        """Open a fresh unit of work (used by worker loops and jobs)."""
        return self.uow(self.new_session())

    @property
    def risk(self) -> RiskEngine:
        if self._risk is None:
            self._risk = RiskEngine(self.settings, self.cache)
        return self._risk

    @property
    def idempotency(self) -> IdempotencyService:
        if self._idempotency is None:
            self._idempotency = IdempotencyService(self.settings)
        return self._idempotency

    # ------------------------------------------------------------------ services
    def payments(self, uow: UnitOfWork) -> PaymentService:  # noqa: F821
        from payments.application.payment_service import PaymentService

        return PaymentService(uow, self)

    def refunds(self, uow: UnitOfWork) -> RefundService:  # noqa: F821
        from payments.application.refund_service import RefundService

        return RefundService(uow, self)

    def ledger(self, uow: UnitOfWork) -> LedgerService:  # noqa: F821
        from payments.application.ledger import LedgerService

        return LedgerService(uow, self.settings)

    async def close(self) -> None:
        await self.provider.close()


_container: AppContainer | None = None


def build_container(settings: Settings, *, cache: CacheBackend | None = None) -> AppContainer:
    global _container
    resolved_cache = cache or get_cache()
    _container = AppContainer(
        settings=settings,
        cache=resolved_cache,
        provider=build_provider(settings, resolved_cache),
    )
    return _container


def get_container() -> AppContainer:
    if _container is None:
        raise RuntimeError("application container has not been built")
    return _container


def set_container(container: AppContainer | None) -> None:
    global _container
    _container = container


async def dispose_container() -> None:
    global _container
    if _container is not None:
        await _container.close()
    _container = None
