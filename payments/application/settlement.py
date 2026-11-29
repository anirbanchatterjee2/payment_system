"""Settlement (merchant payouts).

A settlement moves money that the platform already recognises as owed to a merchant out
of the merchant payable account and out of the platform's cash. It is a single ledger
transfer plus a row: no partial states, because a payout that "half happened" is a
reconciliation nightmare. The amount is taken under a row lock on the merchant account so
two concurrent settlement runs cannot pay out the same balance twice.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from payments.application.container import AppContainer
from payments.application.ledger import record_payout
from payments.domain.enums import LedgerAccountType
from payments.domain.events import new_resource_id
from payments.domain.exceptions import NotFoundError, ValidationError
from payments.infrastructure.db.models import Settlement, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.logging import get_logger

logger = get_logger(__name__)


class SettlementService:
    def __init__(self, uow: UnitOfWork, container: AppContainer) -> None:
        self.uow = uow
        self.container = container

    async def run(
        self,
        *,
        merchant_id: str,
        currency: str,
        reference: str | None = None,
    ) -> tuple[Settlement, int]:
        currency = currency.upper()
        account = await self.uow.ledger.get_account(
            LedgerAccountType.MERCHANT, merchant_id, currency, for_update=True
        )
        # Credit-normal balance: a negative accounting balance means we owe the merchant.
        balance_owed = -account.balance_minor if account is not None else 0
        if balance_owed <= 0:
            raise ValidationError(
                "no settleable balance for this merchant/currency",
                code="nothing_to_settle",
                details={"balance_minor": balance_owed},
            )

        settlement = Settlement(
            id=new_resource_id("set"),
            merchant_id=merchant_id,
            currency=currency,
            amount_minor=balance_owed,
            status="paid",
            reference=reference,
            settled_at=datetime.now(UTC),
            transfer_id="",  # populated immediately below, before the row is flushed
        )

        # Post the ledger movement first so the settlement row can reference its transfer.
        transfer_id = await record_payout(
            self.container.ledger(self.uow),
            merchant_id=merchant_id,
            currency=currency,
            amount_minor=balance_owed,
            settlement_id=settlement.id,
        )
        settlement.transfer_id = transfer_id
        await self.uow.settlements.add(settlement)
        logger.info(
            "settlement_paid",
            settlement_id=settlement.id,
            merchant_id=merchant_id,
            amount_minor=balance_owed,
            currency=currency,
            transfer_id=transfer_id,
        )
        return settlement, 201

    async def get(self, settlement_id: str, *, merchant_id: str | None = None) -> Settlement:
        settlement = await self.uow.settlements.get(settlement_id)
        if settlement is None or (merchant_id and settlement.merchant_id != merchant_id):
            raise NotFoundError(f"settlement '{settlement_id}' does not exist")
        return settlement

    async def list(self, **filters: Any) -> list[Settlement]:
        return await self.uow.settlements.list(**filters)

    async def summary(self, merchant_id: str, currency: str) -> dict[str, Any]:
        ledger = self.container.ledger(self.uow)
        payable = await ledger.merchant_balance_minor(merchant_id, currency)
        settled = await self.uow.settlements.total_settled_for(merchant_id, currency)
        return {
            "merchant_id": merchant_id,
            "currency": currency.upper(),
            "payable_minor": payable,
            "settled_to_date_minor": settled,
            "as_of": utcnow().isoformat(),
            "settlement": settlement_summary(),
        }


def settlement_summary() -> dict[str, Any]:
    return {"schedule": "on_demand", "cutoff": "instant", "min_amount_minor": 1}


__all__ = ["SettlementService"]
