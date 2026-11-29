"""Double-entry ledger repositories.

The ledger is the source of truth for *where money is*. Balances are denormalised onto
``ledger_accounts.balance_minor`` but are only ever mutated inside the same transaction
that appends the entries, under a row lock, so they can never drift silently. The
``ledger_entries`` table itself is append-only: corrections are new entries, never
updates.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import case, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.domain.enums import EntryDirection, LedgerAccountType
from payments.infrastructure.db.models import LedgerAccount, LedgerEntry


class LedgerRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    # ------------------------------------------------------------------ accounts
    async def get_account(
        self,
        account_type: LedgerAccountType | str,
        owner_id: str,
        currency: str,
        *,
        for_update: bool = False,
    ) -> LedgerAccount | None:
        stmt = select(LedgerAccount).where(
            LedgerAccount.account_type == str(account_type),
            LedgerAccount.owner_id == owner_id,
            LedgerAccount.currency == currency.upper(),
        )
        if for_update:
            stmt = stmt.with_for_update()
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def create_account(
        self,
        *,
        account_type: LedgerAccountType | str,
        owner_id: str,
        currency: str,
        name: str,
    ) -> LedgerAccount:
        account = LedgerAccount(
            id=_new_account_id(account_type),
            account_type=str(account_type),
            owner_id=owner_id,
            currency=currency.upper(),
            name=name,
            balance_minor=0,
            status="active",
        )
        self.session.add(account)
        await self.session.flush()
        return account

    async def get_or_create_account(
        self,
        *,
        account_type: LedgerAccountType | str,
        owner_id: str,
        currency: str,
        name: str,
    ) -> LedgerAccount:
        existing = await self.get_account(account_type, owner_id, currency)
        if existing is not None:
            return existing
        try:
            return await self.create_account(
                account_type=account_type,
                owner_id=owner_id,
                currency=currency,
                name=name,
            )
        except Exception:
            # Lost a creation race with a concurrent writer: re-read.
            await self.session.flush()
            existing = await self.get_account(account_type, owner_id, currency)
            if existing is None:
                raise
            return existing

    async def list_accounts(
        self, *, owner_id: str | None = None, currency: str | None = None
    ) -> list[LedgerAccount]:
        stmt = select(LedgerAccount).order_by(LedgerAccount.created_at.asc())
        if owner_id:
            stmt = stmt.where(LedgerAccount.owner_id == owner_id)
        if currency:
            stmt = stmt.where(LedgerAccount.currency == currency.upper())
        return list((await self.session.execute(stmt)).scalars().all())

    # ------------------------------------------------------------------ entries
    async def add_entries(self, entries: Sequence[LedgerEntry]) -> list[LedgerEntry]:
        for entry in entries:
            self.session.add(entry)
        await self.session.flush()
        return list(entries)

    async def apply_balance_delta(self, account_id: str, delta_minor: int) -> None:
        await self.session.execute(
            update(LedgerAccount)
            .where(LedgerAccount.id == account_id)
            .values(balance_minor=LedgerAccount.balance_minor + delta_minor)
        )

    async def list_entries(
        self,
        *,
        account_id: str | None = None,
        ref_type: str | None = None,
        ref_id: str | None = None,
        transfer_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[LedgerEntry]:
        stmt = select(LedgerEntry)
        if account_id:
            stmt = stmt.where(LedgerEntry.account_id == account_id)
        if ref_type:
            stmt = stmt.where(LedgerEntry.ref_type == ref_type)
        if ref_id:
            stmt = stmt.where(LedgerEntry.ref_id == ref_id)
        if transfer_id:
            stmt = stmt.where(LedgerEntry.transfer_id == transfer_id)
        stmt = stmt.order_by(LedgerEntry.created_at.desc(), LedgerEntry.id.desc())
        stmt = stmt.offset(offset).limit(limit)
        return list((await self.session.execute(stmt)).scalars().all())

    async def sum_entries(self, account_id: str) -> int:
        """Ground truth for the denormalised balance (used by the invariant checker)."""
        debit_expr = case(
            (LedgerEntry.direction == EntryDirection.DEBIT.value, LedgerEntry.amount_minor),
            else_=0,
        )
        credit_expr = case(
            (LedgerEntry.direction == EntryDirection.CREDIT.value, LedgerEntry.amount_minor),
            else_=0,
        )
        result = await self.session.execute(
            select(
                func.coalesce(func.sum(debit_expr), 0) - func.coalesce(func.sum(credit_expr), 0)
            ).where(LedgerEntry.account_id == account_id)
        )
        return int(result.scalar_one())

    async def sum_transfer(self, transfer_id: str) -> int:
        signed = case(
            (LedgerEntry.direction == EntryDirection.DEBIT.value, LedgerEntry.amount_minor),
            else_=-LedgerEntry.amount_minor,
        )
        result = await self.session.execute(
            select(func.coalesce(func.sum(signed), 0)).where(
                LedgerEntry.transfer_id == transfer_id
            )
        )
        return int(result.scalar_one())

    async def sum_all_entries(self) -> int:
        """Global invariant: every double-entry book must net to exactly zero."""
        signed = case(
            (LedgerEntry.direction == EntryDirection.DEBIT.value, LedgerEntry.amount_minor),
            else_=-LedgerEntry.amount_minor,
        )
        result = await self.session.execute(
            select(func.coalesce(func.sum(signed), 0))
        )
        return int(result.scalar_one())

    async def balances_since(self, since: datetime) -> list[LedgerAccount]:
        result = await self.session.execute(
            select(LedgerAccount)
            .where(LedgerAccount.updated_at >= since)
            .order_by(LedgerAccount.id.asc())
        )
        return list(result.scalars().all())


def _new_account_id(account_type: LedgerAccountType | str) -> str:
    import uuid

    return f"acct_{str(account_type)[:4]}_{uuid.uuid4().hex[:20]}"
