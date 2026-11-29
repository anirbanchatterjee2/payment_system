"""Double-entry ledger service.

Accounting model (standard debit/credit conventions, one currency per transfer):

=====================  ============  ==========================================
Account                Normal side   Represents
=====================  ============  ==========================================
``internal`` (asset)   Debit         Cash we hold at the processor
``merchant`` (liab.)   Credit        Funds owed to a connected merchant
``fee`` (revenue)      Credit        Platform revenue recognised
``suspense``           either        Unexplained money pending investigation
=====================  ============  ==========================================

Movement on a successful capture of ``A`` with platform fee ``F``::

    DEBIT  internal          A        (we now hold A)
    CREDIT merchant        A - F      (we owe the merchant A - F)
    CREDIT fee               F        (we recognised F of revenue)

Two invariants are enforced on every transfer and checked by CI/tests:

* ``sum(debits) == sum(credits)`` within a transfer (no money created or destroyed);
* the ledger's global net is exactly zero at any point in time.

Accounts are always locked in sorted order to make deadlocks between opposite-direction
transfers impossible.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from payments.config import Settings
from payments.domain.enums import EntryDirection, LedgerAccountType
from payments.domain.exceptions import ValidationError
from payments.domain.money import Money
from payments.infrastructure.db.models import LedgerEntry
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics


@dataclass(slots=True)
class EntrySpec:
    account_type: LedgerAccountType
    owner_id: str
    currency: str
    direction: EntryDirection
    amount_minor: int
    name: str


class LedgerService:
    def __init__(self, uow: UnitOfWork, settings: Settings) -> None:
        self.uow = uow
        self.settings = settings

    async def transfer(
        self,
        specs: list[EntrySpec],
        *,
        purpose: str,
        ref_type: str,
        ref_id: str,
        description: str | None = None,
        metadata: dict[str, object] | None = None,
    ) -> str:
        if not specs:
            raise ValidationError("a ledger transfer requires at least one entry")
        currencies = {spec.currency.upper() for spec in specs}
        if len(currencies) != 1:
            raise ValidationError(
                "a ledger transfer must be single-currency",
                details={"currencies": sorted(currencies)},
            )
        for spec in specs:
            if spec.amount_minor <= 0:
                raise ValidationError(
                    "ledger entry amounts must be positive",
                    details={"amount_minor": spec.amount_minor},
                )

        debits = sum(s.amount_minor for s in specs if s.direction == EntryDirection.DEBIT)
        credits = sum(s.amount_minor for s in specs if s.direction == EntryDirection.CREDIT)
        if debits != credits:
            raise ValidationError(
                "ledger transfer is unbalanced",
                details={"debits": debits, "credits": credits, "purpose": purpose},
            )

        transfer_id = f"trf_{uuid.uuid4().hex}"
        currency = specs[0].currency.upper()

        # Deterministic lock order: sort by identity, never by arrival order.
        ordered = sorted(specs, key=lambda s: (s.account_type.value, s.owner_id, s.currency))
        accounts = []
        for spec in ordered:
            account = await self.uow.ledger.get_or_create_account(
                account_type=spec.account_type,
                owner_id=spec.owner_id,
                currency=currency,
                name=spec.name,
            )
            # Re-select with the row lock held, in the same sorted order.
            locked = await self.uow.ledger.get_account(
                spec.account_type, spec.owner_id, currency, for_update=True
            )
            accounts.append((spec, locked or account))

        entries: list[LedgerEntry] = []
        for spec, account in accounts:
            entry = LedgerEntry(
                id=f"led_{uuid.uuid4().hex}",
                transfer_id=transfer_id,
                account_id=account.id,
                direction=spec.direction.value,
                amount_minor=spec.amount_minor,
                currency=currency,
                purpose=purpose,
                ref_type=ref_type,
                ref_id=ref_id,
                description=description,
                metadata_json=metadata or {},
            )
            entries.append(entry)
            delta = spec.amount_minor if spec.direction == EntryDirection.DEBIT else -spec.amount_minor
            await self.uow.ledger.apply_balance_delta(account.id, delta)

        await self.uow.ledger.add_entries(entries)
        return transfer_id

    async def balance(self, account_type: LedgerAccountType, owner_id: str, currency: str) -> Money:
        account = await self.uow.ledger.get_account(account_type, owner_id, currency)
        if account is None:
            return Money.zero(currency)
        return Money.from_minor(account.balance_minor, currency)

    async def merchant_balance_minor(self, merchant_id: str, currency: str) -> int:
        """Credit-normal view: a merchant's payable is what we *owe* them."""
        account = await self.uow.ledger.get_account(
            LedgerAccountType.MERCHANT, merchant_id, currency.upper()
        )
        return 0 if account is None else -account.balance_minor

    async def verify_invariants(self) -> dict[str, object]:
        """Cheap consistency check used by the readiness probe and admin endpoint."""
        net = await self.uow.ledger.sum_all_entries()
        problems: list[str] = []
        if net != 0:
            problems.append(f"global ledger net is {net}, expected 0")
            metrics.LEDGER_IMBALANCE.inc()

        for account in await self.uow.ledger.list_accounts():
            recomputed = await self.uow.ledger.sum_entries(account.id)
            if recomputed != account.balance_minor:
                problems.append(
                    f"account {account.id} balance {account.balance_minor} != "
                    f"sum(entries) {recomputed}"
                )
                metrics.LEDGER_IMBALANCE.inc()

        return {"ok": not problems, "net_minor": net, "problems": problems}


# --------------------------------------------------------------------------------------
# Business-specific movements (kept next to the ledger so the accounting stays readable)
# --------------------------------------------------------------------------------------
async def record_capture(
    ledger: LedgerService,
    *,
    merchant_id: str,
    currency: str,
    gross_minor: int,
    fee_minor: int,
    payment_id: str,
    description: str | None = None,
) -> str:
    """Gross capture split into merchant payable + platform fee."""
    return await ledger.transfer(
        [
            EntrySpec(
                account_type=LedgerAccountType.INTERNAL,
                owner_id="platform",
                currency=currency,
                direction=EntryDirection.DEBIT,
                amount_minor=gross_minor,
                name=f"{currency} cash held at processor",
            ),
            EntrySpec(
                account_type=LedgerAccountType.MERCHANT,
                owner_id=merchant_id,
                currency=currency,
                direction=EntryDirection.CREDIT,
                amount_minor=gross_minor - fee_minor,
                name=f"{currency} payable to merchant {merchant_id}",
            ),
            EntrySpec(
                account_type=LedgerAccountType.FEE,
                owner_id="platform",
                currency=currency,
                direction=EntryDirection.CREDIT,
                amount_minor=fee_minor,
                name=f"{currency} platform revenue",
            ),
        ],
        purpose="payment_capture",
        ref_type="payment",
        ref_id=payment_id,
        description=description or f"capture of {payment_id}",
    )


async def record_refund(
    ledger: LedgerService,
    *,
    merchant_id: str,
    currency: str,
    gross_minor: int,
    fee_refund_minor: int,
    refund_id: str,
    payment_id: str,
    description: str | None = None,
) -> str:
    """Refund: money flows back out and the proportional fee is reversed."""
    return await ledger.transfer(
        [
            EntrySpec(
                account_type=LedgerAccountType.INTERNAL,
                owner_id="platform",
                currency=currency,
                direction=EntryDirection.CREDIT,
                amount_minor=gross_minor,
                name=f"{currency} cash held at processor",
            ),
            EntrySpec(
                account_type=LedgerAccountType.MERCHANT,
                owner_id=merchant_id,
                currency=currency,
                direction=EntryDirection.DEBIT,
                amount_minor=gross_minor - fee_refund_minor,
                name=f"{currency} payable to merchant {merchant_id}",
            ),
            EntrySpec(
                account_type=LedgerAccountType.FEE,
                owner_id="platform",
                currency=currency,
                direction=EntryDirection.DEBIT,
                amount_minor=fee_refund_minor,
                name=f"{currency} platform revenue",
            ),
        ],
        purpose="payment_refund",
        ref_type="refund",
        ref_id=refund_id,
        description=description or f"refund of {payment_id}",
    )


async def record_payout(
    ledger: LedgerService,
    *,
    merchant_id: str,
    currency: str,
    amount_minor: int,
    settlement_id: str,
) -> str:
    """Settlement: cash leaves the platform, merchant payable is extinguished."""
    return await ledger.transfer(
        [
            EntrySpec(
                account_type=LedgerAccountType.MERCHANT,
                owner_id=merchant_id,
                currency=currency,
                direction=EntryDirection.DEBIT,
                amount_minor=amount_minor,
                name=f"{currency} payable to merchant {merchant_id}",
            ),
            EntrySpec(
                account_type=LedgerAccountType.INTERNAL,
                owner_id="platform",
                currency=currency,
                direction=EntryDirection.CREDIT,
                amount_minor=amount_minor,
                name=f"{currency} cash held at processor",
            ),
        ],
        purpose="merchant_settlement",
        ref_type="settlement",
        ref_id=settlement_id,
        description=f"payout of {amount_minor} {currency} to {merchant_id}",
    )


def compute_platform_fee(settings: Settings, gross_minor: int, currency: str) -> int:
    """Fee = percentage (basis points) + fixed component, capped below the gross."""
    money = Money.from_minor(gross_minor, currency)
    fee = money.percentage(settings.platform_fee_bps)
    total = fee.minor + settings.platform_fee_fixed_minor
    if gross_minor <= 0:
        return 0
    if total >= gross_minor:
        # Never let the fee swallow the payment; the remainder goes to the merchant.
        return max(gross_minor - 1, 0)
    return total
