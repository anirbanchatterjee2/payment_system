"""Ledger endpoints: balances, entries and the invariant checker."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query

from payments.api.deps import AuthContext, get_container_dep, get_uow, rate_limit
from payments.api.schemas import ListOut
from payments.application.container import AppContainer
from payments.application.ledger import LedgerService
from payments.domain.enums import LedgerAccountType
from payments.infrastructure.db.uow import UnitOfWork
from payments.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/ledger", tags=["ledger"])


@router.get("/accounts", response_model=ListOut, summary="List ledger accounts")
async def list_accounts(
    owner_id: str | None = Query(default=None),
    currency: str | None = Query(default=None, min_length=3, max_length=3),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("ledger:read")
    accounts = await uow.ledger.list_accounts(owner_id=owner_id, currency=currency)
    return {
        "object": "list",
        "data": [
            {
                "id": account.id,
                "object": "ledger_account",
                "account_type": account.account_type,
                "owner_id": account.owner_id,
                "currency": account.currency,
                "name": account.name,
                "balance_minor": account.balance_minor,
                "status": account.status,
                "created_at": account.created_at.isoformat(),
            }
            for account in accounts
        ],
        "has_more": False,
        "next_cursor": None,
    }


@router.get("/entries", response_model=ListOut, summary="List ledger entries")
async def list_entries(
    account_id: str | None = Query(default=None),
    ref_type: str | None = Query(default=None),
    ref_id: str | None = Query(default=None),
    transfer_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("ledger:read")
    entries = await uow.ledger.list_entries(
        account_id=account_id,
        ref_type=ref_type,
        ref_id=ref_id,
        transfer_id=transfer_id,
        limit=limit,
        offset=offset,
    )
    return {
        "object": "list",
        "data": [
            {
                "id": entry.id,
                "object": "ledger_entry",
                "transfer_id": entry.transfer_id,
                "account_id": entry.account_id,
                "direction": entry.direction,
                "amount_minor": entry.amount_minor,
                "currency": entry.currency,
                "purpose": entry.purpose,
                "ref_type": entry.ref_type,
                "ref_id": entry.ref_id,
                "description": entry.description,
                "created_at": entry.created_at.isoformat(),
            }
            for entry in entries
        ],
        "has_more": len(entries) == limit,
        "next_cursor": None,
    }


@router.get(
    "/balance",
    summary="Merchant payable balance",
    description=(
        "The credit-normal balance of the merchant's payable account: a positive number "
        "is what the platform currently owes that merchant."
    ),
)
async def merchant_balance(
    currency: str = Query(min_length=3, max_length=3),
    merchant_id: str | None = Query(default=None),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("ledger:read")
    target = merchant_id or auth.merchant_id
    if target != auth.merchant_id and not auth.is_admin:
        from payments.domain.exceptions import PermissionDeniedError

        raise PermissionDeniedError("cannot read another merchant's balance")

    ledger = LedgerService(uow, container.settings)
    payable = await ledger.merchant_balance_minor(target, currency)
    return {
        "merchant_id": target,
        "currency": currency.upper(),
        "payable_minor": payable,
        "payable": _to_str(payable, currency),
        "as_of": _now_iso(),
    }


@router.get(
    "/verify",
    summary="Verify double-entry invariants",
    description=(
        "Recomputes every account balance from the entries and checks that the whole "
        "book nets to zero. Intended for health checks and on-call dashboards."
    ),
)
async def verify(
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    ledger = LedgerService(uow, container.settings)
    result = await ledger.verify_invariants()
    logger.info("ledger_verification", **{k: v for k, v in result.items() if k != "problems"})
    return result


@router.get("/accounts/{account_type}/{currency}", summary="Account balance by type")
async def account_balance(
    account_type: LedgerAccountType,
    currency: str,
    owner_id: str = Query(default="platform"),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("ledger:read")
    ledger = LedgerService(uow, container.settings)
    money = await ledger.balance(account_type, owner_id, currency)
    return {
        "account_type": account_type.value,
        "owner_id": owner_id,
        "currency": currency.upper(),
        "balance": str(money),
        "balance_minor": money.minor,
        "natural_sign": -1 if account_type in {LedgerAccountType.MERCHANT, LedgerAccountType.FEE} else 1,
    }


def _to_str(minor: int, currency: str) -> str:
    from payments.domain.money import exponent_for

    exponent = exponent_for(currency)
    return f"{minor / (10**exponent):.{exponent}f}"


def _now_iso() -> str:
    from payments.infrastructure.db.models import utcnow

    return utcnow().isoformat()
