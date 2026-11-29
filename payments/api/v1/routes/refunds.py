"""Refund read endpoints (the write endpoint lives with its payment)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query

from payments.api.deps import AuthContext, get_container_dep, get_uow, rate_limit
from payments.api.schemas import ListOut, RefundOut
from payments.application.container import AppContainer
from payments.application.serializers import refund_to_dict
from payments.infrastructure.db.uow import UnitOfWork

router = APIRouter(prefix="/refunds", tags=["refunds"])


@router.get("/{refund_id}", response_model=RefundOut, summary="Retrieve a refund")
async def get_refund(
    refund_id: str,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    refund = await container.refunds(uow).get(refund_id, merchant_id=auth.merchant_id)
    return refund_to_dict(refund)


@router.get("", response_model=ListOut, summary="List refunds")
async def list_refunds(
    limit: int = Query(default=25, ge=1, le=100),
    cursor: str | None = Query(default=None),
    payment_id: str | None = Query(default=None),
    status: str | None = Query(default=None),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    statuses = [s.strip() for s in status.split(",") if s.strip()] if status else None
    rows, next_cursor = await container.refunds(uow).list(
        merchant_id=auth.merchant_id,
        payment_id=payment_id,
        status=statuses,
        limit=limit,
        cursor=cursor,
    )
    return {
        "object": "list",
        "data": [refund_to_dict(row) for row in rows],
        "has_more": next_cursor is not None,
        "next_cursor": next_cursor,
    }
