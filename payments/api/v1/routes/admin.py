"""Admin endpoints: reconciliation, settlement, outbox control, API keys.

Everything here requires the ``admin`` scope. These are the levers an on-call engineer
needs during an incident: replay parked work, prove the books balance, force a
settlement, or revoke a leaked key.
"""

from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request, Response

from payments.api.deps import AuthContext, get_container_dep, get_uow, rate_limit
from payments.api.schemas import (
    ApiKeyOut,
    CreateApiKeyIn,
    ListOut,
    ReconcileIn,
    ReconciliationOut,
    SettleIn,
    SettlementOut,
)
from payments.application.container import AppContainer
from payments.application.reconciliation import ReconciliationService
from payments.application.serializers import api_key_to_dict, settlement_to_dict
from payments.application.settlement import SettlementService
from payments.domain.enums import IdempotencyScope
from payments.domain.exceptions import NotFoundError
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.security.api_keys import create_api_key, default_expiry
from payments.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(tags=["admin"])


# --------------------------------------------------------------------------------------
# Reconciliation
# --------------------------------------------------------------------------------------
@router.post(
    "/admin/reconciliations",
    response_model=ReconciliationOut,
    status_code=201,
    summary="Run a reconciliation against the processor",
)
async def run_reconciliation(
    payload: ReconcileIn | None = None,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    body = payload or ReconcileIn()
    service = ReconciliationService(uow, container)
    report, _status = await service.run(
        merchant_id=body.merchant_id,
        lookback_minutes=body.lookback_minutes,
    )
    await uow.commit()
    return await service.get_report(report.id)


@router.get(
    "/admin/reconciliations",
    response_model=ListOut,
    summary="List reconciliation reports",
)
async def list_reconciliations(
    limit: int = Query(default=25, ge=1, le=100),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    service = ReconciliationService(uow, container)
    return {
        "object": "list",
        "data": await service.list_reports(limit=limit),
        "has_more": False,
        "next_cursor": None,
    }


@router.get(
    "/admin/reconciliations/{report_id}",
    response_model=ReconciliationOut,
    summary="Retrieve a reconciliation report",
)
async def get_reconciliation(
    report_id: str,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    service = ReconciliationService(uow, container)
    return await service.get_report(report_id)


# --------------------------------------------------------------------------------------
# Settlement
# --------------------------------------------------------------------------------------
@router.post(
    "/admin/settlements",
    response_model=SettlementOut,
    status_code=201,
    summary="Settle a merchant's payable balance",
)
async def run_settlement(
    request: Request,
    payload: SettleIn,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Required. Use a unique value for each settlement operation.",
    ),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> Response:
    auth.require("admin")
    body = payload.model_dump(mode="json")
    key = container.idempotency.validate_key(
        idempotency_key, required=True
    )

    async def operation() -> tuple[int, dict[str, Any]]:
        service = SettlementService(uow, container)
        settlement, status = await service.run(
            merchant_id=payload.merchant_id,
            currency=payload.currency,
            reference=payload.reference,
        )
        return status, settlement_to_dict(settlement)

    result = await container.idempotency.execute(
        uow,
        merchant_id=auth.merchant_id,
        scope=IdempotencyScope.SETTLEMENT_RUN,
        key=key,
        method="POST",
        path="/v1/admin/settlements",
        body=body,
        operation=operation,
    )
    await uow.commit()
    return Response(
        content=json.dumps(result.body),
        status_code=result.status_code,
        media_type="application/json",
        headers={"Idempotency-Replayed": "true"} if result.replayed else None,
    )


@router.get(
    "/admin/settlements",
    response_model=ListOut,
    summary="List settlements",
)
async def list_settlements(
    merchant_id: str | None = Query(default=None),
    limit: int = Query(default=25, ge=1, le=100),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    rows = await uow.settlements.list(merchant_id=merchant_id, limit=limit)
    return {
        "object": "list",
        "data": [settlement_to_dict(row) for row in rows],
        "has_more": False,
        "next_cursor": None,
    }


# --------------------------------------------------------------------------------------
# Outbox / pipeline control
# --------------------------------------------------------------------------------------
@router.get("/admin/outbox/stats", summary="Outbox pipeline statistics")
async def outbox_stats(
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    stats = await uow.outbox.stats()
    lag = await uow.outbox.pending_age_seconds()
    dead_letters = await uow.webhooks.dead_letter_stats()
    return {
        "outbox": stats,
        "oldest_pending_age_seconds": lag,
        "webhook_dead_letters": dead_letters,
        "checked_at": _now(),
    }


@router.post(
    "/admin/outbox/requeue",
    summary="Requeue dead-lettered outbox events",
)
async def requeue_outbox(
    topic: str | None = Query(default=None),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    if not topic:
        return {"requeued": 0, "hint": "pass ?topic= to select events to replay"}
    requeued = await uow.outbox.requeue_topic(topic)
    await uow.commit()
    logger.warning("outbox_manual_requeue", topic=topic, count=requeued, actor=auth.api_key.id)
    return {"requeued": requeued, "topic": topic}


# --------------------------------------------------------------------------------------
# API keys
# --------------------------------------------------------------------------------------
@router.post(
    "/api-keys",
    response_model=ApiKeyOut,
    status_code=201,
    summary="Create an API key",
    description="The secret is returned once and never again; store it immediately.",
)
async def create_key(
    payload: CreateApiKeyIn,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    raw_key, record = create_api_key(
        merchant_id=payload.merchant_id,
        name=payload.name,
        settings=container.settings,
        scopes=payload.scopes,
        expires_at=payload.expires_at or default_expiry(container.settings),
    )
    await uow.api_keys.add(record)
    await uow.commit()
    logger.info(
        "api_key_created",
        key_id=record.id,
        merchant_id=record.merchant_id,
        scopes=record.scope_values,
        actor=auth.api_key.id,
    )
    return api_key_to_dict(record, secret=raw_key)


@router.get("/api-keys", response_model=ListOut, summary="List API keys")
async def list_keys(
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    rows = await uow.api_keys.list(merchant_id=None if auth.is_admin else auth.merchant_id)
    return {
        "object": "list",
        "data": [api_key_to_dict(row) for row in rows],
        "has_more": False,
        "next_cursor": None,
    }


@router.delete("/api-keys/{key_id}", response_model=ApiKeyOut, summary="Revoke an API key")
async def revoke_key(
    key_id: str,
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("admin")
    record = await uow.api_keys.get(key_id)
    if record is None:
        raise NotFoundError(f"api key '{key_id}' does not exist")
    if not auth.is_admin:
        from payments.domain.exceptions import PermissionDeniedError

        raise PermissionDeniedError("cannot revoke another merchant's key")
    await uow.api_keys.revoke(key_id, merchant_id=record.merchant_id)
    record.status = "revoked"
    await uow.commit()
    logger.warning("api_key_revoked", key_id=key_id, actor=auth.api_key.id)
    return api_key_to_dict(record)


def _now() -> str:
    from payments.infrastructure.db.models import utcnow

    return utcnow().isoformat()
