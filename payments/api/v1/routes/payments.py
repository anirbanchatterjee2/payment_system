"""Payment endpoints.

Every mutating endpoint is idempotent: it requires an ``Idempotency-Key`` header, runs its
write inside the shared transaction, and answers with either the freshly created resource
(``201``/``202`` + no replay header) or the *stored* response of the first attempt
(same status code + ``Idempotency-Replayed: true``).
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request, Response

from payments.api.deps import AuthContext, get_container_dep, get_uow, rate_limit
from payments.api.schemas import (
    CancelPaymentIn,
    CapturePaymentIn,
    CreatePaymentIn,
    CreateRefundIn,
    ListOut,
    PaymentOut,
    RefundOut,
)
from payments.application.container import AppContainer
from payments.application.dto import (
    CancelPaymentCommand,
    CapturePaymentCommand,
    CreatePaymentCommand,
    CreateRefundCommand,
    PaymentMethodDetails,
    RiskContext,
)
from payments.application.serializers import payment_to_dict, refund_to_dict
from payments.domain.enums import IdempotencyScope
from payments.domain.exceptions import ValidationError
from payments.infrastructure.db.uow import UnitOfWork
from payments.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/payments", tags=["payments"])

TERMINAL_PAYMENT_STATUSES = {
    "succeeded",
    "failed",
    "canceled",
    "authorized",
    "requires_action",
    "refunded",
    "partially_refunded",
}
TERMINAL_REFUND_STATUSES = {"succeeded", "failed"}


# --------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------
async def _idempotent(
    request: Request,
    uow: UnitOfWork,
    container: AppContainer,
    auth: AuthContext,
    scope: IdempotencyScope,
    body: Any,
    operation: Any,
    idempotency_key: str | None,
) -> Response:
    key = container.idempotency.validate_key(
        idempotency_key, required=True
    )
    result = await container.idempotency.execute(
        uow,
        merchant_id=auth.merchant_id,
        scope=scope,
        key=key,
        method=request.method,
        path=request.url.path,
        body=body,
        operation=operation,
    )
    await uow.commit()
    headers = {"Idempotency-Replayed": "true"} if result.replayed else None
    if request.query_params.get("wait") in {"1", "true", "yes"}:
        await _await_progress(uow, result.body, scope)
        # Re-read so the response reflects the converged state.
        resource_id = result.body.get("id")
        if resource_id and scope == IdempotencyScope.PAYMENT_CREATE:
            fresh = await uow.payments.get(str(resource_id))
            if fresh is not None:
                result.body = payment_to_dict(fresh)
        elif resource_id and scope == IdempotencyScope.REFUND_CREATE:
            fresh_refund = await uow.refunds.get(str(resource_id))
            if fresh_refund is not None:
                result.body = refund_to_dict(fresh_refund)
    return Response(
        content=json.dumps(result.body),
        status_code=result.status_code,
        media_type="application/json",
        headers=headers,
    )


async def _await_progress(uow: UnitOfWork, body: dict[str, Any], scope: IdempotencyScope) -> None:
    """Optionally block until the async pipeline converges (``?wait=true``)."""
    resource_id = body.get("id")
    if not resource_id:
        return
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if scope == IdempotencyScope.REFUND_CREATE:
            refund = await uow.refunds.get(str(resource_id))
            if refund is None or refund.status in TERMINAL_REFUND_STATUSES:
                return
        else:
            payment = await uow.payments.get(str(resource_id))
            if payment is None or payment.status in TERMINAL_PAYMENT_STATUSES:
                return
        await asyncio.sleep(0.05)


def _list_params(
    limit: int, cursor: str | None, status: str | None, customer_id: str | None,
    currency: str | None,
) -> dict[str, Any]:
    statuses = None
    if status:
        statuses = [s.strip() for s in status.split(",") if s.strip()]
        if not statuses:
            raise ValidationError("status filter must contain at least one value", param="status")
    return {
        "limit": limit,
        "cursor": cursor,
        "status": statuses,
        "customer_id": customer_id,
        "currency": currency,
    }


# --------------------------------------------------------------------------------------
# Create / read
# --------------------------------------------------------------------------------------
@router.post(
    "",
    response_model=PaymentOut,
    status_code=201,
    summary="Create a payment",
    responses={
        201: {"description": "Payment accepted and queued for processing"},
        409: {"description": "Idempotency key conflict"},
        422: {"description": "Validation error"},
    },
)
async def create_payment(
    request: Request,
    payload: CreatePaymentIn,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Required. Use a unique value for each logical payment request.",
    ),
    wait: bool = Query(default=False, description="Wait up to five seconds for processing."),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> Response:
    auth.require("payments:write")
    try:
        amount_minor = payload.amount_minor()
    except Exception as exc:
        raise ValidationError(str(exc), param="amount") from exc

    command = CreatePaymentCommand(
        merchant_id=auth.merchant_id,
        amount_minor=amount_minor,
        currency=payload.currency,
        payment_method=PaymentMethodDetails(
            type=payload.payment_method.type,
            token=payload.payment_method.token,
            last4=payload.payment_method.last4,
            brand=payload.payment_method.brand,
            exp_month=payload.payment_method.exp_month,
            exp_year=payload.payment_method.exp_year,
        ),
        customer_id=payload.customer_id,
        capture_method=payload.capture_method,
        description=payload.description,
        statement_descriptor=payload.statement_descriptor,
        metadata=dict(payload.metadata or {}),
        idempotency_key=idempotency_key,
        risk_context=RiskContext(
            ip_address=payload.risk_context.ip_address,
            email=payload.risk_context.email,
            user_agent=payload.risk_context.user_agent,
            country=payload.risk_context.country,
            device_id=payload.risk_context.device_id,
        ),
    )

    async def operation() -> tuple[int, dict[str, Any]]:
        payment, status = await container.payments(uow).create(command)
        return status, payment_to_dict(payment)

    return await _idempotent(
        request, uow, container, auth, IdempotencyScope.PAYMENT_CREATE,
        payload.model_dump(mode="json"), operation, idempotency_key,
    )


@router.get("", response_model=ListOut, summary="List payments")
async def list_payments(
    limit: int = Query(default=25, ge=1, le=100),
    cursor: str | None = Query(default=None),
    status: str | None = Query(default=None, description="Comma separated status filter"),
    customer_id: str | None = Query(default=None),
    currency: str | None = Query(default=None, min_length=3, max_length=3),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    filters = _list_params(limit, cursor, status, customer_id, currency)
    filters["merchant_id"] = auth.merchant_id
    rows, next_cursor = await uow.payments.list(**filters)
    return {
        "object": "list",
        "data": [payment_to_dict(row) for row in rows],
        "has_more": next_cursor is not None,
        "next_cursor": next_cursor,
    }


@router.get("/{payment_id}", response_model=PaymentOut, summary="Retrieve a payment")
async def get_payment(
    payment_id: str,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    payment = await container.payments(uow).get(payment_id, merchant_id=auth.merchant_id)
    return payment_to_dict(payment)


# --------------------------------------------------------------------------------------
# Lifecycle
# --------------------------------------------------------------------------------------
@router.post(
    "/{payment_id}/capture",
    response_model=PaymentOut,
    summary="Capture an authorised payment",
    responses={202: {"description": "Capture queued"}},
)
async def capture_payment(
    payment_id: str,
    request: Request,
    payload: CapturePaymentIn | None = None,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Required. Use a unique value for each logical payment request.",
    ),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> Response:
    auth.require("payments:write")
    body = payload.model_dump(mode="json") if payload else {}

    async def operation() -> tuple[int, dict[str, Any]]:
        payment, status = await container.payments(uow).capture(
            CapturePaymentCommand(
                payment_id=payment_id,
                merchant_id=auth.merchant_id,
                amount=body.get("amount"),
                idempotency_key=idempotency_key,
            )
        )
        return status, payment_to_dict(payment)

    return await _idempotent(
        request, uow, container, auth, IdempotencyScope.PAYMENT_CAPTURE, body, operation,
        idempotency_key,
    )


@router.post(
    "/{payment_id}/cancel",
    response_model=PaymentOut,
    summary="Cancel a payment",
)
async def cancel_payment(
    payment_id: str,
    request: Request,
    payload: CancelPaymentIn | None = None,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Required. Use a unique value for each logical payment request.",
    ),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> Response:
    auth.require("payments:write")
    body = payload.model_dump(mode="json") if payload else {}

    async def operation() -> tuple[int, dict[str, Any]]:
        payment, status = await container.payments(uow).cancel(
            CancelPaymentCommand(
                payment_id=payment_id,
                merchant_id=auth.merchant_id,
                idempotency_key=idempotency_key,
                reason=body.get("reason"),
            )
        )
        return status, payment_to_dict(payment)

    return await _idempotent(
        request, uow, container, auth, IdempotencyScope.PAYMENT_CANCEL, body, operation,
        idempotency_key,
    )


# --------------------------------------------------------------------------------------
# Refunds (nested under the payment, which is how callers think about them)
# --------------------------------------------------------------------------------------
@router.post(
    "/{payment_id}/refunds",
    response_model=RefundOut,
    status_code=202,
    summary="Refund a payment",
    responses={409: {"description": "Payment is not refundable"}},
)
async def create_refund(
    payment_id: str,
    request: Request,
    payload: CreateRefundIn | None = None,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Required. Use a unique value for each logical payment request.",
    ),
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> Response:
    auth.require("refunds:write")
    body = payload.model_dump(mode="json") if payload else {}

    async def operation() -> tuple[int, dict[str, Any]]:
        refund, status = await container.refunds(uow).create(
            CreateRefundCommand(
                payment_id=payment_id,
                merchant_id=auth.merchant_id,
                amount=body.get("amount"),
                currency=body.get("currency"),
                reason=body.get("reason"),
                idempotency_key=idempotency_key,
                created_by=auth.api_key.id,
            )
        )
        return status, refund_to_dict(refund)

    return await _idempotent(
        request, uow, container, auth, IdempotencyScope.REFUND_CREATE, body, operation,
        idempotency_key,
    )


@router.get(
    "/{payment_id}/refunds",
    response_model=ListOut,
    summary="List refunds for a payment",
)
async def list_payment_refunds(
    payment_id: str,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    await container.payments(uow).get(payment_id, merchant_id=auth.merchant_id)
    refunds = await container.refunds(uow).list_for_payment(payment_id)
    return {
        "object": "list",
        "data": [refund_to_dict(row) for row in refunds],
        "has_more": False,
        "next_cursor": None,
    }
