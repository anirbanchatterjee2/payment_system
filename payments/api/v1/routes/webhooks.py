"""Webhook endpoints.

* ``POST /v1/webhooks/psp`` -- inbound events *from* the processor. No API key: the
  shared HMAC secret is the credential, and it authenticates the body rather than a
  bearer token an attacker could replay with a modified payload.
* ``/v1/webhook-subscriptions`` -- merchant-managed outbound subscriptions.
* ``/v1/webhook-deliveries`` -- inspection and manual replay of deliveries.
"""

from __future__ import annotations

import json
import secrets
import uuid
from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response

from payments.api.deps import AuthContext, get_container_dep, get_uow, rate_limit
from payments.api.schemas import (
    CreateSubscriptionIn,
    DeliveryOut,
    ListOut,
    SubscriptionOut,
)
from payments.application.container import AppContainer
from payments.application.serializers import delivery_to_dict, subscription_to_dict
from payments.domain.exceptions import NotFoundError, ValidationError
from payments.infrastructure.db.models import WebhookSubscription, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.security.signatures import SIGNATURE_HEADER
from payments.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(tags=["webhooks"])


# --------------------------------------------------------------------------------------
# Inbound (processor -> us)
# --------------------------------------------------------------------------------------
@router.post(
    "/webhooks/psp",
    status_code=202,
    summary="Receive a processor webhook",
    include_in_schema=True,
    responses={
        200: {"description": "Duplicate event, already handled"},
        202: {"description": "Event accepted"},
        400: {"description": "Invalid signature"},
    },
)
async def receive_psp_webhook(request: Request) -> Response:
    from payments.application.webhook_inbound import PspWebhookService

    container = get_container_dep()
    raw_body = await request.body()
    signature = request.headers.get(SIGNATURE_HEADER)

    try:
        payload = json.loads(raw_body) if raw_body else {}
    except json.JSONDecodeError as exc:
        raise ValidationError("webhook body must be valid JSON") from exc
    if not isinstance(payload, dict):
        raise ValidationError("webhook body must be a JSON object")

    async with container.new_session() as session:
        uow = container.uow(session)
        service = PspWebhookService(uow, container)
        status, body = await service.handle(raw_body, payload, signature)
        await uow.commit()

    return Response(
        content=json.dumps(body),
        status_code=status,
        media_type="application/json",
    )


# --------------------------------------------------------------------------------------
# Outbound subscriptions (us -> merchant)
# --------------------------------------------------------------------------------------
@router.post(
    "/webhook-subscriptions",
    response_model=SubscriptionOut,
    status_code=201,
    summary="Create a webhook subscription",
)
async def create_subscription(
    payload: CreateSubscriptionIn,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:write")
    if not payload.url.lower().startswith(("http://", "https://")):
        raise ValidationError("url must be http(s)", param="url")

    secret = payload.secret or f"whsec_{secrets.token_hex(24)}"
    subscription = WebhookSubscription(
        id=f"whs_{uuid.uuid4().hex}",
        merchant_id=auth.merchant_id,
        url=payload.url,
        description=payload.description,
        secret=secret,
        event_types=payload.event_types,
        status="active",
    )
    await uow.webhooks.add_subscription(subscription)
    await uow.commit()

    body = subscription_to_dict(subscription)
    body["secret"] = secret  # returned exactly once, at creation
    logger.info(
        "webhook_subscription_created",
        subscription_id=subscription.id,
        merchant_id=auth.merchant_id,
        url=payload.url,
    )
    return body


@router.get(
    "/webhook-subscriptions",
    response_model=ListOut,
    summary="List webhook subscriptions",
)
async def list_subscriptions(
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    rows = await uow.webhooks.list_subscriptions(merchant_id=auth.merchant_id)
    return {
        "object": "list",
        "data": [subscription_to_dict(row) for row in rows],
        "has_more": False,
        "next_cursor": None,
    }


@router.delete(
    "/webhook-subscriptions/{subscription_id}",
    response_model=SubscriptionOut,
    summary="Disable a webhook subscription",
)
async def delete_subscription(
    subscription_id: str,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:write")
    subscription = await uow.webhooks.get_subscription(
        subscription_id, merchant_id=auth.merchant_id
    )
    if subscription is None:
        raise NotFoundError(f"subscription '{subscription_id}' does not exist")
    subscription.status = "disabled"
    await uow.commit()
    return subscription_to_dict(subscription)


# --------------------------------------------------------------------------------------
# Delivery inspection / replay
# --------------------------------------------------------------------------------------
@router.get(
    "/webhook-deliveries",
    response_model=ListOut,
    summary="List webhook deliveries",
)
async def list_deliveries(
    status: str | None = Query(default=None),
    dead_letter: bool | None = Query(default=None),
    limit: int = Query(default=25, ge=1, le=100),
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:read")
    rows = await uow.webhooks.list_deliveries(
        merchant_id=auth.merchant_id, status=status, dead_letter=dead_letter, limit=limit
    )
    return {
        "object": "list",
        "data": [delivery_to_dict(row) for row in rows],
        "has_more": False,
        "next_cursor": None,
    }


@router.post(
    "/webhook-deliveries/{delivery_id}/redeliver",
    response_model=DeliveryOut,
    summary="Replay a dead-lettered delivery",
)
async def redeliver(
    delivery_id: str,
    uow: UnitOfWork = Depends(get_uow),
    auth: AuthContext = Depends(rate_limit),
) -> dict[str, Any]:
    auth.require("payments:write")
    delivery = await uow.webhooks.get_delivery(delivery_id)
    if delivery is None or delivery.merchant_id != auth.merchant_id:
        raise NotFoundError(f"delivery '{delivery_id}' does not exist")
    if delivery.status == "delivered":
        raise ValidationError(
            "delivery already succeeded", code="already_delivered", status_code=409
        )
    delivery.status = "pending"
    delivery.dead_letter = False
    delivery.attempts = 0
    delivery.next_attempt_at = utcnow()
    delivery.last_error = None
    await uow.commit()
    metrics.WEBHOOK_DELIVERIES.labels(outcome="replayed").inc()
    return delivery_to_dict(delivery)
