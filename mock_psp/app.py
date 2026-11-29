"""Mock payment service provider.

A small but *behaviourally honest* stand-in for a real processor: it honours
idempotency keys, returns the responses a real PSP would, and -- crucially -- sends
signed webhooks back to the caller so the platform's webhook path (signature verification,
replay protection, idempotent application) is exercised end to end without a third-party
account.

Card tokens drive the outcome so tests and demos are deterministic:

===================  ==================================================================
``tok_visa``         succeeds (or authorises when ``capture=false``)
``tok_mastercard``   succeeds
``tok_decline``      hard decline (``card_declined``)
``tok_insufficient`` decline with ``insufficient_funds``
``tok_threeds``      ``requires_action`` with a 3-D Secure redirect URL
``tok_slow``         the request times out (exercises retry + circuit breaker)
``tok_flaky``        500 twice, then succeeds (exercises backoff)
``tok_delayed``      stays ``processing``; the outcome arrives via webhook only
===================  ==================================================================
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field

from payments.infrastructure.security.signatures import SIGNATURE_HEADER, build_signature_header

router = APIRouter()


class ChargeRequest(BaseModel):
    amount_minor: int = Field(ge=1)
    currency: str = Field(min_length=3, max_length=3)
    payment_method_token: str
    customer_id: str | None = None
    capture: bool = True
    description: str | None = None
    statement_descriptor: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class RefundRequest(BaseModel):
    amount_minor: int = Field(ge=1)
    currency: str
    reason: str | None = None


class ChargeStore:
    """In-memory charge/refund store with idempotency support."""

    def __init__(self) -> None:
        self.charges: dict[str, dict[str, Any]] = {}
        self.refunds: dict[str, dict[str, Any]] = {}
        self.idempotency: dict[str, str] = {}
        self.flaky_counters: dict[str, int] = {}

    def by_idempotency(self, key: str) -> dict[str, Any] | None:
        charge_id = self.idempotency.get(key)
        return self.charges.get(charge_id) if charge_id else None


STORE = ChargeStore()


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def _failure(token: str) -> dict[str, Any] | None:
    if token.startswith("tok_decline"):
        return {"reason": "card_declined", "message": "This card was declined."}
    if token.startswith("tok_insufficient"):
        return {"reason": "insufficient_funds", "message": "Insufficient funds."}
    if token.startswith("tok_expired"):
        return {"reason": "expired_card", "message": "This card is expired."}
    return None


def _outcome_for(token: str, capture: bool) -> str:
    if token.startswith("tok_threeds"):
        return "requires_action"
    if token.startswith("tok_delayed"):
        return "processing"
    if _failure(token):
        return "failed"
    if capture:
        return "succeeded"
    return "authorized"


# --------------------------------------------------------------------------------------
# Charges
# --------------------------------------------------------------------------------------
@router.post("/v1/charges", status_code=201)
async def create_charge(
    payload: ChargeRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    # Deterministic fault injection for retry / breaker tests.
    if payload.payment_method_token.startswith("tok_slow"):
        await asyncio.sleep(30)  # the client will time out first
    if payload.payment_method_token.startswith("tok_flaky") and idempotency_key:
        count = STORE.flaky_counters.get(idempotency_key, 0)
        if count < 2:
            STORE.flaky_counters[idempotency_key] = count + 1
            raise HTTPException(status_code=500, detail="upstream hiccup")

    if idempotency_key:
        existing = STORE.by_idempotency(idempotency_key)
        if existing is not None:
            return existing

    outcome = _outcome_for(payload.payment_method_token, payload.capture)
    charge_id = _new_id("ch")
    charge: dict[str, Any] = {
        "id": charge_id,
        "amount_minor": payload.amount_minor,
        "currency": payload.currency.upper(),
        "status": outcome,
        "created_at": _now(),
        "metadata": payload.metadata,
        "payment_id": payload.metadata.get("payment_id"),
        "customer_id": payload.customer_id,
    }
    if outcome == "failed":
        charge["failure"] = _failure(payload.payment_method_token)
    if outcome == "requires_action":
        charge["action_url"] = f"https://psp.example/3ds/{charge_id}"
    if outcome == "authorized":
        charge["capturable"] = True

    STORE.charges[charge_id] = charge
    if idempotency_key:
        STORE.idempotency[idempotency_key] = charge_id

    # Real processors confirm asynchronously; we always send the webhook so the platform's
    # inbound signature/verification path is exercised even for synchronous outcomes.
    if outcome in {"succeeded", "authorized", "failed", "requires_action"}:
        await _send_webhook(
            request,
            event_type={
                "succeeded": "charge.succeeded",
                "authorized": "charge.authorized",
                "failed": "charge.failed",
                "requires_action": "charge.requires_action",
            }[outcome],
            object_payload=_public_charge(charge),
        )
    return charge


@router.get("/v1/charges/{charge_id}")
async def get_charge(charge_id: str) -> dict[str, Any]:
    charge = STORE.charges.get(charge_id)
    if charge is None:
        raise HTTPException(status_code=404, detail="charge not found")
    return charge


@router.get("/v1/charges")
async def list_charges(created_after: str | None = None, limit: int = 100) -> dict[str, Any]:
    items = list(STORE.charges.values())
    if created_after:
        items = [c for c in items if str(c.get("created_at", "")) >= created_after]
    return {"data": items[:limit]}


@router.post("/v1/charges/{charge_id}/capture")
async def capture_charge(
    charge_id: str,
    payload: dict[str, Any],
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    charge = STORE.charges.get(charge_id)
    if charge is None:
        raise HTTPException(status_code=404, detail="charge not found")
    if charge["status"] == "succeeded":
        return charge  # idempotent re-capture
    if charge["status"] != "authorized":
        raise HTTPException(status_code=409, detail=f"charge is {charge['status']}")
    charge["status"] = "succeeded"
    await _send_webhook(
        request, event_type="charge.captured", object_payload=_public_charge(charge)
    )
    return charge


@router.post("/v1/charges/{charge_id}/cancel")
async def cancel_charge(
    charge_id: str,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    charge = STORE.charges.get(charge_id)
    if charge is None:
        raise HTTPException(status_code=404, detail="charge not found")
    if charge["status"] in {"canceled", "failed"}:
        return charge
    if charge["status"] == "succeeded":
        raise HTTPException(status_code=409, detail="charge already captured")
    charge["status"] = "canceled"
    await _send_webhook(
        request, event_type="charge.canceled", object_payload=_public_charge(charge)
    )
    return charge


@router.post("/v1/charges/{charge_id}/refunds", status_code=201)
async def refund_charge(
    charge_id: str,
    payload: RefundRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    charge = STORE.charges.get(charge_id)
    if charge is None:
        raise HTTPException(status_code=404, detail="charge not found")
    if charge["status"] not in {"succeeded", "refunded"}:
        raise HTTPException(status_code=409, detail="charge is not refundable")

    if idempotency_key:
        existing_id = STORE.idempotency.get(idempotency_key)
        if existing_id and existing_id in STORE.refunds:
            return STORE.refunds[existing_id]

    refund_id = _new_id("re")
    refund = {
        "id": refund_id,
        "charge_id": charge_id,
        "amount_minor": payload.amount_minor,
        "currency": payload.currency.upper(),
        "status": "succeeded",
        "reason": payload.reason,
        "created_at": _now(),
    }
    STORE.refunds[refund_id] = refund
    if idempotency_key:
        STORE.idempotency[idempotency_key] = refund_id

    charge["status"] = "refunded"
    await _send_webhook(
        request,
        event_type="refund.succeeded",
        object_payload={
            **refund,
            "provider_ref": charge_id,
            "charge_provider_ref": charge_id,
        },
    )
    return refund


# --------------------------------------------------------------------------------------
# Webhook delivery back to the platform
# --------------------------------------------------------------------------------------
async def _send_webhook(request: Request, *, event_type: str, object_payload: dict[str, Any]) -> None:

    target = request.headers.get("X-Webhook-URL") or "http://localhost:8000/v1/webhooks/psp"
    secret = request.headers.get("X-Webhook-Secret") or "dev-only-psp-webhook-secret-change-me"
    event = {
        "id": f"pspevt_{uuid.uuid4().hex}",
        "type": event_type,
        "created": _now(),
        "provider_ref": object_payload.get("charge_id") or object_payload.get("id"),
        "data": {"object": object_payload},
    }
    body = json_dumps(event)
    headers = {
        "Content-Type": "application/json",
        SIGNATURE_HEADER: build_signature_header(secret, body.encode()),
        "X-Event-Type": event_type,
    }
    # Fire-and-forget: the platform must cope with webhooks arriving in any order.
    asyncio.get_running_loop().create_task(_post(target, body, headers))


async def _post(url: str, body: str, headers: dict[str, str]) -> None:
    import httpx

    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(url, content=body.encode(), headers=headers)
    except Exception:  # pragma: no cover - the mock never retries
        pass


def json_dumps(payload: dict[str, Any]) -> str:
    import json

    return json.dumps(payload, separators=(",", ":"))


def _public_charge(charge: dict[str, Any]) -> dict[str, Any]:
    payload = {
        "id": charge["id"],
        "provider_ref": charge["id"],
        "payment_id": charge.get("payment_id"),
        "amount_minor": charge["amount_minor"],
        "currency": charge["currency"],
        "status": charge["status"],
        "created_at": charge["created_at"],
        "metadata": charge.get("metadata") or {},
    }
    if charge.get("failure"):
        payload["failure"] = charge["failure"]
    if charge.get("action_url"):
        payload["action_url"] = charge["action_url"]
    return payload


def create_mock_psp_app() -> FastAPI:
    app = FastAPI(
        title="Mock PSP",
        version="1.0.0",
        description="Deterministic payment service provider stand-in for local development.",
    )
    app.include_router(router)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_mock_psp_app()


def run() -> None:  # pragma: no cover - entry point
    import os

    import uvicorn

    uvicorn.run(
        app,
        host=os.environ.get("PSP_HOST", "0.0.0.0"),
        port=int(os.environ.get("PSP_PORT", "8090")),
        log_config=None,
    )


if __name__ == "__main__":  # pragma: no cover
    run()
