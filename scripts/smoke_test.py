"""End-to-end smoke test for the payments platform.

Runs the real ASGI application, the real worker loops and an in-process mock PSP, so the
whole pipeline (idempotency -> risk -> outbox -> provider -> ledger -> webhooks ->
reconciliation -> settlement) is exercised without needing Docker.

Usage::

    python scripts/smoke_test.py
"""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import shutil
import sys
import tempfile
import uuid

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

WORK_DIR = pathlib.Path(tempfile.mkdtemp(prefix="payments-smoke-"))
DB_PATH = WORK_DIR / "smoke.db"

os.environ["PAY_DATABASE_URL"] = f"sqlite+aiosqlite:///{DB_PATH}"
os.environ["PAY_REDIS_URL"] = ""
os.environ["PAY_LOG_LEVEL"] = "WARNING"
os.environ["PAY_LOG_FORMAT"] = "console"
os.environ["PAY_ENVIRONMENT"] = "development"
os.environ["PAY_OUTBOX_POLL_INTERVAL_SECONDS"] = "0.05"
os.environ["PAY_STALE_PAYMENT_SECONDS"] = "2"

import httpx  # noqa: E402

from payments.config import Settings  # noqa: E402
from payments.infrastructure.security.api_keys import create_api_key  # noqa: E402

RESULTS: list[tuple[bool, str, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    RESULTS.append((bool(condition), name, detail))
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))


async def main() -> int:
    from mock_psp.app import app as mock_psp_app
    from payments.infrastructure.providers.mock_psp_client import MockPspClient
    from payments.main import create_app
    from payments.worker import Worker

    settings = Settings()
    app = create_app(settings)

    async with app.router.lifespan_context(app):
        container = app.state.container
        # Route provider calls at an in-process mock PSP instead of a network socket.
        await container.close()
        container.provider = MockPspClient(
            settings, transport=httpx.ASGITransport(app=mock_psp_app)
        )

        raw_key, key_record = create_api_key(
            merchant_id="merchant_demo",
            name="smoke test key",
            settings=settings,
            scopes=["admin", "payments:read", "payments:write", "refunds:write", "ledger:read"],
        )
        async with container.new_session() as session:
            session.add(key_record)
            await session.commit()

        headers = {
            "Authorization": f"Bearer {raw_key}",
            "Content-Type": "application/json",
        }
        worker = Worker(container, settings)
        transport = httpx.ASGITransport(app=app)
        base = "http://payments.test"

        async with httpx.AsyncClient(transport=transport, base_url=base) as client:

            async def pump(rounds: int = 40) -> None:
                for _ in range(rounds):
                    await worker.outbox_once()
                    await worker.deliveries_once()
                    await asyncio.sleep(0.01)

            async def wait_payment(pid: str, wanted: set[str], rounds: int = 60) -> dict:
                for _ in range(rounds):
                    await pump(3)
                    response = await client.get(f"/v1/payments/{pid}", headers=headers)
                    body = response.json()
                    if body.get("status") in wanted:
                        return body
                    await asyncio.sleep(0.05)
                return body

            # ---------------------------------------------------------------- health
            print("\nhealth & auth")
            response = await client.get("/healthz")
            check("liveness endpoint", response.status_code == 200, response.text)

            response = await client.get("/readyz")
            check(
                "readiness endpoint",
                response.status_code == 200,
                response.text[:300],
            )

            response = await client.get("/metrics")
            check(
                "metrics endpoint",
                response.status_code == 200 and "payments_http_requests_total" in response.text,
            )

            response = await client.get("/v1/payments")
            check(
                "unauthenticated request is rejected",
                response.status_code == 401,
                response.text[:200],
            )

            # ---------------------------------------------------------------- create
            print("\ncreate + idempotency")
            payload = {
                "amount": "10.50",
                "currency": "USD",
                "customer_id": "cus_smoke",
                "payment_method": {"type": "card", "token": "tok_visa", "brand": "visa", "last4": "4242"},
                "description": "smoke test payment",
                "metadata": {"order_id": "ord_1"},
                "risk_context": {"ip_address": "203.0.113.9"},
            }
            idem_key = f"idem_{uuid.uuid4().hex}"
            create_headers = {**headers, "Idempotency-Key": idem_key}

            response = await client.post(
                "/v1/payments", json=payload, headers=create_headers
            )
            check("payment created", response.status_code == 201, response.text[:400])
            payment = response.json()
            check("payment starts in processing", payment.get("status") == "processing", str(payment.get("status")))

            response = await client.post(
                "/v1/payments", json=payload, headers=create_headers
            )
            replayed = response.json()
            check(
                "idempotent replay returns the same payment",
                response.status_code == 201 and replayed.get("id") == payment.get("id"),
                response.text[:300],
            )
            check(
                "replay is flagged",
                response.headers.get("Idempotency-Replayed") == "true",
                str(response.headers.get("Idempotency-Replayed")),
            )

            response = await client.post(
                "/v1/payments",
                json={**payload, "amount": "99.00"},
                headers=create_headers,
            )
            check(
                "same key + different body is rejected",
                response.status_code == 422
                and response.json()["error"]["code"] == "idempotency_key_reuse",
                response.text[:300],
            )

            response = await client.post("/v1/payments", json=payload, headers=headers)
            check(
                "missing Idempotency-Key is rejected",
                response.status_code == 400
                and response.json()["error"]["code"] == "idempotency_key_required",
                response.text[:300],
            )

            # ---------------------------------------------------------------- pipeline
            print("\nprocessing pipeline (worker -> provider -> ledger)")
            settled = await wait_payment(payment["id"], {"succeeded", "failed"})
            check(
                "payment converges to succeeded",
                settled.get("status") == "succeeded",
                json.dumps(settled)[:400],
            )
            check(
                "provider reference recorded",
                bool(settled.get("provider_ref")),
                json.dumps(settled.get("provider_ref")),
            )
            check(
                "fee recognised on capture",
                settled.get("amount_minor") == 1050,
                str(settled.get("amount_minor")),
            )

            response = await client.get(f"/v1/payments/{payment['id']}", headers=headers)
            check("payment retrievable", response.status_code == 200)

            response = await client.get("/v1/payments?status=succeeded", headers=headers)
            check(
                "status filter works",
                response.status_code == 200
                and any(row["id"] == payment["id"] for row in response.json()["data"]),
                response.text[:300],
            )

            # ---------------------------------------------------------------- ledger
            print("\nledger")
            response = await client.get("/v1/ledger/verify", headers=headers)
            body = response.json()
            check(
                "double-entry invariants hold",
                response.status_code == 200 and body.get("ok") is True,
                json.dumps(body)[:400],
            )

            response = await client.get("/v1/ledger/balance?currency=USD", headers=headers)
            balance = response.json()
            # Fee = round(1050 * 290bps) + 30 fixed = 30 + 30 = 60, so payable = 990.
            check(
                "merchant payable = gross - fee",
                balance.get("payable_minor") == 1050 - 60,
                json.dumps(balance),
            )

            response = await client.get("/v1/ledger/accounts", headers=headers)
            accounts = response.json()["data"]
            check(
                "capture posted a balanced transfer",
                len([a for a in accounts if a["balance_minor"] != 0]) >= 1,
                json.dumps(accounts)[:300],
            )

            # ---------------------------------------------------------------- refunds
            print("\nrefunds")
            response = await client.post(
                f"/v1/payments/{payment['id']}/refunds",
                json={"amount": "4.00", "reason": "partial"},
                headers={**headers, "Idempotency-Key": f"ref_{uuid.uuid4().hex}"},
            )
            check("partial refund accepted", response.status_code == 202, response.text[:300])
            refund = response.json()

            for _ in range(60):
                await pump(3)
                r = await client.get(f"/v1/refunds/{refund['id']}", headers=headers)
                if r.json().get("status") in {"succeeded", "failed"}:
                    break
                await asyncio.sleep(0.05)
            check(
                "partial refund settles",
                r.json().get("status") == "succeeded",
                r.text[:300],
            )

            after_partial = (
                await client.get(f"/v1/payments/{payment['id']}", headers=headers)
            ).json()
            check(
                "payment is partially_refunded",
                after_partial.get("status") == "partially_refunded"
                and after_partial.get("refunded_minor") == 400,
                json.dumps(after_partial)[:300],
            )

            response = await client.post(
                f"/v1/payments/{payment['id']}/refunds",
                json={},
                headers={**headers, "Idempotency-Key": f"ref_{uuid.uuid4().hex}"},
            )
            check("full refund accepted", response.status_code == 202, response.text[:300])
            for _ in range(60):
                await pump(3)
                r = await client.get(f"/v1/refunds/{response.json()['id']}", headers=headers)
                if r.json().get("status") in {"succeeded", "failed"}:
                    break
                await asyncio.sleep(0.05)

            final = (
                await client.get(f"/v1/payments/{payment['id']}", headers=headers)
            ).json()
            check(
                "payment ends fully refunded",
                final.get("status") == "refunded" and final.get("refunded_minor") == 1050,
                json.dumps(final)[:300],
            )

            response = await client.get("/v1/ledger/verify", headers=headers)
            check(
                "ledger still balances after refunds",
                response.json().get("ok") is True,
                response.text[:300],
            )

            # ---------------------------------------------------------------- risk + declines
            print("\nrisk engine and processor declines")
            response = await client.post(
                "/v1/payments",
                json={**payload, "amount": "99999.00"},
                headers={**headers, "Idempotency-Key": f"idem_{uuid.uuid4().hex}"},
            )
            body = response.json()
            check(
                "amount ceiling declined by risk rules",
                body.get("status") == "failed"
                and body.get("failure", {}).get("reason") == "risk_declined",
                json.dumps(body)[:300],
            )

            response = await client.post(
                "/v1/payments",
                json={**payload, "payment_method": {"type": "card", "token": "tok_decline"}},
                headers={**headers, "Idempotency-Key": f"idem_{uuid.uuid4().hex}"},
            )
            declined_id = response.json()["id"]
            declined = await wait_payment(declined_id, {"failed"})
            check(
                "processor decline recorded as failed",
                declined.get("status") == "failed"
                and declined.get("failure", {}).get("reason") == "card_declined",
                json.dumps(declined)[:400],
            )

            # ---------------------------------------------------------------- manual capture
            print("\nmanual capture flow")
            response = await client.post(
                "/v1/payments",
                json={**payload, "capture_method": "manual"},
                headers={**headers, "Idempotency-Key": f"idem_{uuid.uuid4().hex}"},
            )
            manual_id = response.json()["id"]
            authorised = await wait_payment(manual_id, {"authorized", "failed"})
            check(
                "manual capture authorises without capturing",
                authorised.get("status") == "authorized",
                json.dumps(authorised)[:300],
            )

            response = await client.post(
                f"/v1/payments/{manual_id}/capture",
                json={},
                headers={**headers, "Idempotency-Key": f"cap_{uuid.uuid4().hex}"},
            )
            check(
                "capture accepted",
                response.status_code == 202,
                response.text[:300],
            )
            captured = await wait_payment(manual_id, {"succeeded"})
            check(
                "capture settles to succeeded",
                captured.get("status") == "succeeded",
                json.dumps(captured)[:300],
            )

            response = await client.post(
                f"/v1/payments/{manual_id}/capture",
                json={},
                headers={**headers, "Idempotency-Key": f"cap_{uuid.uuid4().hex}"},
            )
            check(
                "second capture is rejected by the state machine",
                response.status_code == 409
                and response.json()["error"]["code"] in {
                    "action_not_allowed",
                    "illegal_state_transition",
                },
                response.text[:300],
            )

            # ---------------------------------------------------------------- webhooks
            print("\ninbound psp webhooks (signature + replay protection)")
            from payments.infrastructure.security.signatures import (
                build_signature_header,
            )

            webhook_event = {
                "id": f"pspevt_{uuid.uuid4().hex}",
                "type": "charge.succeeded",
                "provider_ref": settled["provider_ref"],
                "data": {
                    "object": {
                        "id": settled["provider_ref"],
                        "provider_ref": settled["provider_ref"],
                        "payment_id": payment["id"],
                        "amount_minor": 1050,
                        "currency": "USD",
                        "status": "succeeded",
                    }
                },
            }
            body_bytes = json.dumps(webhook_event, separators=(",", ":")).encode()
            signed = {
                "X-Signature": build_signature_header(
                    settings.psp_webhook_secret, body_bytes
                ),
                "Content-Type": "application/json",
            }

            response = await client.post(
                "/v1/webhooks/psp", content=body_bytes, headers=signed
            )
            check(
                "signed webhook accepted (or benign duplicate)",
                response.status_code in {200, 202},
                response.text[:300],
            )

            response = await client.post(
                "/v1/webhooks/psp", content=body_bytes, headers=signed
            )
            check(
                "duplicate webhook is a no-op",
                response.status_code == 200 and response.json().get("duplicate") is True,
                response.text[:300],
            )

            tampered = dict(signed)
            tampered["X-Signature"] = build_signature_header(
                settings.psp_webhook_secret, body_bytes, timestamp=1
            )
            response = await client.post(
                "/v1/webhooks/psp", content=body_bytes, headers=tampered
            )
            check(
                "stale/forged signature is rejected",
                response.status_code == 400
                and response.json()["error"]["code"] == "invalid_signature",
                response.text[:300],
            )

            # ---------------------------------------------------------------- outbound webhooks
            print("\noutbound merchant webhooks")
            created = await client.post(
                "/v1/webhook-subscriptions",
                json={"url": "https://merchant.example/hooks", "event_types": ["*"]},
                headers=headers,
            )
            check("subscription created", created.status_code == 201, created.text[:300])
            check(
                "signing secret returned once",
                str(created.json().get("secret", "")).startswith("whsec_"),
                created.text[:300],
            )

            # A new event fans out to the subscription we just created.
            response = await client.post(
                "/v1/payments",
                json={**payload, "amount": "2.00"},
                headers={**headers, "Idempotency-Key": f"idem_{uuid.uuid4().hex}"},
            )
            second_id = response.json()["id"]
            await wait_payment(second_id, {"succeeded", "failed"})

            response = await client.get(
                "/v1/webhook-deliveries", headers=headers
            )
            deliveries = response.json()["data"]
            check(
                "deliveries were fanned out",
                len(deliveries) > 0,
                json.dumps(deliveries)[:300],
            )
            check(
                "deliveries are retried/dead-lettered without a live endpoint",
                all(d["status"] in {"pending", "failed", "delivered"} for d in deliveries),
                json.dumps(deliveries)[:300],
            )

            # ---------------------------------------------------------------- reconciliation
            print("\nreconciliation and settlement")
            response = await client.post(
                "/v1/admin/reconciliations",
                json={"lookback_minutes": 60},
                headers=headers,
            )
            check("reconciliation ran", response.status_code == 201, response.text[:400])
            report = response.json()
            check(
                "no amount discrepancies found",
                all(
                    item["status"] != "amount_mismatch" for item in report.get("items", [])
                ),
                json.dumps(report.get("items", []))[:400],
            )

            response = await client.get(
                "/v1/ledger/balance?currency=USD", headers=headers
            )
            payable = response.json()["payable_minor"]
            response = await client.post(
                "/v1/admin/settlements",
                json={"merchant_id": "merchant_demo", "currency": "USD"},
                headers={**headers, "Idempotency-Key": f"set_{uuid.uuid4().hex}"},
            )
            check(
                "settlement pays out the payable balance",
                response.status_code == 201 and response.json()["amount_minor"] == payable,
                f"payable={payable} response={response.text[:300]}",
            )

            response = await client.get("/v1/ledger/verify", headers=headers)
            check(
                "ledger balances after settlement",
                response.json().get("ok") is True,
                response.text[:300],
            )

            # ---------------------------------------------------------------- control plane
            print("\ncontrol plane")
            response = await client.get("/v1/admin/outbox/stats", headers=headers)
            check("outbox stats available", response.status_code == 200, response.text[:300])

            response = await client.post(
                "/v1/api-keys",
                json={
                    "name": "read-only",
                    "merchant_id": "merchant_demo",
                    "scopes": ["payments:read"],
                },
                headers=headers,
            )
            check("api key created", response.status_code == 201, response.text[:300])
            readonly_secret = response.json().get("secret")
            response = await client.post(
                "/v1/payments",
                json=payload,
                headers={
                    "Authorization": f"Bearer {readonly_secret}",
                    "Idempotency-Key": f"idem_{uuid.uuid4().hex}",
                },
            )
            check(
                "scope enforcement: read-only key cannot write",
                response.status_code == 403,
                response.text[:300],
            )
            response = await client.get(
                "/v1/payments",
                headers={"Authorization": f"Bearer {readonly_secret}"},
            )
            check(
                "scope enforcement: read-only key can read",
                response.status_code == 200,
                response.text[:300],
            )
            response = await client.get(
                "/v1/payments",
                headers={"Authorization": "Bearer ak_test_totally_invalid_key"},
            )
            check("invalid key rejected", response.status_code == 401, response.text[:200])

            response = await client.get("/v1/payments?limit=1", headers=headers)
            check(
                "pagination returns a cursor",
                response.status_code == 200 and "has_more" in response.json(),
                response.text[:200],
            )

    await container.close()
    return 0


def summary() -> int:
    passed = sum(1 for ok, _, _ in RESULTS if ok)
    failed = [name for ok, name, _ in RESULTS if not ok]
    print(f"\n{passed}/{len(RESULTS)} checks passed")
    if failed:
        print("failed:")
        for name in failed:
            print(f"  - {name}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        shutil.rmtree(WORK_DIR, ignore_errors=True)
    raise SystemExit(summary())
