"""HTTP client for the payment service provider.

Retry policy (deliberately explicit rather than a library default):

* retry on connection errors, timeouts, ``429`` and ``5xx``;
* **never** retry other ``4xx`` -- a 400 will fail identically forever, and retrying a
  decline would double-charge;
* exponential backoff with **full jitter** (``random(0, min(cap, base * 2**attempt))``)
  which is what stops a fleet of workers from retrying in lockstep after an outage;
* the PSP idempotency key is identical on every attempt, so a retry after a response we
  never saw cannot create a second charge.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import time
from typing import Any

import httpx

from payments.config import Settings
from payments.domain.enums import PspOutcome
from payments.domain.exceptions import ProviderError, ProviderUnavailableError
from payments.infrastructure.cache.backend import CacheBackend
from payments.infrastructure.observability import metrics
from payments.infrastructure.providers.base import (
    AuthorizeRequest,
    PaymentProvider,
    ProviderCharge,
    ProviderResult,
)
from payments.infrastructure.providers.circuit_breaker import CircuitBreaker
from payments.logging import get_logger

logger = get_logger(__name__)

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}
MAX_BACKOFF_SECONDS = 8.0
BASE_BACKOFF_SECONDS = 0.25


def compute_backoff(attempt: int, *, base: float = BASE_BACKOFF_SECONDS, cap: float = MAX_BACKOFF_SECONDS) -> float:
    """Full jitter: ``random(0, min(cap, base * 2**attempt))``."""
    ceiling = min(cap, base * (2**attempt))
    return random.uniform(0, ceiling)


class MockPspClient(PaymentProvider):
    """Talks to the (mock) processor over HTTP.

    The client is intentionally transport-agnostic: swapping this class for a real
    Stripe/Adyen/Checkout adapter is a drop-in change as long as it implements
    :class:`PaymentProvider`.
    """

    name = "mock_psp"

    def __init__(
        self,
        settings: Settings,
        *,
        breaker: CircuitBreaker | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings = settings
        self.breaker = breaker
        self._client = httpx.AsyncClient(
            base_url=settings.psp_base_url.rstrip("/"),
            timeout=httpx.Timeout(settings.psp_timeout_seconds),
            transport=transport,
            headers={"User-Agent": "payments/1.0"},
        )

    # ------------------------------------------------------------------ plumbing
    async def _request(
        self,
        operation: str,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, str] = {"Idempotency-Key": idempotency_key} if idempotency_key else {}
        started = time.perf_counter()
        last_error: Exception | None = None

        for attempt in range(self.settings.psp_max_retries + 1):
            try:
                if self.breaker is not None:
                    await self.breaker.before_call()
                response = await self._client.request(
                    method, path, json=json_body, params=params, headers=headers
                )
            except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
                last_error = exc
                metrics.PROVIDER_CALLS.labels(operation=operation, outcome="transport_error").inc()
                if attempt >= self.settings.psp_max_retries:
                    break
                await asyncio.sleep(compute_backoff(attempt))
                continue

            elapsed = time.perf_counter() - started
            if response.status_code < 400:
                metrics.PROVIDER_LATENCY.labels(operation=operation).observe(elapsed)
                metrics.PROVIDER_CALLS.labels(operation=operation, outcome="ok").inc()
                if self.breaker is not None:
                    await self.breaker.record_success()
                return response.json() if response.content else {}

            if response.status_code in RETRYABLE_STATUS and attempt < self.settings.psp_max_retries:
                metrics.PROVIDER_CALLS.labels(
                    operation=operation, outcome=f"retry_{response.status_code}"
                ).inc()
                retry_after = response.headers.get("Retry-After")
                delay = compute_backoff(attempt)
                if retry_after:
                    with contextlib.suppress(ValueError):
                        delay = max(delay, float(retry_after))
                await asyncio.sleep(delay)
                last_error = ProviderError(
                    f"provider returned {response.status_code}",
                    details={"operation": operation, "body": _safe_body(response)},
                )
                continue

            if self.breaker is not None:
                await self.breaker.record_failure()
            metrics.PROVIDER_CALLS.labels(
                operation=operation, outcome=f"http_{response.status_code}"
            ).inc()
            raise ProviderError(
                f"provider rejected {operation} with status {response.status_code}",
                status_code=502,
                details={"operation": operation, "body": _safe_body(response)},
            )

        if self.breaker is not None:
            await self.breaker.record_failure()
        metrics.PROVIDER_LATENCY.labels(operation=operation).observe(
            time.perf_counter() - started
        )
        raise ProviderUnavailableError(
            f"provider {operation} failed after {self.settings.psp_max_retries + 1} attempts",
            details={"operation": operation, "error": str(last_error)[:300]},
        )

    # ------------------------------------------------------------------ operations
    async def authorize(self, request: AuthorizeRequest, *, idempotency_key: str) -> ProviderResult:
        body = {
            "amount_minor": request.amount_minor,
            "currency": request.currency,
            "payment_method_token": request.payment_method_token,
            "customer_id": request.customer_id,
            "capture": request.capture,
            "description": request.description,
            "statement_descriptor": request.statement_descriptor,
            "metadata": {**request.metadata, "payment_id": request.payment_id},
        }
        payload = await self._request(
            "authorize",
            "POST",
            "/v1/charges",
            json_body=body,
            idempotency_key=idempotency_key,
        )
        return _to_result(payload, fallback_outcome=PspOutcome.PROCESSING)

    async def capture(
        self, provider_ref: str, *, amount_minor: int, currency: str, idempotency_key: str
    ) -> ProviderResult:
        payload = await self._request(
            "capture",
            "POST",
            f"/v1/charges/{provider_ref}/capture",
            json_body={"amount_minor": amount_minor, "currency": currency},
            idempotency_key=idempotency_key,
        )
        return _to_result(payload, fallback_outcome=PspOutcome.PROCESSING)

    async def cancel(self, provider_ref: str, *, idempotency_key: str) -> ProviderResult:
        payload = await self._request(
            "cancel",
            "POST",
            f"/v1/charges/{provider_ref}/cancel",
            json_body={},
            idempotency_key=idempotency_key,
        )
        return _to_result(payload, fallback_outcome=PspOutcome.PROCESSING)

    async def refund(
        self,
        provider_ref: str,
        *,
        amount_minor: int,
        currency: str,
        idempotency_key: str,
        reason: str | None = None,
    ) -> ProviderResult:
        payload = await self._request(
            "refund",
            "POST",
            f"/v1/charges/{provider_ref}/refunds",
            json_body={"amount_minor": amount_minor, "currency": currency, "reason": reason},
            idempotency_key=idempotency_key,
        )
        return _to_result(payload, fallback_outcome=PspOutcome.PROCESSING)

    async def get_charge(self, provider_ref: str) -> ProviderCharge | None:
        try:
            payload = await self._request(
                "get_charge", "GET", f"/v1/charges/{provider_ref}"
            )
        except ProviderError as exc:
            if exc.status_code == 404:
                return None
            raise
        return _to_charge(payload)

    async def list_charges(self, *, since_iso: str, limit: int = 100) -> list[ProviderCharge]:
        payload = await self._request(
            "list_charges",
            "GET",
            "/v1/charges",
            params={"created_after": since_iso, "limit": limit},
        )
        items = payload.get("data", []) if isinstance(payload, dict) else []
        return [_to_charge(item) for item in items]

    async def close(self) -> None:
        await self._client.aclose()


def _safe_body(response: httpx.Response) -> dict[str, Any]:
    try:
        data = response.json()
        return data if isinstance(data, dict) else {"raw": str(data)[:500]}
    except Exception:
        return {"raw": response.text[:500]}


def _to_result(payload: dict[str, Any], *, fallback_outcome: PspOutcome) -> ProviderResult:
    status = str(payload.get("status", "")).lower()
    outcome = {
        "succeeded": PspOutcome.SUCCEEDED,
        "captured": PspOutcome.SUCCEEDED,
        "authorized": PspOutcome.AUTHORIZED,
        "requires_action": PspOutcome.REQUIRES_ACTION,
        "processing": PspOutcome.PROCESSING,
        "pending": PspOutcome.PROCESSING,
        "failed": PspOutcome.FAILED,
        "declined": PspOutcome.FAILED,
    }.get(status, fallback_outcome)
    failure = payload.get("failure") or {}
    return ProviderResult(
        outcome=outcome,
        provider_ref=payload.get("id") or payload.get("charge_id"),
        failure_reason=failure.get("reason") or payload.get("failure_reason"),
        failure_message=failure.get("message") or payload.get("failure_message"),
        action_url=payload.get("action_url"),
        network_transaction_id=payload.get("network_transaction_id"),
        raw=payload,
    )


def _to_charge(payload: dict[str, Any]) -> ProviderCharge:
    return ProviderCharge(
        provider_ref=str(payload.get("id", "")),
        amount_minor=int(payload.get("amount_minor", 0)),
        currency=str(payload.get("currency", "")).upper(),
        status=str(payload.get("status", "")).lower(),
        created_at=payload.get("created_at"),
        metadata=payload.get("metadata") or {},
    )


def build_provider(settings: Settings, cache: CacheBackend) -> PaymentProvider:
    from payments.infrastructure.providers.circuit_breaker import build_provider_breaker

    breaker = build_provider_breaker(cache, settings)
    return MockPspClient(settings, breaker=breaker)


__all__ = ["MockPspClient", "build_provider", "compute_backoff"]
