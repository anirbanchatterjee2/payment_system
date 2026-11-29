"""Prometheus metrics.

Deliberately coarse-grained: enough to answer "is the platform healthy, and if not, is it
the provider, the database or our own workers?" without creating a cardinality explosion.
Never put a payment id, customer id or URL in a label -- those belong in logs.
"""

from __future__ import annotations

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from prometheus_client.core import REGISTRY

# --- HTTP ---------------------------------------------------------------------------
HTTP_REQUESTS = Counter(
    "payments_http_requests_total",
    "API requests handled.",
    ["method", "route", "status"],
    registry=REGISTRY,
)
HTTP_LATENCY = Histogram(
    "payments_http_request_duration_seconds",
    "API request latency.",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
    registry=REGISTRY,
)
HTTP_IN_FLIGHT = Gauge(
    "payments_http_requests_in_flight",
    "API requests currently being processed.",
    registry=REGISTRY,
)

# --- payments ------------------------------------------------------------------------
PAYMENTS_CREATED = Counter(
    "payments_created_total",
    "Payment intents created.",
    ["currency", "capture_method"],
    registry=REGISTRY,
)
PAYMENTS_STATUS = Counter(
    "payments_status_transitions_total",
    "Payment status transitions applied.",
    ["from_status", "to_status"],
    registry=REGISTRY,
)
PAYMENTS_REFUNDED = Counter(
    "payments_refunded_minor_total",
    "Total refunded amount in minor units.",
    ["currency"],
    registry=REGISTRY,
)
IDEMPOTENCY_REPLAYS = Counter(
    "payments_idempotency_replays_total",
    "Requests answered from an idempotency record.",
    ["scope", "outcome"],
    registry=REGISTRY,
)

# --- provider ------------------------------------------------------------------------
PROVIDER_CALLS = Counter(
    "payments_provider_calls_total",
    "Outbound calls to the payment service provider.",
    ["operation", "outcome"],
    registry=REGISTRY,
)
PROVIDER_LATENCY = Histogram(
    "payments_provider_call_duration_seconds",
    "Provider call latency.",
    ["operation"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
    registry=REGISTRY,
)
CIRCUIT_STATE = Gauge(
    "payments_circuit_breaker_state",
    "Circuit breaker state (0 closed, 1 open, 2 half-open).",
    ["breaker"],
    registry=REGISTRY,
)

# --- async pipeline --------------------------------------------------------------------
OUTBOX_PENDING = Gauge(
    "payments_outbox_pending",
    "Outbox events awaiting publication.",
    registry=REGISTRY,
)
OUTBOX_LAG = Gauge(
    "payments_outbox_lag_seconds",
    "Age of the oldest pending outbox event.",
    registry=REGISTRY,
)
OUTBOX_PUBLISHED = Counter(
    "payments_outbox_published_total",
    "Outbox events successfully published.",
    ["topic"],
    registry=REGISTRY,
)
OUTBOX_FAILURES = Counter(
    "payments_outbox_failures_total",
    "Outbox handler failures.",
    ["topic"],
    registry=REGISTRY,
)
STALE_PAYMENTS = Gauge(
    "payments_stale_processing",
    "Payments stuck in processing and awaiting a sweeper retry.",
    registry=REGISTRY,
)

# --- webhooks ---------------------------------------------------------------------------
WEBHOOK_DELIVERIES = Counter(
    "payments_webhook_deliveries_total",
    "Outbound merchant webhook delivery attempts.",
    ["outcome"],
    registry=REGISTRY,
)
WEBHOOK_LATENCY = Histogram(
    "payments_webhook_delivery_duration_seconds",
    "Outbound webhook delivery latency.",
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
    registry=REGISTRY,
)
WEBHOOK_DEAD_LETTER = Gauge(
    "payments_webhook_dead_letter",
    "Deliveries parked in the dead-letter state.",
    registry=REGISTRY,
)
INBOUND_PSP_EVENTS = Counter(
    "payments_psp_events_total",
    "Inbound PSP webhook events.",
    ["event_type", "disposition"],
    registry=REGISTRY,
)

# --- risk / auth ------------------------------------------------------------------------
RISK_DECISIONS = Counter(
    "payments_risk_decisions_total",
    "Risk engine decisions.",
    ["decision", "reason"],
    registry=REGISTRY,
)
AUTH_FAILURES = Counter(
    "payments_auth_failures_total",
    "Rejected authentication attempts.",
    ["reason"],
    registry=REGISTRY,
)

# --- db -----------------------------------------------------------------------------------
DB_ERRORS = Counter(
    "payments_db_errors_total",
    "Database errors surfaced to callers.",
    ["error"],
    registry=REGISTRY,
)
LEDGER_IMBALANCE = Counter(
    "payments_ledger_imbalance_total",
    "Invariant violations detected in the ledger (should always stay zero).",
    registry=REGISTRY,
)


def render() -> bytes:
    return generate_latest(REGISTRY)


def registry() -> CollectorRegistry:
    return REGISTRY


__all__ = [
    "AUTH_FAILURES",
    "CIRCUIT_STATE",
    "DB_ERRORS",
    "HTTP_IN_FLIGHT",
    "HTTP_LATENCY",
    "HTTP_REQUESTS",
    "IDEMPOTENCY_REPLAYS",
    "INBOUND_PSP_EVENTS",
    "LEDGER_IMBALANCE",
    "OUTBOX_FAILURES",
    "OUTBOX_LAG",
    "OUTBOX_PENDING",
    "OUTBOX_PUBLISHED",
    "PAYMENTS_CREATED",
    "PAYMENTS_REFUNDED",
    "PAYMENTS_STATUS",
    "PROVIDER_CALLS",
    "PROVIDER_LATENCY",
    "RISK_DECISIONS",
    "STALE_PAYMENTS",
    "WEBHOOK_DEAD_LETTER",
    "WEBHOOK_DELIVERIES",
    "WEBHOOK_LATENCY",
    "registry",
    "render",
]
