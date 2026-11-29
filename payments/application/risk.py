"""Risk engine.

A small, deterministic rules engine that runs *before* the processor is called. The point
is not to build a fraud model -- it is to have a cheap, auditable, tunable layer that:

* blocks obviously bad input (amounts above a per-currency ceiling, deny-listed buyers);
* throttles velocity (card-testing bots fire hundreds of tiny authorisations per minute);
* records **why** a decision was taken, on the payment itself, so support can answer
  "why was this declined?" without reading code.

Rules are evaluated in order and short-circuit on the first ``decline``. Velocity counters
live in the shared cache so the limit is global across replicas.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from payments.application.dto import CreatePaymentCommand, RiskContext
from payments.config import Settings
from payments.domain.enums import RiskDecision
from payments.infrastructure.cache.backend import CacheBackend
from payments.infrastructure.observability import metrics
from payments.logging import get_logger

logger = get_logger(__name__)


@dataclass(slots=True)
class RiskVerdict:
    decision: RiskDecision
    reasons: list[str] = field(default_factory=list)
    score: int = 0

    @property
    def declined(self) -> bool:
        return self.decision == RiskDecision.DECLINE

    def as_dict(self) -> dict[str, object]:
        return {"decision": self.decision.value, "reasons": self.reasons, "score": self.score}


class RiskEngine:
    def __init__(self, settings: Settings, cache: CacheBackend) -> None:
        self.settings = settings
        self.cache = cache

    async def evaluate(self, command: CreatePaymentCommand) -> RiskVerdict:
        if not self.settings.risk_enabled:
            return RiskVerdict(RiskDecision.APPROVE)

        reasons: list[str] = []
        decision = RiskDecision.APPROVE

        ceiling = self.settings.risk_max_amount_minor.get(command.currency.upper())
        if ceiling is not None and command.amount_minor > ceiling:
            reasons.append("amount_exceeds_limit")
            metrics.RISK_DECISIONS.labels(
                decision="decline", reason="amount_exceeds_limit"
            ).inc()
            return RiskVerdict(RiskDecision.DECLINE, reasons, score=100)

        if await self._is_deny_listed(command):
            reasons.append("blocked_customer")
            metrics.RISK_DECISIONS.labels(
                decision="decline", reason="blocked_customer"
            ).inc()
            return RiskVerdict(RiskDecision.DECLINE, reasons, score=100)

        velocity_reasons = await self._check_velocity(command)
        if velocity_reasons:
            reasons.extend(velocity_reasons)
            metrics.RISK_DECISIONS.labels(
                decision="decline", reason=velocity_reasons[0]
            ).inc()
            return RiskVerdict(RiskDecision.DECLINE, reasons, score=80)

        if await self._is_decline_prone(command):
            reasons.append("recent_declines")
            decision = RiskDecision.REVIEW
            metrics.RISK_DECISIONS.labels(decision="review", reason="recent_declines").inc()

        if not reasons:
            metrics.RISK_DECISIONS.labels(decision="approve", reason="none").inc()
        return RiskVerdict(decision, reasons, score=10)

    # ------------------------------------------------------------------ rules
    async def _is_deny_listed(self, command: CreatePaymentCommand) -> bool:
        if not command.customer_id:
            return False
        listed = await self.cache.get(f"risk:deny:{command.merchant_id}:{command.customer_id}")
        return listed is not None

    async def _check_velocity(self, command: CreatePaymentCommand) -> list[str]:
        window = self.settings.risk_velocity_window_seconds
        limit = self.settings.risk_velocity_limit
        subjects: list[tuple[str, str]] = []
        if command.customer_id:
            subjects.append(("customer", command.customer_id))
        if command.payment_method.token:
            subjects.append(("token", command.payment_method.token))

        for kind, subject in subjects:
            key = f"risk:velocity:{command.merchant_id}:{kind}:{subject}:{int(time.time() // window)}"
            count, _ttl = await self.cache.incr_with_ttl(key, window)
            if count > limit:
                return ["velocity_exceeded"]
        return []

    async def _is_decline_prone(self, command: CreatePaymentCommand) -> bool:
        window = self.settings.risk_velocity_window_seconds
        if not command.customer_id:
            return False
        key = (
            f"risk:declines:{command.merchant_id}:{command.customer_id}:"
            f"{int(time.time() // window)}"
        )
        count, _ttl = await self.cache.incr_with_ttl(key, window)
        return count > self.settings.risk_velocity_decline_rate_limit

    async def record_decline(self, command: CreatePaymentCommand) -> None:
        """Called when the *processor* declines, so decline-velocity feeds the rule above."""
        window = self.settings.risk_velocity_window_seconds
        if not command.customer_id:
            return
        key = (
            f"risk:declines:{command.merchant_id}:{command.customer_id}:"
            f"{int(time.time() // window)}"
        )
        await self.cache.incr_with_ttl(key, window)


def risk_context_from_headers(headers: object) -> RiskContext:
    """Extract best-effort client context from incoming request headers."""
    get = getattr(headers, "get", None)
    if get is None:  # pragma: no cover - defensive
        return RiskContext()
    return RiskContext(
        ip_address=get("x-forwarded-for", "").split(",")[0].strip() or get("x-real-ip"),
        email=get("x-client-email"),
        user_agent=get("user-agent"),
        country=get("x-client-country"),
        device_id=get("x-device-id"),
    )
