"""Outbox handler registry.

The outbox is a table, not a broker, so this registry is the "consumer topology": which
topic executes which code. Unknown topics are rejected loudly rather than silently
dropped -- a typo in a topic string must not become an event that vanishes.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from payments.application.container import AppContainer
from payments.application.payment_service import (
    DISPATCH_ACTION_AUTHORIZE,
    dispatch_payment_job,
)
from payments.application.refund_service import dispatch_refund_job
from payments.application.webhook_outbound import fanout_from_outbox
from payments.domain.events import (
    PUBLIC_EVENT_TYPES,
    TOPIC_PAYMENT_DISPATCH,
    TOPIC_REFUND_DISPATCH,
)
from payments.domain.exceptions import ValidationError
from payments.logging import get_logger

logger = get_logger(__name__)

Handler = Callable[[dict[str, Any], AppContainer], Awaitable[None]]


async def _handle_payment_dispatch(payload: dict[str, Any], container: AppContainer) -> None:
    payment_id = str(payload.get("payment_id", ""))
    action = str(payload.get("action", DISPATCH_ACTION_AUTHORIZE))
    if not payment_id:
        raise ValidationError("payment dispatch payload requires 'payment_id'")
    await dispatch_payment_job(container, payment_id, action)


async def _handle_refund_dispatch(payload: dict[str, Any], container: AppContainer) -> None:
    refund_id = str(payload.get("refund_id", ""))
    if not refund_id:
        raise ValidationError("refund dispatch payload requires 'refund_id'")
    await dispatch_refund_job(container, refund_id)


REGISTRY: dict[str, Handler] = {
    TOPIC_PAYMENT_DISPATCH: _handle_payment_dispatch,
    TOPIC_REFUND_DISPATCH: _handle_refund_dispatch,
}


def resolve(topic: str) -> Handler | None:
    if topic in REGISTRY:
        return REGISTRY[topic]
    if topic in PUBLIC_EVENT_TYPES:
        return fanout_from_outbox
    return None


async def handle(topic: str, payload: dict[str, Any], container: AppContainer) -> None:
    handler = resolve(topic)
    if handler is None:
        raise ValidationError(f"no handler registered for topic '{topic}'")
    await handler(payload, container)


__all__ = ["REGISTRY", "Handler", "handle", "resolve"]
