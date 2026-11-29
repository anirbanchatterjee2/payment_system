"""Payment state machine.

All status changes go through :func:`assert_transition`. Keeping transitions in one table
instead of sprinkling ``if status == ...`` across services is what makes it impossible for
a refund to resurrect a cancelled payment or for a webhook to flip a settled payment back
to ``processing``.

Invariant: a transition may only move *forward*. ``terminal`` states (``failed``,
``canceled``) are absorbing, while ``succeeded`` may still move to the refund states.
"""

from __future__ import annotations

from payments.domain.enums import PaymentStatus, RefundStatus
from payments.domain.exceptions import IllegalTransitionError

# The authoritative transition table.
ALLOWED_TRANSITIONS: dict[PaymentStatus, frozenset[PaymentStatus]] = {
    PaymentStatus.PROCESSING: frozenset(
        {
            PaymentStatus.REQUIRES_ACTION,
            PaymentStatus.AUTHORIZED,
            PaymentStatus.SUCCEEDED,
            PaymentStatus.FAILED,
            PaymentStatus.CANCELED,
        }
    ),
    PaymentStatus.REQUIRES_ACTION: frozenset(
        {
            PaymentStatus.PROCESSING,
            PaymentStatus.AUTHORIZED,
            PaymentStatus.SUCCEEDED,
            PaymentStatus.FAILED,
            PaymentStatus.CANCELED,
        }
    ),
    PaymentStatus.AUTHORIZED: frozenset(
        {
            PaymentStatus.SUCCEEDED,  # capture
            PaymentStatus.FAILED,  # authorization voided / hard decline
            PaymentStatus.CANCELED,  # merchant void
        }
    ),
    PaymentStatus.SUCCEEDED: frozenset(
        {
            PaymentStatus.PARTIALLY_REFUNDED,
            PaymentStatus.REFUNDED,
        }
    ),
    PaymentStatus.PARTIALLY_REFUNDED: frozenset(
        {
            PaymentStatus.PARTIALLY_REFUNDED,
            PaymentStatus.REFUNDED,
        }
    ),
    PaymentStatus.REFUNDED: frozenset(),
    PaymentStatus.FAILED: frozenset(),
    PaymentStatus.CANCELED: frozenset(),
}

# States from which money may be moved out again (refunds, captures).
CAPTURABLE = frozenset({PaymentStatus.AUTHORIZED})
REFUNDABLE = frozenset({PaymentStatus.SUCCEEDED, PaymentStatus.PARTIALLY_REFUNDED})

# Actions that are allowed from each state, used for API guards and for building
# HATEOAS-ish "available actions" links.
ACTION_GUARDS = {
    "capture": CAPTURABLE,
    "cancel": frozenset({PaymentStatus.PROCESSING, PaymentStatus.REQUIRES_ACTION, PaymentStatus.AUTHORIZED}),
    "refund": REFUNDABLE,
}

# Allowed transitions for refunds.
ALLOWED_REFUND_TRANSITIONS: dict[RefundStatus, frozenset[RefundStatus]] = {
    RefundStatus.PENDING: frozenset(
        {RefundStatus.SUCCEEDED, RefundStatus.FAILED}
    ),
    RefundStatus.SUCCEEDED: frozenset(),
    RefundStatus.FAILED: frozenset(),
}


def can_transition(current: PaymentStatus, target: PaymentStatus) -> bool:
    if current == target:
        return False
    return target in ALLOWED_TRANSITIONS.get(current, frozenset())


def assert_transition(current: PaymentStatus, target: PaymentStatus) -> None:
    """Raise :class:`IllegalTransitionError` unless ``current -> target`` is legal."""
    if current == target:
        raise IllegalTransitionError(
            f"payment is already in status '{current.value}'",
            details={"current_status": current.value, "target_status": target.value},
        )
    if not can_transition(current, target):
        raise IllegalTransitionError(
            f"cannot transition payment from '{current.value}' to '{target.value}'",
            details={"current_status": current.value, "target_status": target.value},
        )


def assert_refund_transition(current: RefundStatus, target: RefundStatus) -> None:
    if current == target:
        raise IllegalTransitionError(
            f"refund is already in status '{current.value}'",
            details={"current_status": current.value, "target_status": target.value},
        )
    if target not in ALLOWED_REFUND_TRANSITIONS.get(current, frozenset()):
        raise IllegalTransitionError(
            f"cannot transition refund from '{current.value}' to '{target.value}'",
            details={"current_status": current.value, "target_status": target.value},
        )


def can_perform(payment: PaymentStatus, action: str) -> bool:
    allowed = ACTION_GUARDS.get(action)
    return bool(allowed and payment in allowed)


def available_actions(payment: PaymentStatus) -> list[str]:
    return [action for action, guard in ACTION_GUARDS.items() if payment in guard]


def assert_can_perform(payment: PaymentStatus, action: str) -> None:
    if not can_perform(payment, action):
        raise IllegalTransitionError(
            f"action '{action}' is not allowed for payment in status '{payment.value}'",
            code="action_not_allowed",
            details={
                "current_status": payment.value,
                "action": action,
                "allowed_from": sorted(s.value for s in ACTION_GUARDS.get(action, set())),
            },
        )
