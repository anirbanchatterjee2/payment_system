"""Provider port (hexagonal adapter boundary).

The application layer depends only on :class:`PaymentProvider`. Everything PSP-specific --
URLs, payload shapes, error codes, retry policy -- lives behind this interface, which is
what lets us run the same payment flow against a mock PSP locally and a real processor in
production, and what makes the whole flow testable without network access.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from payments.domain.enums import PspOutcome


@dataclass(slots=True)
class ProviderResult:
    outcome: PspOutcome
    provider_ref: str | None = None
    failure_reason: str | None = None
    failure_message: str | None = None
    #: Where to send the customer for 3-D Secure / next-action flows.
    action_url: str | None = None
    network_transaction_id: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def is_terminal(self) -> bool:
        return self.outcome in {
            PspOutcome.SUCCEEDED,
            PspOutcome.AUTHORIZED,
            PspOutcome.FAILED,
        }


@dataclass(slots=True)
class ProviderCharge:
    provider_ref: str
    amount_minor: int
    currency: str
    status: str
    created_at: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class AuthorizeRequest:
    payment_id: str
    amount_minor: int
    currency: str
    payment_method_token: str
    customer_id: str | None = None
    capture: bool = True
    description: str | None = None
    statement_descriptor: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class PaymentProvider(Protocol):
    name: str

    async def authorize(self, request: AuthorizeRequest, *, idempotency_key: str) -> ProviderResult: ...

    async def capture(
        self, provider_ref: str, *, amount_minor: int, currency: str, idempotency_key: str
    ) -> ProviderResult: ...

    async def cancel(self, provider_ref: str, *, idempotency_key: str) -> ProviderResult: ...

    async def refund(
        self,
        provider_ref: str,
        *,
        amount_minor: int,
        currency: str,
        idempotency_key: str,
        reason: str | None = None,
    ) -> ProviderResult: ...

    async def get_charge(self, provider_ref: str) -> ProviderCharge | None: ...

    async def list_charges(self, *, since_iso: str, limit: int = 100) -> list[ProviderCharge]: ...

    async def close(self) -> None: ...
