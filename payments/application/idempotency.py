"""Idempotency.

Guarantee: *one* logical operation per ``(merchant, scope, key)``. Retries -- whether from
a flaky network, a client double-click or an at-least-once queue -- must never create a
second payment or a second refund.

How it is enforced
------------------
The idempotency record is inserted **inside the same database transaction** as the business
write, inside a savepoint:

1. ``INSERT`` the record. If it succeeds we own the operation.
2. If the insert violates the unique constraint, another request already committed: read
   their record. A different request body under the same key is a client bug (``409``),
   an identical body replays the stored response with ``Idempotency-Replayed: true``.
3. Because the record and the payment share a transaction, a failed request leaves *no*
   record behind -- the retry starts cleanly instead of hitting a stuck ``in_progress``
   row. That is the property most idempotency implementations get wrong.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from sqlalchemy.exc import IntegrityError

from payments.application.dto import IdempotencyResult
from payments.config import Settings
from payments.domain.enums import IdempotencyScope
from payments.domain.exceptions import IdempotencyError
from payments.infrastructure.db.models import IdempotencyKey, utcnow
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics

Operation = Callable[[], Awaitable[tuple[int, dict[str, Any]]]]


def canonical_hash(method: str, path: str, body: Any) -> str:
    """Stable hash of the request so a reused key with a different body is detectable."""
    payload = json.dumps(
        {"method": method.upper(), "path": path, "body": body},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode()).hexdigest()


class IdempotencyService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def validate_key(self, key: str | None, *, required: bool = True) -> str | None:
        if key is None or key == "":
            if required:
                raise IdempotencyError(
                    "Idempotency-Key header is required for this operation",
                    code="idempotency_key_required",
                    param="Idempotency-Key",
                    status_code=400,
                )
            return None
        if len(key) > 128:
            raise IdempotencyError(
                "Idempotency-Key must be 128 characters or fewer",
                code="idempotency_key_invalid",
                param="Idempotency-Key",
            )
        return key

    async def execute(
        self,
        uow: UnitOfWork,
        *,
        merchant_id: str,
        scope: IdempotencyScope | str,
        key: str | None,
        method: str,
        path: str,
        body: Any,
        operation: Operation,
    ) -> IdempotencyResult:
        if key is None:
            # No key supplied: the caller opted out (allowed only for read-only retries).
            status, payload = await operation()
            return IdempotencyResult(status, payload, replayed=False)

        scope_value = str(scope)
        request_hash = canonical_hash(method, path, body)
        record = IdempotencyKey(
            id=f"idem_{hashlib.sha256(f'{merchant_id}:{scope_value}:{key}'.encode()).hexdigest()[:24]}",
            merchant_id=merchant_id,
            scope=scope_value,
            key=key,
            request_hash=request_hash,
            status="in_progress",
            expires_at=utcnow() + timedelta(days=self.settings.idempotency_retention_days),
        )

        try:
            async with uow.begin_nested():
                uow.session.add(record)
                await uow.session.flush()
        except IntegrityError:
            return await self._replay(
                uow,
                merchant_id=merchant_id,
                scope=scope_value,
                key=key,
                request_hash=request_hash,
            )

        status, payload = await operation()
        record.status = "completed"
        record.response_status = status
        record.response_body = payload
        record.resource_id = str(payload.get("id") or payload.get("resource_id") or "") or None
        record.completed_at = utcnow()
        metrics.IDEMPOTENCY_REPLAYS.labels(scope=scope_value, outcome="created").inc()
        return IdempotencyResult(status, payload, replayed=False, resource_id=record.resource_id)

    async def _replay(
        self,
        uow: UnitOfWork,
        *,
        merchant_id: str,
        scope: str,
        key: str,
        request_hash: str,
    ) -> IdempotencyResult:
        existing = await uow.idempotency.get(merchant_id, scope, key)
        if existing is None:
            # The winner rolled back between our failed insert and this read.
            raise IdempotencyError(
                "could not resolve idempotency key; please retry",
                code="idempotency_conflict",
                status_code=409,
            )
        if existing.request_hash != request_hash:
            raise IdempotencyError(
                "Idempotency-Key was already used with a different request payload",
                code="idempotency_key_reuse",
                status_code=422,
                param="Idempotency-Key",
            )
        if existing.status != "completed" or existing.response_body is None:
            raise IdempotencyError(
                "a request with this Idempotency-Key is still in progress",
                code="idempotency_in_progress",
                status_code=409,
            )
        metrics.IDEMPOTENCY_REPLAYS.labels(scope=scope, outcome="replayed").inc()
        return IdempotencyResult(
            int(existing.response_status or 200),
            dict(existing.response_body),
            replayed=True,
            resource_id=existing.resource_id,
        )
