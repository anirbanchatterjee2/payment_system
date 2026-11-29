"""HTTP dependencies: authentication, rate limiting, transaction scope."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime

from fastapi import Depends, Header, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from payments.application.container import AppContainer, get_container
from payments.config import Settings, get_settings
from payments.domain.enums import ApiKeyScope
from payments.domain.exceptions import (
    AuthenticationError,
    PermissionDeniedError,
    RateLimitError,
)
from payments.infrastructure.db.models import ApiKey
from payments.infrastructure.db.uow import UnitOfWork
from payments.infrastructure.observability import metrics
from payments.infrastructure.security.api_keys import key_prefix_of, verify_key
from payments.logging import get_logger

logger = get_logger(__name__)

bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(slots=True)
class AuthContext:
    """The authenticated caller, carried through the request."""

    api_key: ApiKey
    merchant_id: str
    scopes: list[str] = field(default_factory=list)
    request_id: str | None = None

    def require(self, scope: ApiKeyScope | str) -> None:
        wanted = str(scope)
        if "admin" in self.scopes or wanted in self.scopes:
            return
        raise PermissionDeniedError(
            f"API key is missing the '{wanted}' scope",
            details={"required_scope": wanted, "granted_scopes": self.scopes},
        )

    @property
    def is_admin(self) -> bool:
        return "admin" in self.scopes


def get_settings_dep() -> Settings:
    return get_settings()


def get_container_dep() -> AppContainer:
    return get_container()


async def get_uow(
    container: AppContainer = Depends(get_container_dep),
) -> AsyncIterator[UnitOfWork]:
    """One unit of work (one transaction) per request.

    Routes commit explicitly; if a route raises, the context manager rolls back so no
    half-written state can leak into the database.
    """
    session = container.new_session()
    uow = container.uow(session)
    try:
        yield uow
        if not uow._committed:  # noqa: SLF001 - intentional read of commit state
            await uow.rollback()
    finally:
        await session.close()


async def authenticate(
    request: Request,
    uow: UnitOfWork = Depends(get_uow),
    container: AppContainer = Depends(get_container_dep),
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> AuthContext:
    settings = container.settings
    if credentials is None:
        metrics.AUTH_FAILURES.labels(reason="missing_credentials").inc()
        raise AuthenticationError(
            "expected 'Authorization: Bearer <api_key>'",
            code="missing_credentials",
        )

    raw_key = credentials.credentials.strip()
    candidates = await uow.api_keys.get_by_prefix(key_prefix_of(raw_key))
    api_key = verify_key(raw_key, candidates, settings)
    if api_key is None:
        metrics.AUTH_FAILURES.labels(reason="invalid_key").inc()
        logger.warning("api_key_rejected", request_id=request.state.request_id)
        raise AuthenticationError("the provided API key is not valid")

    await _maybe_touch(api_key, uow)
    return AuthContext(
        api_key=api_key,
        merchant_id=api_key.merchant_id,
        scopes=api_key.scope_values,
        request_id=getattr(request.state, "request_id", None),
    )


async def _maybe_touch(api_key: ApiKey, uow: UnitOfWork) -> None:
    """Record usage at most once a minute to avoid a write amplification storm."""
    now = datetime.now(UTC)
    last = api_key.last_used_at
    if last is None or (now - (last if last.tzinfo else last.replace(tzinfo=UTC))).total_seconds() > 60:
        api_key.last_used_at = now
        await uow.api_keys.touch_last_used(api_key.id)


async def rate_limit(
    request: Request,
    auth: AuthContext = Depends(authenticate),
    container: AppContainer = Depends(get_container_dep),
) -> AuthContext:
    settings = container.settings
    if not settings.rate_limit_enabled:
        return auth
    from payments.infrastructure.cache.backend import RateLimiter

    limiter = RateLimiter(container.cache, enabled=True)
    identity = f"key:{auth.api_key.id}"
    decision = await limiter.check(
        identity,
        limit=settings.rate_limit_per_minute,
        window_seconds=60,
    )
    if not decision.allowed:
        metrics.AUTH_FAILURES.labels(reason="rate_limited").inc()
        raise RateLimitError(
            "rate limit exceeded for this API key",
            details={"limit": decision.limit, "window_seconds": 60},
            headers={"Retry-After": str(decision.retry_after_seconds)},
        )
    return auth


def idempotency_key(
    request: Request,
    idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key"),
) -> str | None:
    return idempotency_key_header or request.headers.get("idempotency-key")


__all__ = [
    "AuthContext",
    "authenticate",
    "get_container_dep",
    "get_settings_dep",
    "get_uow",
    "idempotency_key",
    "rate_limit",
]
