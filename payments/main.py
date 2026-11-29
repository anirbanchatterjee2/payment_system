"""ASGI application factory.

Wiring order matters and is deliberate:

1. logging first, so everything after it can be observed;
2. settings + safety checks (production refuses to boot with development secrets);
3. engine / cache / container;
4. middleware (correlation id, body limit, metrics) and error handlers;
5. routers.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from payments.api.errors import RequestContextMiddleware, install_error_handlers
from payments.api.v1.router import api_router
from payments.api.v1.routes import health
from payments.application.container import (
    AppContainer,
    build_container,
    dispose_container,
    set_container,
)
from payments.config import Settings, get_settings
from payments.domain.enums import ApiKeyScope
from payments.infrastructure.cache.backend import configure_cache, dispose_cache
from payments.infrastructure.db.models import ApiKey, Base
from payments.infrastructure.db.session import (
    configure_engine,
    dispose_engine,
    get_session_factory,
)
from payments.logging import configure_logging, get_logger

logger = get_logger(__name__)

DESCRIPTION = """
A payment orchestration service exposing a versioned REST API.

Core guarantees:

* **Idempotent writes** -- every mutating endpoint honours `Idempotency-Key`.
* **Exactly-once effects, at-least-once delivery** -- a transactional outbox, idempotent
  consumers and HMAC-signed webhooks in both directions.
* **Double-entry ledger** -- every capture, refund and settlement posts balanced entries;
  `/v1/ledger/verify` proves the book nets to zero.
* **Observable** -- structured logs with request correlation ids, Prometheus metrics,
  liveness and readiness probes.
""".strip()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings)
    settings.assert_secrets_are_safe()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_engine(settings)
        configure_cache(settings)
        container = build_container(settings)
        set_container(container)
        app.state.container = container
        app.state.max_request_body_bytes = settings.max_request_body_bytes

        if settings.auto_create_schema:
            await _create_schema()
        if settings.seed_development_api_key:
            await _seed_dev_api_key(container, settings)

        logger.info(
            "application_started",
            environment=settings.environment,
            database=_redact_url(settings.database_url),
            redis_configured=settings.uses_redis,
            auto_create_schema=settings.auto_create_schema,
        )
        try:
            yield
        finally:
            logger.info("application_stopping")
            await dispose_container()
            set_container(None)
            await dispose_cache()
            await dispose_engine()

    app = FastAPI(
        title="Payments API",
        version="1.0.0",
        description=DESCRIPTION,
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
            expose_headers=["X-Request-ID", "Idempotency-Replayed", "X-Response-Time-Ms"],
        )

    # Added last so it ends up outermost: every response gets a correlation id.
    app.add_middleware(RequestContextMiddleware)
    install_error_handlers(app)

    app.include_router(health.router)
    app.include_router(api_router, prefix=settings.api_prefix)

    return app


async def _create_schema() -> None:
    """Create tables when migrations are not in play (dev / single-node demos).

    Production deployments set ``PAY_AUTO_CREATE_SCHEMA=false`` and manage the schema
    with Alembic (``alembic upgrade head``) so that changes are reviewed and reversible.
    """
    from payments.infrastructure.db.session import get_engine

    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def _seed_dev_api_key(container: AppContainer, settings: Settings) -> None:
    """Give a fresh development database a usable key so the quickstart is one command."""
    factory = get_session_factory()
    async with factory() as session:
        from sqlalchemy import func, select

        count = int((await session.execute(select(func.count()).select_from(ApiKey))).scalar_one())
        if count:
            return
        from payments.infrastructure.security.api_keys import create_api_key

        raw_key, record = create_api_key(
            merchant_id="merchant_demo",
            name="development key (auto-seeded)",
            settings=settings,
            scopes=[
                ApiKeyScope.ADMIN,
                ApiKeyScope.PAYMENTS_READ,
                ApiKeyScope.PAYMENTS_WRITE,
                ApiKeyScope.REFUNDS_WRITE,
                ApiKeyScope.LEDGER_READ,
            ],
        )
        session.add(record)
        await session.commit()

    # Printed once, at boot, in development only.
    logger.info(
        "development_api_key_seeded",
        merchant_id=record.merchant_id,
        key_id=record.id,
        api_key=raw_key,
        hint="set PAY_SEED_DEVELOPMENT_API_KEY=false to disable",
    )


def _redact_url(url: str) -> str:
    if "@" in url:
        return url.split("@")[-1]
    return url


def run() -> None:  # pragma: no cover - entry point
    import os

    import uvicorn

    uvicorn.run(
        "payments.main:create_app",
        factory=True,
        host=os.environ.get("PAY_HOST", "0.0.0.0"),
        port=int(os.environ.get("PAY_PORT", "8000")),
        reload=bool(os.environ.get("PAY_RELOAD")),
        log_config=None,  # structlog owns formatting
        proxy_headers=True,
    )


__all__ = ["create_app", "run"]


# Keeps `asyncio` import meaningful for `python -m payments.main`.
async def _self_check() -> None:  # pragma: no cover
    app = create_app()
    assert app.title == "Payments API"
    await asyncio.sleep(0)


if __name__ == "__main__":  # pragma: no cover
    run()
