"""Engine / session management.

One engine per process, created lazily. The engine owns the connection pool; sessions are
short lived (one per request or one per unit of work) and are always closed, which is what
keeps pool exhaustion from becoming a production incident.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from payments.config import Settings, get_settings

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def _connect_args(url: str) -> dict[str, Any]:
    if url.startswith("sqlite"):
        # Required for aiosqlite: the driver hands work to another thread.
        return {"check_same_thread": False, "timeout": 30}
    return {}


def configure_engine(settings: Settings | None = None) -> AsyncEngine:
    global _engine, _session_factory
    settings = settings or get_settings()

    kwargs: dict[str, Any] = {
        "echo": settings.database_echo,
        "connect_args": _connect_args(settings.database_url),
        "pool_pre_ping": True,
    }
    if settings.uses_postgres:
        kwargs["pool_size"] = settings.database_pool_size
        kwargs["max_overflow"] = settings.database_max_overflow
        kwargs["pool_recycle"] = 1800
        kwargs["pool_use_lifo"] = True

    engine = create_async_engine(settings.database_url, **kwargs)

    if settings.uses_postgres:
        @event.listens_for(engine.sync_engine, "connect")
        def _set_timeouts(dbapi_connection, _record):  # type: ignore[no-untyped-def]
            """Fail fast instead of piling up on a locked row during an incident."""
            cursor = dbapi_connection.cursor()
            cursor.execute(
                f"SET statement_timeout = {int(settings.db_statement_timeout_ms)}"
            )
            cursor.execute("SET lock_timeout = 10000")
            cursor.close()

    _engine = engine
    _session_factory = async_sessionmaker(
        engine,
        expire_on_commit=False,
        class_=AsyncSession,
        autoflush=False,
    )
    return engine


def get_engine() -> AsyncEngine:
    if _engine is None:
        configure_engine()
    assert _engine is not None
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    if _session_factory is None:
        configure_engine()
    assert _session_factory is not None
    return _session_factory


async def dispose_engine() -> None:
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _session_factory = None


async def get_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency: one session per request, always released."""
    session = get_session_factory()()
    try:
        yield session
    finally:
        await session.close()


async def database_ping() -> bool:
    try:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception:  # pragma: no cover - defensive
        return False


__all__ = [
    "AsyncEngine",
    "AsyncSession",
    "configure_engine",
    "database_ping",
    "dispose_engine",
    "get_engine",
    "get_session",
    "get_session_factory",
]
