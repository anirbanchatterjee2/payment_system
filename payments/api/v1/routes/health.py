"""Health, readiness and metrics endpoints.

* ``/healthz``  -- liveness: the process is up. Restarting on failure.
* ``/readyz``   -- readiness: dependencies are usable *and* the async pipeline is keeping
                   up. Failing this removes the instance from the load balancer without
                   killing it, which is what stops a backlog from snowballing.
* ``/metrics``  -- Prometheus exposition.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Response
from fastapi.responses import JSONResponse

from payments.api.deps import get_container_dep
from payments.application.container import AppContainer
from payments.infrastructure.db.session import database_ping
from payments.infrastructure.observability import metrics as metrics_module
from payments.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(tags=["health"])

#: Beyond this lag we consider the instance not ready to receive new traffic.
MAX_OUTBOX_LAG_SECONDS = 120


@router.get("/healthz", include_in_schema=True)
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz", include_in_schema=True)
async def readyz(
    container: AppContainer = Depends(get_container_dep),
) -> Response:
    checks: dict[str, Any] = {}
    ready = True

    db_ok = await database_ping()
    checks["database"] = "ok" if db_ok else "unreachable"
    ready = ready and db_ok

    cache_ok = await container.cache.ping()
    checks["cache"] = "ok" if cache_ok else "unreachable"
    ready = ready and cache_ok

    if db_ok:
        try:
            async with container.new_session() as session:
                uow = container.uow(session)
                lag = await uow.outbox.pending_age_seconds()
                stats = await uow.outbox.stats()
            checks["outbox_oldest_pending_seconds"] = lag
            checks["outbox"] = stats
            if lag > MAX_OUTBOX_LAG_SECONDS:
                checks["outbox_status"] = "lagging"
                ready = False
            else:
                checks["outbox_status"] = "ok"
        except Exception as exc:  # pragma: no cover - defensive
            checks["outbox"] = f"error: {type(exc).__name__}"
            ready = False

    checks["status"] = "ready" if ready else "not_ready"
    return JSONResponse(status_code=200 if ready else 503, content={"status": checks["status"], "checks": checks})


@router.get("/metrics", include_in_schema=False)
async def prometheus_metrics() -> Response:
    return Response(
        content=metrics_module.render(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


@router.get("/", include_in_schema=False)
async def root() -> dict[str, Any]:
    return {
        "service": "payments",
        "api_version": "v1",
        "docs": "/docs",
        "health": "/healthz",
        "ready": "/readyz",
        "metrics": "/metrics",
    }
