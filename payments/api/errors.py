"""Error serialisation.

Every failure leaves the API in the same shape, with a machine-readable ``code`` clients
can branch on and a ``request_id`` they can quote to support. Internal exceptions never
leak their message or stack trace -- they are logged with the request id and returned as
an opaque ``internal_error``.
"""

from __future__ import annotations

import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.responses import Response

from payments.domain.exceptions import AppError
from payments.infrastructure.observability import metrics
from payments.logging import get_logger

logger = get_logger(__name__)


def error_body(
    *,
    error_type: str,
    code: str,
    message: str,
    request_id: str | None = None,
    param: str | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    error: dict[str, Any] = {"type": error_type, "code": code, "message": message}
    if param:
        error["param"] = param
    if details:
        error["details"] = details
    if request_id:
        error["request_id"] = request_id
    return {"error": error}


async def app_error_handler(request: Request, exc: AppError) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    if exc.status_code >= 500:
        logger.error(
            "request_failed",
            code=exc.code,
            status=exc.status_code,
            path=request.url.path,
            error=exc.message,
        )
    else:
        logger.info(
            "request_rejected",
            code=exc.code,
            status=exc.status_code,
            path=request.url.path,
            error=exc.message,
        )
    return JSONResponse(
        status_code=exc.status_code,
        content=error_body(
            error_type=exc.error_type,
            code=exc.code,
            message=exc.message,
            request_id=request_id,
            param=exc.param,
            details=exc.details or None,
        ),
        headers=exc.headers or None,
    )


async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    errors = exc.errors()
    first = errors[0] if errors else {}
    location = ".".join(str(part) for part in first.get("loc", ()) if part != "body")
    return JSONResponse(
        status_code=422,
        content=error_body(
            error_type="invalid_request_error",
            code="validation_error",
            message=_humanise(first) if first else "request body failed validation",
            request_id=request_id,
            param=location or None,
            details={"errors": [_slim(e) for e in errors[:10]]},
        ),
    )


async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    detail = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
    return JSONResponse(
        status_code=exc.status_code,
        content=error_body(
            error_type="invalid_request_error" if exc.status_code < 500 else "api_error",
            code=_code_for_status(exc.status_code),
            message=detail,
            request_id=request_id,
        ),
        headers=getattr(exc, "headers", None),
    )


async def unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    # Full detail goes to the log, never to the client.
    logger.exception(
        "unhandled_exception",
        path=request.url.path,
        method=request.method,
        error_type=type(exc).__name__,
    )
    metrics.DB_ERRORS.labels(error=type(exc).__name__).inc()
    return JSONResponse(
        status_code=500,
        content=error_body(
            error_type="api_error",
            code="internal_error",
            message="an unexpected error occurred; quote the request_id when contacting support",
            request_id=request_id,
        ),
    )


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Assigns a correlation id, enforces a body size limit and records RED metrics."""

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        from payments.context import bind_context, reset_context

        inbound = request.headers.get("x-request-id")
        request_id = inbound[:64] if inbound and inbound.isprintable() else f"req_{uuid.uuid4().hex}"
        request.state.request_id = request_id
        tokens = bind_context(request_id=request_id)

        content_length = request.headers.get("content-length")
        limit = int(getattr(request.app.state, "max_request_body_bytes", 1_048_576))
        if content_length and content_length.isdigit() and int(content_length) > limit:
            reset_context(tokens)
            return JSONResponse(
                status_code=413,
                content=error_body(
                    error_type="invalid_request_error",
                    code="request_too_large",
                    message=f"request body exceeds {limit} bytes",
                    request_id=request_id,
                ),
            )

        import time

        started = time.perf_counter()
        response: Response | None = None
        metrics.HTTP_IN_FLIGHT.inc()
        try:
            response = await call_next(request)
        finally:
            metrics.HTTP_IN_FLIGHT.dec()
            elapsed = time.perf_counter() - started
            route = request.scope.get("route")
            route_path = getattr(route, "path", None) or _collapse(request.url.path)
            metrics.HTTP_LATENCY.labels(method=request.method, route=route_path).observe(elapsed)
            metrics.HTTP_REQUESTS.labels(
                method=request.method,
                route=route_path,
                status=str(getattr(response, "status_code", 500)),
            ).inc()
            reset_context(tokens)

        response.headers["X-Request-ID"] = request_id
        response.headers["X-Response-Time-Ms"] = f"{elapsed * 1000:.1f}"
        return response


def _collapse(path: str) -> str:
    """Fallback route label that avoids unbounded metric cardinality."""
    return "/<id>" if path.count("/") > 4 else path


def _humanise(exc: dict[str, Any]) -> str:
    message = str(exc.get("msg", "invalid value"))
    location = ".".join(str(p) for p in exc.get("loc", ()) if p != "body")
    return f"{location}: {message}" if location else message


def _slim(exc: dict[str, Any]) -> dict[str, Any]:
    return {
        "loc": [str(p) for p in exc.get("loc", ())],
        "msg": str(exc.get("msg", "")),
        "type": str(exc.get("type", "")),
    }


def _code_for_status(status: int) -> str:
    return {
        400: "bad_request",
        401: "unauthenticated",
        403: "forbidden",
        404: "not_found",
        405: "method_not_allowed",
        409: "conflict",
        429: "rate_limit_exceeded",
        500: "internal_error",
        503: "service_unavailable",
    }.get(status, "error")


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(AppError, app_error_handler)
    app.add_exception_handler(RequestValidationError, validation_error_handler)
    app.add_exception_handler(HTTPException, http_exception_handler)
    app.add_exception_handler(Exception, unhandled_error_handler)
