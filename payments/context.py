"""Request-scoped context propagation.

Correlation IDs and "which API key is calling" are set once per HTTP request (or per
outbox job) and merged into every log line by structlog. This is what makes "show me every
log line for ``pay_1a2b``" a one-second operation during an incident.
"""

from __future__ import annotations

from contextvars import ContextVar, Token
from typing import Any

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
api_key_id_var: ContextVar[str | None] = ContextVar("api_key_id", default=None)
merchant_id_var: ContextVar[str | None] = ContextVar("merchant_id", default=None)
resource_id_var: ContextVar[str | None] = ContextVar("resource_id", default=None)
job_id_var: ContextVar[str | None] = ContextVar("job_id", default=None)


def bind_context(
    *,
    request_id: str | None = None,
    api_key_id: str | None = None,
    merchant_id: str | None = None,
    resource_id: str | None = None,
    job_id: str | None = None,
) -> dict[str, Any]:
    """Bind the given values, returning a token map that :func:`reset_context` accepts."""
    tokens: dict[str, ContextVar[str | None],] = {}
    mapping = {
        "request_id": request_id_var,
        "api_key_id": api_key_id_var,
        "merchant_id": merchant_id_var,
        "resource_id": resource_id_var,
        "job_id": job_id_var,
    }
    for key, value in (("request_id", request_id), ("api_key_id", api_key_id),
                       ("merchant_id", merchant_id), ("resource_id", resource_id),
                       ("job_id", job_id)):
        if value is not None:
            tokens[key] = mapping[key].set(value)  # type: ignore[assignment]
    return tokens  # type: ignore[return-value]


def reset_context(tokens: dict[str, Token]) -> None:  # type: ignore[type-arg]
    mapping = {
        "request_id": request_id_var,
        "api_key_id": api_key_id_var,
        "merchant_id": merchant_id_var,
        "resource_id": resource_id_var,
        "job_id": job_id_var,
    }
    for key, token in tokens.items():
        mapping[key].reset(token)


def clear_context() -> None:
    for var in (request_id_var, api_key_id_var, merchant_id_var, resource_id_var, job_id_var):
        var.set(None)


def current_request_id() -> str | None:
    return request_id_var.get()


def context_dict() -> dict[str, str]:
    values = {
        "request_id": request_id_var.get(),
        "api_key_id": api_key_id_var.get(),
        "merchant_id": merchant_id_var.get(),
        "resource_id": resource_id_var.get(),
        "job_id": job_id_var.get(),
    }
    return {key: value for key, value in values.items() if value}
