"""Domain errors.

Every error raised inside the application is an :class:`AppError`. The API layer knows how
to serialise it into a stable, machine-readable error envelope, which keeps clients from
having to parse human readable sentences.
"""

from __future__ import annotations

from typing import Any


class AppError(Exception):
    """Base class for all errors that map to an API response."""

    status_code: int = 400
    error_type: str = "invalid_request_error"
    code: str = "invalid_request"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        param: str | None = None,
        details: dict[str, Any] | None = None,
        status_code: int | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code or self.code
        self.param = param
        self.details = details or {}
        self.status_code = status_code or self.status_code
        self.headers = headers or {}

    def to_payload(self, request_id: str | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "type": self.error_type,
            "code": self.code,
            "message": self.message,
        }
        if self.param:
            payload["param"] = self.param
        if self.details:
            payload["details"] = self.details
        if request_id:
            payload["request_id"] = request_id
        return payload


class MoneyError(AppError):
    status_code = 422
    code = "invalid_amount"


class ValidationError(AppError):
    status_code = 422
    code = "validation_error"


class NotFoundError(AppError):
    status_code = 404
    code = "resource_not_found"


class AuthenticationError(AppError):
    status_code = 401
    error_type = "authentication_error"
    code = "invalid_api_key"


class PermissionDeniedError(AppError):
    status_code = 403
    error_type = "permission_error"
    code = "insufficient_scope"


class RateLimitError(AppError):
    status_code = 429
    error_type = "rate_limit_error"
    code = "rate_limit_exceeded"


class IdempotencyError(AppError):
    status_code = 409
    error_type = "idempotency_error"
    code = "idempotency_conflict"


class ConflictError(AppError):
    status_code = 409
    code = "conflict"


class IllegalTransitionError(ConflictError):
    """Raised when a payment is asked to move to a state it cannot reach."""

    code = "illegal_state_transition"


class ProviderError(AppError):
    status_code = 502
    error_type = "provider_error"
    code = "provider_error"


class ProviderUnavailableError(ProviderError):
    status_code = 503
    code = "provider_unavailable"


class CircuitOpenError(ProviderUnavailableError):
    code = "circuit_open"


class RiskRejectedError(AppError):
    status_code = 402
    error_type = "risk_error"
    code = "risk_rejected"


class WebhookSignatureError(AppError):
    status_code = 400
    error_type = "webhook_error"
    code = "invalid_signature"


class ServiceUnavailableError(AppError):
    status_code = 503
    error_type = "service_unavailable"
    code = "service_unavailable"
