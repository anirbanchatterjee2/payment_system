"""Application configuration.

Everything that varies between a laptop, CI and production is read from the environment
with the ``PAY_`` prefix. Secrets have deliberately insecure defaults that only work in
``development`` mode -- booting with ``PAY_ENVIRONMENT=production`` and a default secret
fails fast at startup instead of silently running with a known signing key.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["development", "staging", "production"]

#: Secrets that must be overridden before we will run outside development.
MUST_OVERRIDE = ("api_key_pepper", "webhook_signing_secret", "psp_webhook_secret")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="PAY_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # --- application -----------------------------------------------------------------
    app_name: str = "payments"
    environment: Environment = "development"
    debug: bool = False
    api_prefix: str = "/v1"
    log_level: str = "INFO"
    log_format: Literal["json", "console"] = "console"
    trust_proxy_headers: bool = False
    max_request_body_bytes: int = 1_048_576  # 1 MiB

    # --- persistence -----------------------------------------------------------------
    database_url: str = "sqlite+aiosqlite:///./payments.db"
    database_pool_size: int = 10
    database_max_overflow: int = 20
    database_echo: bool = False
    db_statement_timeout_ms: int = 5_000

    # --- cache / coordination ---------------------------------------------------------
    #: Leave empty to run with a process-local cache (single process dev mode only).
    redis_url: str = ""

    # --- security ---------------------------------------------------------------------
    api_key_pepper: str = "dev-only-api-key-pepper-change-me"
    webhook_signing_secret: str = "dev-only-webhook-signing-secret-change-me"
    psp_webhook_secret: str = "dev-only-psp-webhook-secret-change-me"
    webhook_tolerance_seconds: int = 300
    cors_origins: list[str] = Field(default_factory=list)

    # --- rate limiting ----------------------------------------------------------------
    rate_limit_enabled: bool = True
    rate_limit_per_minute: int = 600
    rate_limit_burst: int = 60

    # --- idempotency -------------------------------------------------------------------
    idempotency_retention_days: int = 30

    # --- provider (PSP) ----------------------------------------------------------------
    psp_base_url: str = "http://localhost:8090"
    psp_timeout_seconds: float = 8.0
    psp_max_retries: int = 3
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_recovery_seconds: float = 30.0
    circuit_breaker_enabled: bool = True

    # --- workers / outbox ---------------------------------------------------------------
    worker_enabled: bool = True
    outbox_poll_interval_seconds: float = 0.5
    outbox_batch_size: int = 50
    outbox_max_attempts: int = 12
    delivery_poll_interval_seconds: float = 0.5
    delivery_batch_size: int = 25
    delivery_max_attempts: int = 8
    stale_payment_seconds: int = 60
    sweeper_interval_seconds: float = 10.0
    worker_shutdown_grace_seconds: float = 15.0

    # --- risk engine --------------------------------------------------------------------
    risk_enabled: bool = True
    risk_max_amount_minor: dict[str, int] = Field(
        default_factory=lambda: {"USD": 5_000_000, "EUR": 5_000_000, "GBP": 4_000_000}
    )
    risk_velocity_limit: int = 10
    risk_velocity_window_seconds: int = 300
    risk_velocity_decline_rate_limit: int = 5

    # --- fees / economics ----------------------------------------------------------------
    #: Basis points (100 bps = 1%) charged by the platform on successful captures.
    platform_fee_bps: int = 290
    #: Flat fee in minor units charged on top of the percentage fee.
    platform_fee_fixed_minor: int = 30

    # --- reconciliation -------------------------------------------------------------------
    reconciliation_lookback_minutes: int = 15

    # --- misc -------------------------------------------------------------------------------
    idempotency_header: str = "Idempotency-Key"
    request_id_header: str = "X-Request-ID"

    # --- bootstrap behaviour -----------------------------------------------------------------
    #: Create tables on startup (dev/demo). Production should use Alembic and set this false.
    auto_create_schema: bool = True
    #: Seed a usable admin API key when the database has none (development only).
    seed_development_api_key: bool = True

    # ------------------------------------------------------------------ validators
    @field_validator("api_prefix")
    @classmethod
    def _strip_trailing_slash(cls, value: str) -> str:
        return value.rstrip("/") or "/v1"

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    @property
    def uses_postgres(self) -> bool:
        return self.database_url.startswith(("postgresql", "postgres", "postgresql+"))

    @property
    def uses_redis(self) -> bool:
        return bool(self.redis_url)

    def assert_secrets_are_safe(self) -> None:
        """Refuse to boot production with development secrets."""
        if not self.is_production:
            return
        bad = [name for name in MUST_OVERRIDE if "dev-only" in getattr(self, name)]
        if bad:
            raise RuntimeError(
                "Refusing to start in production with default secrets: " + ", ".join(bad)
            )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


def reset_settings_cache() -> None:
    """Used by tests that mutate environment variables."""
    get_settings.cache_clear()
