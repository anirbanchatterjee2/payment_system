"""Circuit breaker.

A payment platform cannot afford to keep hammering a processor that is already down: the
timeouts pile up, threads/workers get pinned, and the outage spreads to unrelated
payments. The breaker turns "slowly failing calls" into "fail fast with a typed error"
and gives the provider room to recover.

Three states, all persisted in the shared cache so every replica agrees:

* ``closed``     -- normal operation; failures are counted in a sliding window;
* ``open``       -- threshold breached; calls are rejected immediately for
                    ``recovery_seconds``;
* ``half_open``  -- recovery window elapsed; a single probe is admitted. Success closes
                    the breaker, failure re-opens it.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable
from typing import TypeVar

from payments.config import Settings
from payments.domain.enums import CircuitState
from payments.domain.exceptions import CircuitOpenError
from payments.infrastructure.cache.backend import CacheBackend
from payments.logging import get_logger

logger = get_logger(__name__)

T = TypeVar("T")


class CircuitBreaker:
    def __init__(
        self,
        cache: CacheBackend,
        name: str,
        *,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        probe_timeout_seconds: float = 10.0,
        enabled: bool = True,
    ) -> None:
        self.cache = cache
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self.probe_timeout_seconds = probe_timeout_seconds
        self.enabled = enabled

    @property
    def _failures_key(self) -> str:
        return f"cb:{self.name}:failures"

    @property
    def _opened_key(self) -> str:
        return f"cb:{self.name}:opened_at"

    @property
    def _probe_key(self) -> str:
        return f"cb:{self.name}:probe"

    async def state(self) -> CircuitState:
        if not self.enabled:
            return CircuitState.CLOSED
        opened_at = await self.cache.get(self._opened_key)
        if opened_at is None:
            return CircuitState.CLOSED
        age = time.time() - float(opened_at)
        if age < self.recovery_seconds:
            return CircuitState.OPEN
        return CircuitState.HALF_OPEN

    async def before_call(self) -> None:
        """Raise :class:`CircuitOpenError` when the breaker must not admit the call."""
        state = await self.state()
        if state == CircuitState.OPEN:
            raise CircuitOpenError(
                f"circuit '{self.name}' is open",
                details={"breaker": self.name, "state": state.value},
            )
        if state == CircuitState.HALF_OPEN:
            # Only one probe in flight; everyone else keeps failing fast.
            admitted = await self.cache.set_nx(
                self._probe_key, uuid.uuid4().hex, int(self.probe_timeout_seconds)
            )
            if not admitted:
                raise CircuitOpenError(
                    f"circuit '{self.name}' is half-open; probe already in flight",
                    details={"breaker": self.name, "state": state.value},
                )

    async def record_success(self) -> None:
        if not self.enabled:
            return
        await self.cache.delete(self._failures_key, self._probe_key, self._opened_key)

    async def record_failure(self) -> CircuitState:
        if not self.enabled:
            return CircuitState.CLOSED
        count, _ttl = await self.cache.incr_with_ttl(
            self._failures_key, int(self.recovery_seconds * 2)
        )
        if count >= self.failure_threshold:
            await self.cache.set(
                self._opened_key, str(time.time()), ttl=int(self.recovery_seconds) + 60
            )
            await self.cache.delete(self._probe_key)
            logger.warning(
                "circuit_opened",
                breaker=self.name,
                failures=count,
                threshold=self.failure_threshold,
            )
            return CircuitState.OPEN
        return await self.state()

    async def call(self, func: Callable[[], Awaitable[T]]) -> T:
        """Run ``func`` through the breaker, recording success/failure."""
        await self.before_call()
        try:
            result = await func()
        except CircuitOpenError:
            raise
        except Exception:
            await self.record_failure()
            raise
        await self.record_success()
        return result

    async def reset(self) -> None:
        await self.cache.delete(self._failures_key, self._opened_key, self._probe_key)


def build_provider_breaker(cache: CacheBackend, settings: Settings) -> CircuitBreaker:
    return CircuitBreaker(
        cache,
        "psp",
        failure_threshold=settings.circuit_breaker_failure_threshold,
        recovery_seconds=settings.circuit_breaker_recovery_seconds,
        enabled=settings.circuit_breaker_enabled,
    )
