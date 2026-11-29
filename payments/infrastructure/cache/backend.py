"""Cache / coordination backends.

Two implementations, one interface:

* :class:`RedisCache` -- the real thing: shared by every replica, so rate limits, circuit
  breakers and payment velocity counters are *global*, not per-process;
* :class:`MemoryCache` -- a process-local fallback used when ``PAY_REDIS_URL`` is empty
  (laptop development and unit tests). It is explicitly **not** a clustered store; the
  config layer warns when it is used outside development.

All values are stored as strings so behaviour is identical between the two.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Protocol

from payments.config import Settings
from payments.logging import get_logger

logger = get_logger(__name__)


class CacheBackend(Protocol):
    async def get(self, key: str) -> str | None: ...

    async def set(self, key: str, value: str, *, ttl: int | None = None) -> None: ...

    async def delete(self, *keys: str) -> None: ...

    async def incr_with_ttl(self, key: str, ttl: int) -> tuple[int, int]:
        """Atomically increment, returning ``(count, ttl_seconds_remaining)``."""
        ...

    async def set_nx(self, key: str, value: str, ttl: int) -> bool: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...


@dataclass
class RateLimitDecision:
    allowed: bool
    limit: int
    remaining: int
    reset_after_seconds: int
    retry_after_seconds: int


class MemoryCache:
    """TTL-aware dict guarded by a single lock.

    Good enough for one process; never use it to coordinate between processes.
    """

    def __init__(self) -> None:
        self._values: dict[str, str] = {}
        self._expiry: dict[str, float] = {}
        self._lock = asyncio.Lock()

    def _expired(self, key: str) -> bool:
        expiry = self._expiry.get(key)
        if expiry is None:
            return False
        if expiry <= time.monotonic():
            self._values.pop(key, None)
            self._expiry.pop(key, None)
            return True
        return False

    async def get(self, key: str) -> str | None:
        async with self._lock:
            if self._expired(key):
                return None
            return self._values.get(key)

    async def set(self, key: str, value: str, *, ttl: int | None = None) -> None:
        async with self._lock:
            self._values[key] = value
            if ttl:
                self._expiry[key] = time.monotonic() + ttl
            else:
                self._expiry.pop(key, None)

    async def delete(self, *keys: str) -> None:
        async with self._lock:
            for key in keys:
                self._values.pop(key, None)
                self._expiry.pop(key, None)

    async def incr_with_ttl(self, key: str, ttl: int) -> tuple[int, int]:
        async with self._lock:
            if key not in self._values or self._expired(key):
                # First hit in this window: arm the expiry exactly once.
                self._values.pop(key, None)
                self._expiry[key] = time.monotonic() + ttl
            current = int(self._values.get(key, "0")) + 1
            self._values[key] = str(current)
            expiry = self._expiry.get(key)
            remaining = (
                max(int(expiry - time.monotonic()), 1) if expiry is not None else ttl
            )
            return current, remaining

    async def set_nx(self, key: str, value: str, ttl: int) -> bool:
        async with self._lock:
            if key in self._values and not self._expired(key):
                return False
            self._values[key] = value
            self._expiry[key] = time.monotonic() + ttl
            return True

    async def ping(self) -> bool:
        return True

    async def close(self) -> None:
        async with self._lock:
            self._values.clear()
            self._expiry.clear()


class RedisCache:
    def __init__(self, url: str) -> None:
        import redis.asyncio as redis_async

        self._client = redis_async.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=3.0,
            socket_timeout=3.0,
            health_check_interval=30,
            retry_on_timeout=True,
        )

    async def get(self, key: str) -> str | None:
        value = await self._client.get(key)
        return value if isinstance(value, str) else (value.decode() if value else None)

    async def set(self, key: str, value: str, *, ttl: int | None = None) -> None:
        if ttl:
            await self._client.set(key, value, ex=ttl)
        else:
            await self._client.set(key, value)

    async def delete(self, *keys: str) -> None:
        if keys:
            await self._client.delete(*keys)

    async def incr_with_ttl(self, key: str, ttl: int) -> tuple[int, int]:
        pipe = self._client.pipeline()
        pipe.incr(key)
        pipe.ttl(key)
        count, remaining = await pipe.execute()
        if remaining is None or int(remaining) < 0:
            # First hit in this window: arm the expiry exactly once.
            await self._client.expire(key, ttl)
            remaining = ttl
        # SETNX semantics: only the very first increment should set the TTL, so if the
        # key was just created by INCR its TTL was missing and is now applied.
        return int(count), int(remaining)

    async def set_nx(self, key: str, value: str, ttl: int) -> bool:
        return bool(await self._client.set(key, value, nx=True, ex=ttl))

    async def ping(self) -> bool:
        try:
            return bool(await self._client.ping())
        except Exception:
            return False

    async def close(self) -> None:
        await self._client.aclose()


class RateLimiter:
    """Fixed-window rate limiter built on ``INCR`` + ``EXPIRE``.

    Trade-off: a fixed window can admit up to ``2 * limit`` requests across a window
    boundary. It costs one round trip and no extra state, which is the right trade for
    protecting an API from a runaway client. Stricter fairness (token bucket / sliding
    log) belongs on the edge, where it already exists.
    """

    def __init__(self, cache: CacheBackend, *, enabled: bool = True) -> None:
        self.cache = cache
        self.enabled = enabled

    async def check(self, identity: str, *, limit: int, window_seconds: int = 60) -> RateLimitDecision:
        if not self.enabled:
            return RateLimitDecision(True, limit, limit, 0, 0)
        key = f"ratelimit:{identity}:{int(time.time() // window_seconds)}"
        count, remaining_ttl = await self.cache.incr_with_ttl(key, window_seconds)
        remaining = max(limit - count, 0)
        return RateLimitDecision(
            allowed=count <= limit,
            limit=limit,
            remaining=remaining,
            reset_after_seconds=max(remaining_ttl, 1),
            retry_after_seconds=max(remaining_ttl, 1) if count > limit else 0,
        )


class DistributedLock:
    """Best-effort single-leader lock (``SET NX EX``).

    Used by the sweeper/reconciliation loops so that N replicas do not all run the same
    batch job. It is a *throughput* optimisation, not a correctness requirement: every
    job remains safe if two workers race, because all writes are idempotent.
    """

    def __init__(self, cache: CacheBackend, key: str, ttl: int = 30) -> None:
        self.cache = cache
        self.key = f"lock:{key}"
        self.ttl = ttl
        self._token: str | None = None

    async def __aenter__(self) -> bool:
        import uuid

        token = uuid.uuid4().hex
        acquired = await self.cache.set_nx(self.key, token, self.ttl)
        if acquired:
            self._token = token
        return acquired

    async def __aexit__(self, *_exc: object) -> None:
        # Compare-and-delete would be nicer; a TTL bounds the damage of a lost lock.
        if self._token is not None:
            current = await self.cache.get(self.key)
            if current == self._token:
                await self.cache.delete(self.key)


_cache: CacheBackend | None = None


def configure_cache(settings: Settings) -> CacheBackend:
    global _cache
    if settings.redis_url:
        _cache = RedisCache(settings.redis_url)
        if not settings.is_production:
            pass
    else:
        logger.info(
            "redis_not_configured",
            hint="running with a process-local cache; rate limits are per-replica",
        )
        _cache = MemoryCache()
    return _cache


def get_cache() -> CacheBackend:
    if _cache is None:
        raise RuntimeError("cache backend has not been configured")
    return _cache


async def dispose_cache() -> None:
    global _cache
    if _cache is not None:
        await _cache.close()
    _cache = None


__all__ = [
    "CacheBackend",
    "DistributedLock",
    "MemoryCache",
    "RateLimitDecision",
    "RateLimiter",
    "RedisCache",
    "configure_cache",
    "dispose_cache",
    "get_cache",
]
