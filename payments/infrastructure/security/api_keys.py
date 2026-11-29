"""API key issuing and verification.

Format: ``ak_{live|test}_{48 hex}`` -- 192 bits of CSPRNG entropy, which means we can
store a plain SHA-256 of ``pepper + key``: there is nothing to brute force. The pepper
(the ``PAY_API_KEY_PEPPER`` secret) means a leaked database alone still cannot be used to
forge a working key.

Verification is constant-time (``hmac.compare_digest``) so an attacker cannot use response
timing to discover the hash byte by byte.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import uuid
from datetime import UTC, datetime, timedelta

from payments.config import Settings
from payments.domain.enums import ApiKeyScope
from payments.infrastructure.db.models import ApiKey


def hash_api_key(raw_key: str, pepper: str) -> str:
    return hashlib.sha256(f"{pepper}:{raw_key}".encode()).hexdigest()


def generate_raw_key(*, live: bool = False) -> str:
    return f"ak_{'live' if live else 'test'}_{secrets.token_hex(24)}"


def key_prefix_of(raw_key: str) -> str:
    """Short, non-secret identifier used to narrow the lookup before comparing hashes."""
    return raw_key[:14]


def create_api_key(
    *,
    merchant_id: str,
    name: str,
    settings: Settings,
    scopes: list[ApiKeyScope] | list[str],
    live: bool = False,
    expires_at: datetime | None = None,
) -> tuple[str, ApiKey]:
    raw_key = generate_raw_key(live=live or settings.is_production)
    record = ApiKey(
        id=f"key_{uuid.uuid4().hex[:20]}",
        merchant_id=merchant_id,
        name=name,
        key_prefix=key_prefix_of(raw_key),
        key_hash=hash_api_key(raw_key, settings.api_key_pepper),
        scopes=[str(s) for s in scopes],
        status="active",
        expires_at=expires_at,
    )
    return raw_key, record


def default_expiry(settings: Settings) -> datetime:
    """Keys rotate yearly unless the caller pins an explicit expiry."""
    return datetime.now(UTC) + timedelta(days=365)


def verify_key(raw_key: str, candidates: list[ApiKey], settings: Settings) -> ApiKey | None:
    """Constant-time verification across all candidates with the same prefix."""
    if not raw_key:
        return None
    expected = hash_api_key(raw_key, settings.api_key_pepper)
    now = datetime.now(UTC)
    matched: ApiKey | None = None
    for candidate in candidates:
        # Compare every candidate: no early exit, no timing signal.
        if hmac.compare_digest(candidate.key_hash, expected):
            matched = candidate
    if matched is None:
        return None
    if matched.status != "active":
        return None
    if matched.expires_at is not None and matched.expires_at.replace(tzinfo=UTC) < now:
        return None
    return matched


def has_scope(api_key: ApiKey, required: ApiKeyScope | str) -> bool:
    return api_key.has_scope(required)


def scopes_for(*scopes: ApiKeyScope) -> list[str]:
    return [str(s) for s in scopes]


__all__ = [
    "create_api_key",
    "default_expiry",
    "generate_raw_key",
    "has_scope",
    "hash_api_key",
    "key_prefix_of",
    "scopes_for",
    "verify_key",
]
