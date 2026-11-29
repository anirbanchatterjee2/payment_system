"""HMAC webhook signatures.

Both directions of our webhook traffic use the same construction so operators only have
one format to remember:

    ``X-Signature: t=<unix seconds>,v1=<hex hmac-sha256 over f"{t}.{raw_body}">``

Properties that matter in production:

* the **raw** body is signed, never a re-serialised dict -- JSON key order must not change
  the signature;
* the timestamp is inside the signed material and checked against a tolerance window, so
  a captured request cannot be replayed hours later;
* comparison is constant time.
"""

from __future__ import annotations

import hashlib
import hmac
import time

from payments.domain.exceptions import WebhookSignatureError

SIGNATURE_HEADER = "X-Signature"
SIGNATURE_VERSION = "v1"


def compute_signature(secret: str, timestamp: int, body: bytes) -> str:
    signed_payload = f"{timestamp}.".encode() + body
    return hmac.new(secret.encode(), signed_payload, hashlib.sha256).hexdigest()


def build_signature_header(secret: str, body: bytes, *, timestamp: int | None = None) -> str:
    ts = int(timestamp if timestamp is not None else time.time())
    return f"t={ts},{SIGNATURE_VERSION}={compute_signature(secret, ts, body)}"


def _parse_header(header: str) -> tuple[int, str]:
    timestamp: int | None = None
    signature: str | None = None
    for part in header.split(","):
        key, _, value = part.partition("=")
        key = key.strip()
        value = value.strip()
        if key == "t":
            try:
                timestamp = int(value)
            except ValueError as exc:
                raise WebhookSignatureError("malformed signature timestamp") from exc
        elif key == SIGNATURE_VERSION:
            signature = value
    if timestamp is None or not signature:
        raise WebhookSignatureError("signature header must contain t= and v1=")
    return timestamp, signature


def verify_signature(
    secret: str,
    header: str | None,
    body: bytes,
    *,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> int:
    """Verify an inbound signature; returns the signature timestamp.

    Raises :class:`WebhookSignatureError` on any failure (missing header, unknown
    version, stale timestamp, mismatched digest).
    """
    if not header:
        raise WebhookSignatureError("missing X-Signature header")
    timestamp, provided = _parse_header(header)
    current = int(now if now is not None else time.time())
    if abs(current - timestamp) > tolerance_seconds:
        raise WebhookSignatureError(
            "signature timestamp outside tolerance window",
            details={"tolerance_seconds": tolerance_seconds},
        )
    expected = compute_signature(secret, timestamp, body)
    if not hmac.compare_digest(expected, provided):
        raise WebhookSignatureError("signature mismatch")
    return timestamp


def sign_body(secret: str, body: bytes) -> str:
    """Convenience used by outbound deliveries (tests and the delivery worker)."""
    return build_signature_header(secret, body)


def verify_body(
    secret: str, header: str | None, body: bytes, *, tolerance_seconds: int = 300
) -> bool:
    try:
        verify_signature(secret, header, body, tolerance_seconds=tolerance_seconds)
        return True
    except WebhookSignatureError:
        return False


__all__ = [
    "SIGNATURE_HEADER",
    "build_signature_header",
    "compute_signature",
    "sign_body",
    "verify_body",
    "verify_signature",
]
