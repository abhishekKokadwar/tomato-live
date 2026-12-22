"""Payment webhook signature signing and verification (M6).

Expected header format:
    X-Signature: t=1700000000,v1=<hex HMAC-SHA256>

What gets signed:
    "<timestamp>.<exact raw request bytes>"

We check two things on every incoming webhook:
1. The timestamp `t` is recent (within tolerance_seconds, default 5 minutes).
   This blocks attackers from re-sending an old captured webhook later.
2. The HMAC signature matches our own computation using the shared secret.
   This blocks forged webhooks and detects any change to `t` or the body.
"""

import hashlib
import hmac
import time

from fastapi import status

from app.core.errors import AppError


def sign_payload(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Compute the expected hex HMAC-SHA256 signature for a webhook request.

    Example:
        timestamp = 1700000000
        raw_body = b'{"id":"evt_1",...}'
        bytes signed = b'1700000000.{"id":"evt_1",...}'
    """
    # Join timestamp and raw bytes with a dot so changing either breaks the hash.
    signed = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()


def parse_signature_header(header: str | None) -> tuple[int, str]:
    """Extract (timestamp, v1_hex_signature) from an X-Signature header.

    Example valid header:
        "t=1700000000,v1=9f86d081884c7d65..."

    Raises:
        AppError(401): If the header is missing, badly formatted, repeats a key,
            misses `t` or `v1`, or has a non-integer timestamp.
    """
    if not header:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_SIGNATURE",
            message="Missing X-Signature header",
        )

    # Split "t=123,v1=abc" into {"t": "123", "v1": "abc"}.
    parts: dict[str, str] = {}
    for segment in header.split(","):
        if "=" not in segment:
            raise AppError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_SIGNATURE",
                message="Malformed X-Signature header",
            )
        # split("=", 1) splits only on the first "=" so values stay intact.
        key, value = segment.split("=", 1)
        clean_key = key.strip()
        clean_value = value.strip()
        # Reject duplicate keys (like "t=1,t=2,v1=abc") and empty values ("v1=").
        if clean_key in parts or not clean_value:
            raise AppError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_SIGNATURE",
                message="Malformed X-Signature header",
            )
        parts[clean_key] = clean_value

    raw_ts = parts.get("t")
    sig_hex = parts.get("v1")
    if raw_ts is None or sig_hex is None:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_SIGNATURE",
            message="X-Signature header must include t and v1",
        )

    try:
        timestamp = int(raw_ts)
    except ValueError as exc:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_SIGNATURE",
            message="Invalid webhook timestamp",
        ) from exc

    # Lowercase the hex string so uppercase/lowercase hex both compare cleanly.
    return timestamp, sig_hex.lower()


def verify_webhook_signature(
    *,
    raw_body: bytes,
    header: str | None,
    secret: str,
    tolerance_seconds: int,
    now_ts: int | None = None,
) -> int:
    """Verify freshness and HMAC signature of an incoming webhook request.

    Args:
        raw_body: Exact bytes read from the HTTP body (before JSON parsing).
        header: Value of the X-Signature HTTP header.
        secret: Shared webhook secret from environment (PAYMENT_WEBHOOK_SECRET).
        tolerance_seconds: Max allowed age (or future skew) in seconds (e.g. 300).
        now_ts: Optional clock override used by tests.

    Returns:
        The verified unix timestamp from the header.

    Raises:
        AppError(500): If the server has no webhook secret configured (fail closed).
        AppError(401): If the header is invalid, too old/new, or signature mismatches.
    """
    # Step 1: Never accept webhooks if the server secret is empty.
    if not secret:
        raise AppError(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            code="WEBHOOK_SECRET_NOT_CONFIGURED",
            message="Payment webhook secret is not configured",
        )

    # Step 2: Pull `t` and `v1` out of the X-Signature header.
    timestamp, received_hex = parse_signature_header(header)

    # Step 3: Reject old replays (and timestamps far in the future).
    # Example: if tolerance_seconds is 300, a request from 10 minutes ago fails here.
    current = int(time.time()) if now_ts is None else now_ts
    if abs(current - timestamp) > tolerance_seconds:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="WEBHOOK_TIMESTAMP_OUT_OF_RANGE",
            message="Webhook timestamp is outside the allowed replay window",
        )

    # Step 4: Recompute the signature ourselves using our secret and raw bytes.
    expected_hex = sign_payload(secret, timestamp, raw_body)

    # Step 5: Compare both hex strings in constant time.
    # Plain `==` stops at the first wrong character, which can leak timing hints
    # about how many leading characters matched. compare_digest avoids that.
    if not hmac.compare_digest(expected_hex, received_hex):
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_SIGNATURE",
            message="Invalid webhook signature",
        )

    return timestamp
