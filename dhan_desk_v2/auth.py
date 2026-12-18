"""Small signed dashboard session cookie implemented with the stdlib."""
from __future__ import annotations

import base64
import hashlib
import hmac
import time


def issue_session(secret: str, *, now: int | None = None) -> str:
    issued = int(time.time() if now is None else now)
    payload = str(issued).encode("ascii")
    signature = hmac.new(secret.encode(), payload, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(payload + b"." + signature).decode().rstrip("=")


def valid_session(token: str, secret: str, *, now: int | None = None,
                  max_age: int = 12 * 60 * 60) -> bool:
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
        issued_raw, signature = raw.split(b".", 1)
        issued = int(issued_raw)
        current = int(time.time() if now is None else now)
        expected = hmac.new(secret.encode(), issued_raw, hashlib.sha256).digest()
        return hmac.compare_digest(signature, expected) and 0 <= current - issued <= max_age
    except (ValueError, TypeError):
        return False

