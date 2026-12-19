"""Structured, secret-safe operational logging helpers.

Every isolated failure is logged with a stable set of fields:
``symbol``, ``stage``, ``error``, ``retry_count`` and ``final_outcome``.
Exception messages and provider URLs are never written to logs because Dhan
WebSocket URLs can carry access tokens and provider errors may echo request
details.  Only exception class names and explicit, application-owned outcome
codes are logged.
"""
from __future__ import annotations

import json
import logging
import re
from typing import Any

_URL_PATTERN = re.compile(r"(?i)\b(?:wss?|https?)://[^\s\"']+")
_BEARER_PATTERN = re.compile(r"(?i)\b(bearer)\s+([A-Za-z0-9._~+/=-]+)")
_KEY_VALUE_PATTERN = re.compile(
    r"(?i)\b(token|access[-_]?token|auth[-_]?token|pin|totp(?:_secret)?|secret|password|authorization)"
    r"[\"']?\s*[=:]\s*[\"']?([^\s,;\"'}&]+)"
)


def sanitize(value: Any) -> str:
    """Return a log-safe string with URLs and credential-looking values removed."""
    if value is None:
        return "-"
    text = str(value)
    text = _URL_PATTERN.sub("<redacted-url>", text)
    # Redact the value after an Authorization scheme before the key/value rule
    # replaces only the scheme word and leaves the credential behind.
    text = _BEARER_PATTERN.sub(lambda match: match.group(1) + " <redacted>", text)
    text = _KEY_VALUE_PATTERN.sub(lambda match: match.group(1) + "=<redacted>", text)
    return text


def safe_error(error: BaseException | str | None) -> str:
    """Return only an exception type name (or a sanitized explicit code)."""
    if error is None:
        return "-"
    if isinstance(error, BaseException):
        return type(error).__name__
    return sanitize(error)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    *,
    symbol: Any = None,
    stage: str | None = None,
    error: BaseException | str | None = None,
    retry_count: int = 0,
    final_outcome: str | None = None,
    **fields: Any,
) -> None:
    """Emit one structured log line with the required operational fields."""
    payload: dict[str, Any] = {
        "event": sanitize(event),
        "symbol": sanitize(symbol if symbol not in (None, "") else "-"),
        "stage": sanitize(stage or "-"),
        "error": safe_error(error),
        "retry_count": max(0, int(retry_count or 0)),
        "final_outcome": sanitize(final_outcome or "-"),
    }
    for key, value in fields.items():
        if value is None:
            continue
        safe_key = sanitize(key).replace(" ", "_")
        if isinstance(value, (bool, int, float)):
            payload[safe_key] = value
        else:
            payload[safe_key] = sanitize(value)
    try:
        logger.log(level, "%s %s", payload["event"],
                   json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str))
    except Exception:
        # Logging must never break trading or feed control paths.
        pass
