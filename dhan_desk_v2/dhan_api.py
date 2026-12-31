"""New, isolated Dhan API adapter for the Dhan Desk V2 service.

No News or legacy dashboard modules are imported here. Order writes are
single-attempt calls; callers must reconcile an uncertain outcome first.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import os
import threading
import time
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from .session_cache import restore_validated_session,save_validated_session

AUTH_URL = "https://auth.dhan.co/app/generateAccessToken"
API_URL = "https://api.dhan.co/v2"
IST = ZoneInfo("Asia/Kolkata")
# Dhan documentation and support currently disagree on the ceilings. Use the
# stricter support limits with a small safety margin until Dhan confirms the
# account limit: 10 order, 5 data, and 20 non-trading calls per second.
REQUEST_MIN_INTERVALS = {"orders": 0.1, "data": 0.2, "non_trading": 0.05}


class DhanOrderRejectedError(RuntimeError):
    """The broker explicitly rejected an order before accepting it."""


class DhanLoginError(RuntimeError):
    """Safe diagnostic code for a failed authentication phase."""


def current_totp(secret: str, timestamp: float | None = None) -> str:
    clean = secret.strip().replace(" ", "").upper()
    key = base64.b32decode(clean + "=" * ((8 - len(clean) % 8) % 8))
    counter = int((time.time() if timestamp is None else timestamp) // 30)
    digest = hmac.new(key, counter.to_bytes(8, "big"), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    return f"{(int.from_bytes(digest[offset:offset + 4], 'big') & 0x7fffffff) % 1_000_000:06d}"


class DhanApi:
    def __init__(self, client_id: str, pin: str, totp_secret: str,
                 session: requests.Session | None = None):
        if not all((client_id, pin, totp_secret)):
            raise ValueError("Dhan credentials are not configured")
        self.client_id = client_id
        self._pin = pin
        self._totp_secret = totp_secret
        self._session = session or requests.Session()
        # Keep TLS connections warm across the pre-open batch and broker-book
        # reads. The reference gap system avoids reconnecting for each request.
        if session is None:
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32,
                                  max_retries=0, pool_block=False)
            self._session.mount("https://", adapter)
            self._session.mount("http://", adapter)
        self._lock = threading.RLock()
        self._token = ""
        self._expires_at: datetime | None = None
        self._created_at: datetime | None = None
        self._request_schedule_locks = {key: threading.Lock() for key in REQUEST_MIN_INTERVALS}
        self._next_request_at = {key: 0.0 for key in REQUEST_MIN_INTERVALS}

    @staticmethod
    def _request_bucket(path: str) -> str:
        if path == "/orders" or path.startswith("/orders/"):
            return "orders"
        if path in {"/charts/intraday", "/marketfeed/ltp"}:
            return "data"
        return "non_trading"

    def _pace_request(self, path: str) -> None:
        bucket = self._request_bucket(path)
        with self._request_schedule_locks[bucket]:
            now = time.monotonic()
            delay = self._next_request_at[bucket] - now
            if delay > 0:
                time.sleep(delay)
                now = time.monotonic()
            self._next_request_at[bucket] = now + REQUEST_MIN_INTERVALS[bucket]

    @classmethod
    def from_environment(cls) -> "DhanApi":
        return cls(os.environ.get("DHAN_CLIENT_ID", "").strip(),
                   os.environ.get("DHAN_PIN", "").strip(),
                   os.environ.get("DHAN_TOTP_SECRET", "").strip())

    @property
    def authenticated(self) -> bool:
        with self._lock:
            return bool(self._token and self._expires_at and datetime.now(IST) < self._expires_at)

    def feed_token(self) -> str:
        with self._lock:
            if not self._token or not self._expires_at or datetime.now(IST)>=self._expires_at:
                return ""
            return self._token

    @property
    def token_expiry(self) -> datetime | None:
        with self._lock:
            return self._expires_at

    @property
    def token_created_at(self) -> datetime | None:
        with self._lock:
            return self._created_at

    def login(self) -> dict[str, Any]:
        if not self.authenticated:
            restored=restore_validated_session(self)
            if restored is not None:
                return restored
        try:
            response = self._session.post(AUTH_URL,
                params={"dhanClientId": self.client_id, "pin": self._pin,
                        "totp": current_totp(self._totp_secret)},
                timeout=(5, 20), allow_redirects=False)
            response.raise_for_status()
        except requests.RequestException:
            raise DhanLoginError("TOKEN_REQUEST_FAILED") from None
        try:
            payload = response.json()
        except ValueError:
            raise DhanLoginError("INVALID_TOKEN_RESPONSE") from None
        if not isinstance(payload, dict) or not payload.get("accessToken"):
            raise DhanLoginError("TOKEN_NOT_ISSUED")
        if str(payload.get("dhanClientId")) != self.client_id:
            raise DhanLoginError("TOKEN_ACCOUNT_MISMATCH")
        expiry_raw = payload.get("expiryTime")
        try:
            expiry = (datetime.fromisoformat(str(expiry_raw).replace("Z", "+00:00"))
                      if expiry_raw else datetime.now(IST) + timedelta(hours=24))
        except ValueError:
            raise DhanLoginError("INVALID_TOKEN_EXPIRY") from None
        expiry = expiry.astimezone(IST) if expiry.tzinfo else expiry.replace(tzinfo=IST)
        if expiry <= datetime.now(IST):
            raise DhanLoginError("ISSUED_TOKEN_EXPIRED")
        candidate = str(payload["accessToken"])
        try:
            result = self._request("GET", "/profile", profile_candidate=candidate)
        except Exception:
            raise DhanLoginError("PROFILE_REQUEST_FAILED") from None
        profile = self._bound_profile(result)
        with self._lock:
            if expiry <= datetime.now(IST):
                raise DhanLoginError("ISSUED_TOKEN_EXPIRED")
            self._token = candidate
            self._expires_at = expiry
            self._created_at = datetime.now(IST)
        save_validated_session(self)
        return profile

    def _request(self, method: str, path: str, *, payload: dict | None = None,
                 timeout: tuple[int, int] = (5, 20),
                 profile_candidate: str | None = None) -> Any:
        if profile_candidate is not None:
            if (method, path) != ("GET", "/profile"):
                raise ValueError("Candidate authentication can only validate a profile")
            token, expires_at = profile_candidate, None
        else:
            with self._lock:
                token = self._token
                expires_at = self._expires_at
        if not token:
            raise RuntimeError("Dhan session is not authenticated")
        if expires_at is not None and datetime.now(IST) >= expires_at:
            with self._lock:
                if self._token == token:
                    self._token = ""
                    self._expires_at = None
            raise RuntimeError("Dhan session token has expired")
        headers={"access-token": token, "client-id": self.client_id,
                 "Accept": "application/json", "Content-Type": "application/json"}
        # GET /orders is the read-only order book; only POST /orders places
        # an order. Treating the GET as a write would block its safe transport
        # retry and misclassify rate-limit/rejection outcomes.
        is_order_write = (path == "/orders" and method.upper() == "POST") or (
            path.startswith("/orders/") and method.upper() in {"PUT", "DELETE"})
        # GETs and broker-read POSTs are safe to retry once. Order writes are
        # intentionally excluded: an uncertain order must be reconciled, never
        # duplicated by a transport retry.
        read_only = not is_order_write
        attempts = 2 if read_only else 1
        response = None
        for attempt in range(attempts):
            try:
                self._pace_request(path)
                response = self._session.request(method, API_URL + path,
                    headers=headers, json=payload, timeout=timeout,
                    allow_redirects=False)
                break
            except requests.RequestException:
                if attempt + 1 >= attempts:
                    raise
                time.sleep(0.1)
        assert response is not None
        if response.status_code in (401, 403):
            with self._lock:
                if self._token == token:
                    self._token = ""
            raise RuntimeError("Dhan rejected the authenticated request")
        if is_order_write and 400 <= response.status_code < 500 and response.status_code != 429:
            # This is distinct from a timeout: the broker answered and said
            # the order was not accepted, so a bounded exit retry is safe.
            raise DhanOrderRejectedError("Dhan explicitly rejected the order")
        if is_order_write and response.status_code == 429:
            # A throttled order request has an uncertain acceptance boundary;
            # fail closed as non-retryable rather than risking a duplicate.
            raise RuntimeError("Dhan rate limited the order request")
        response.raise_for_status()
        result = response.json()
        if isinstance(result, dict) and (result.get("errorCode") or result.get("errorType")):
            raise RuntimeError("Dhan rejected the request")
        return result

    def profile(self) -> dict[str, Any]:
        return self._bound_profile(self._request("GET", "/profile"))

    def _bound_profile(self, result: Any) -> dict[str, Any]:
        if not isinstance(result, dict) or str(result.get("dhanClientId")) != self.client_id:
            raise DhanLoginError("PROFILE_ACCOUNT_MISMATCH")
        return {"dhan_client_id": self.client_id, "authenticated": True}

    def account_books(self) -> dict[str, Any]:
        return {"orders": self._request("GET", "/orders"),
                "trades": self._request("GET", "/trades"),
                "positions": self._request("GET", "/positions")}

    def cancel_order(self, order_id: str) -> Any:
        order_id = str(order_id).strip()
        if not order_id or not all(c.isalnum() or c in "-_" for c in order_id):
            raise ValueError("Invalid order id")
        # One write attempt only. A timeout is resolved by subsequent reads.
        return self._request("DELETE", f"/orders/{order_id}")

    def ltp(self, security_ids: list[str]) -> dict[str, float]:
        """Read a batched NSE cash LTP snapshot for feed-recovery protection."""
        ids = [str(value) for value in dict.fromkeys(security_ids) if str(value).isdecimal()]
        if not ids:
            return {}
        result = self._request("POST", "/marketfeed/ltp",
                              payload={"NSE_EQ": [int(value) for value in ids]})
        data = result.get("data", {}) if isinstance(result, dict) else {}
        rows = data.get("NSE_EQ", {}) if isinstance(data, dict) else {}
        output: dict[str, float] = {}
        if isinstance(rows, dict):
            for security_id, row in rows.items():
                try:
                    price = float(row.get("last_price")) if isinstance(row, dict) else float(row)
                    if price > 0:
                        output[str(security_id)] = price
                except (TypeError, ValueError):
                    continue
        return output

    def opening_candle(self, security_id: str, session_date: str) -> dict[str, Any]:
        # Dhan's intraday endpoint accepts date-only bounds and returns the
        # full session of 1-minute candles (verified live: 375 bars including
        # 09:15 IST). Datetime-form bounds can omit the 09:15 candle or return
        # an empty array, so both bounds must stay date-only.
        return self.intraday_candles(security_id, session_date, interval=1)

    def intraday_candles(self, security_id: str, session_date: str,
                         interval: int = 1) -> dict[str, Any]:
        if interval not in {1, 5, 15, 25, 60}:
            raise ValueError("Dhan intraday interval must be 1, 5, 15, 25, or 60 minutes")
        result = self._request("POST", "/charts/intraday", payload={
            "securityId": str(security_id), "exchangeSegment": "NSE_EQ",
            "instrument": "EQUITY", "interval": interval, "oi": False,
            "fromDate": session_date,
            "toDate": session_date})
        if not isinstance(result, dict):
            raise RuntimeError("Dhan returned malformed candle data")
        return result

    def market_order(self, *, security_id: str, direction: str, quantity: int,
                     correlation_id: str) -> dict[str, Any]:
        security_id = str(security_id)
        if (not security_id.isdecimal() or int(security_id) <= 0
                or direction not in {"LONG", "SHORT"} or not isinstance(quantity, int)
                or quantity < 1):
            raise ValueError("Invalid mapped market order")
        payload = {"dhanClientId": self.client_id, "correlationId": correlation_id,
                   "transactionType": "BUY" if direction == "LONG" else "SELL",
                   "exchangeSegment": "NSE_EQ", "productType": "INTRADAY",
                   "orderType": "MARKET", "validity": "DAY",
                   "securityId": security_id, "quantity": quantity,
                   "price": 0, "triggerPrice": 0, "disclosedQuantity": 0,
                   "afterMarketOrder": False}
        # Deliberately one attempt: an exception may still represent an unknown
        # outcome. The execution owner must reconcile order/trade books first.
        return self._request("POST", "/orders", payload=payload)

    def logout_local(self) -> None:
        with self._lock:
            self._token = ""
            self._expires_at = None
            self._created_at = None
