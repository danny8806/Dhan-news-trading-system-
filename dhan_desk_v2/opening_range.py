"""Validation of Dhan's completed 09:15 one-minute candle."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def extract_opening_range(payload: dict, session: date, now: datetime) -> dict:
    start = datetime.combine(session, time(9, 15), IST)
    if now.astimezone(IST) < start + timedelta(minutes=1):
        raise ValueError("The 09:15 one-minute candle is not complete")
    if not isinstance(payload, dict):
        raise ValueError("Dhan returned an incomplete intraday candle response")
    if str(payload.get("status", "")).lower() == "failure":
        raise ValueError("Dhan returned a failed intraday candle response")
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    if not isinstance(data, dict):
        raise ValueError("Dhan returned an incomplete intraday candle response")
    # Current Dhan V2 responses use Unix `timestamp`; older historical
    # responses use `start_Time` with the legacy 1980/IST epoch.
    timestamp_key = "timestamp" if isinstance(data.get("timestamp"), list) else "start_Time"
    keys = (timestamp_key, "open", "high", "low", "close")
    if any(not isinstance(data.get(k), list) for k in keys):
        raise ValueError("Dhan returned an incomplete intraday candle response")
    count = len(data[timestamp_key])
    if any(len(data[k]) != count for k in keys):
        raise ValueError("Dhan candle arrays are misaligned")
    if not count:
        raise ValueError("Exactly one completed 09:15 candle is required")
    matches=[]
    for index, raw in enumerate(data[timestamp_key]):
        try:
            if timestamp_key == "timestamp":
                ts = datetime.fromtimestamp(float(raw), timezone.utc).astimezone(IST)
            else:
                legacy_epoch = datetime(1980, 1, 1, 5, 30, tzinfo=IST)
                ts = legacy_epoch + timedelta(seconds=float(raw))
        except (TypeError, ValueError, OverflowError):
            continue
        if ts == start:
            matches.append(index)
    if len(matches) != 1:
        raise ValueError("Exactly one completed 09:15 candle is required")
    i=matches[0]
    try:
        o,h,l,c=(Decimal(str(data[k][i])) for k in ("open","high","low","close"))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Dhan opening candle OHLC is inconsistent") from None
    if not all(x.is_finite() and x > 0 for x in (o,h,l,c)) or l > min(o,c) or h < max(o,c) or l >= h:
        raise ValueError("Dhan opening candle OHLC is inconsistent")
    return {"start":start.isoformat(),"end":(start+timedelta(minutes=1)).isoformat(),
            "open":o,"high":h,"low":l,"close":c,"source":"DHAN_INTRADAY_1M"}
