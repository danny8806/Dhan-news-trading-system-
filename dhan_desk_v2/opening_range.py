"""Validation of Dhan's completed 09:15 one-minute candle."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def _candle_timestamp(raw, legacy: bool = False) -> datetime:
    value = float(raw)
    if legacy or value < 1_600_000_000:
        return datetime(1980, 1, 1, 5, 30, tzinfo=IST) + timedelta(seconds=value)
    return datetime.fromtimestamp(value, timezone.utc).astimezone(IST)


def extract_closed_candles(payload: dict, session: date, now: datetime,
                           interval: int, *, grace_seconds: int = 3) -> list[dict]:
    """Aggregate Dhan 1m bars into complete interval bars; drop partial groups."""
    if interval not in {1, 2, 3, 5}:
        raise ValueError("Trailing candle interval must be 1, 2, 3, or 5 minutes")
    if not isinstance(payload, dict) or str(payload.get("status", "")).lower() == "failure":
        raise ValueError("Dhan returned failed candle data")
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    if not isinstance(data, dict):
        raise ValueError("Dhan returned incomplete candle data")
    timestamp_key = "timestamp" if isinstance(data.get("timestamp"), list) else "start_Time"
    keys = (timestamp_key, "open", "high", "low", "close")
    if any(not isinstance(data.get(key), list) for key in keys):
        raise ValueError("Dhan returned incomplete candle arrays")
    count = len(data[timestamp_key])
    if any(len(data[key]) != count for key in keys):
        raise ValueError("Dhan candle arrays are misaligned")
    session_start = datetime.combine(session, time(9, 15), IST)
    cutoff = now.astimezone(IST) - timedelta(seconds=max(0, grace_seconds))
    rows: dict[datetime, tuple[Decimal, Decimal, Decimal, Decimal]] = {}
    conflicting: set[datetime] = set()
    for index, raw in enumerate(data[timestamp_key]):
        try:
            stamp = _candle_timestamp(raw, timestamp_key == "start_Time")
            values = tuple(Decimal(str(data[key][index]))
                           for key in ("open", "high", "low", "close"))
        except (TypeError, ValueError, OverflowError, InvalidOperation):
            continue
        op, high, low, close = values
        if (stamp.date() != session or not session_start <= stamp < session_start.replace(hour=15, minute=30)
                or stamp.second != 0 or stamp.microsecond != 0
                or not all(value.is_finite() and value > 0 for value in values)
                or low > min(op, close) or high < max(op, close) or low > high):
            continue
        if stamp in rows and rows[stamp] != values:
            conflicting.add(stamp)
        rows[stamp] = values
    elapsed = max(0, int((cutoff - session_start).total_seconds() // 60))
    complete_count = min(375 // interval, elapsed // interval)
    output = []
    for group_index in range(complete_count):
        start = session_start + timedelta(minutes=group_index * interval)
        stamps = [start + timedelta(minutes=offset) for offset in range(interval)]
        if not all(stamp in rows and stamp not in conflicting for stamp in stamps):
            continue
        values = [rows[stamp] for stamp in stamps]
        end = start + timedelta(minutes=interval)
        output.append({"start": start.isoformat(), "end": end.isoformat(),
            "open": values[0][0], "high": max(row[1] for row in values),
            "low": min(row[2] for row in values), "close": values[-1][3],
            "minutes": interval, "source": "DHAN_INTRADAY_1M"})
    return output


def extract_opening_range(payload: dict, session: date, now: datetime,
                          minutes: int = 1) -> dict:
    if minutes not in {1, 2, 3, 5}:
        raise ValueError("ORB window must be 1, 2, 3, or 5 minutes")
    start = datetime.combine(session, time(9, 15), IST)
    end = start + timedelta(minutes=minutes)
    if now.astimezone(IST) < end:
        raise ValueError(f"The 09:15 {minutes}-minute ORB candle is not complete")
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
            ts = _candle_timestamp(raw, timestamp_key == "start_Time")
        except (TypeError, ValueError, OverflowError):
            continue
        if start <= ts < end:
            matches.append(index)
    if len(matches) != minutes:
        raise ValueError(f"Exactly {minutes} consecutive 09:15 candles are required")
    # API order is not trusted. Validate each timestamp and require a complete,
    # consecutive set; a missing minute must not silently shrink the ORB.
    indexed = []
    for i in matches:
        raw = data[timestamp_key][i]
        try:
            ts = _candle_timestamp(raw, timestamp_key == "start_Time")
        except (TypeError, ValueError, OverflowError):
            raise ValueError("Opening candles are not consecutive") from None
        indexed.append((ts, i))
    indexed.sort()
    expected = [start + timedelta(minutes=offset) for offset in range(minutes)]
    if [stamp for stamp, _ in indexed] != expected:
        raise ValueError("Opening candles are not consecutive")
    indices = [index for _, index in indexed]
    try:
        rows = [tuple(Decimal(str(data[key][i]))
                      for key in ("open", "high", "low", "close"))
                for i in indices]
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Dhan opening candle OHLC is inconsistent") from None
    for open_price, high, low, close in rows:
        if (not all(x.is_finite() and x > 0 for x in (open_price, high, low, close))
                or low > min(open_price, close) or high < max(open_price, close)
                or low >= high):
            raise ValueError("Dhan opening candle OHLC is inconsistent")
    open_price = rows[0][0]
    high = max(row[1] for row in rows)
    low = min(row[2] for row in rows)
    close = rows[-1][3]
    return {"start": start.isoformat(), "end": end.isoformat(),
            "minutes": minutes, "open": open_price, "high": high, "low": low,
            "close": close, "source": "DHAN_INTRADAY_1M"}
