"""Validation of Dhan's completed 09:15 one-minute candle."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def extract_opening_range(payload: dict, session: date, now: datetime, minutes: int = 1) -> dict:
    if minutes < 1 or minutes > 120:
        raise ValueError("ORB timeframe must be a positive number of minutes")
    start = datetime.combine(session, time(9, 15), IST)
    if now.astimezone(IST) < start + timedelta(minutes=minutes):
        raise ValueError("The selected opening candles are not complete")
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
        if start <= ts < start + timedelta(minutes=minutes):
            matches.append((index, ts))
    if len(matches) != minutes:
        raise ValueError(f"Exactly {minutes} consecutive opening candles are required")
    matches.sort(key=lambda pair: pair[1])
    expected=[start+timedelta(minutes=offset) for offset in range(minutes)]
    if [stamp for _,stamp in matches] != expected:
        raise ValueError(f"Exactly {minutes} consecutive opening candles are required")
    indices=[index for index,_ in matches]
    try:
        rows=[tuple(Decimal(str(data[key][i])) for key in ("open","high","low","close"))
              for i in indices]
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Dhan opening candle OHLC is inconsistent") from None
    for open_price, high, low, close in rows:
        if (not all(x.is_finite() and x > 0 for x in (open_price,high,low,close))
                or low > min(open_price,close) or high < max(open_price,close)
                or low >= high):
            raise ValueError("Dhan opening candle OHLC is inconsistent")
    o=rows[0][0]
    h=max(row[1] for row in rows)
    l=min(row[2] for row in rows)
    c=rows[-1][3]
    if not all(x.is_finite() and x > 0 for x in (o,h,l,c)) or l > min(o,c) or h < max(o,c) or l >= h:
        raise ValueError("Dhan opening candle OHLC is inconsistent")
    return {"start":start.isoformat(),"end":(start+timedelta(minutes=minutes)).isoformat(),
            "open":o,"high":h,"low":l,"close":c,"minutes":minutes,"source":"DHAN_INTRADAY_1M"}
