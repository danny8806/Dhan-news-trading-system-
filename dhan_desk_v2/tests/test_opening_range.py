from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from dhan_desk_v2.opening_range import extract_opening_range

IST=ZoneInfo("Asia/Kolkata")
DAY=date(2026,12,18)
START=datetime(2026,12,18,9,15,tzinfo=IST)


def payload():
    return {"timestamp":[(START-timedelta(minutes=1)).timestamp(),START.timestamp()],
            "open":[99,100],"high":[100,102],"low":[98,99],"close":[99,101]}


def test_completed_first_minute_exact_timestamp_selected():
    result=extract_opening_range(payload(),DAY,START+timedelta(minutes=1))
    assert (str(result["high"]),str(result["low"]))==("102","99")


def test_opening_candle_rejected_before_close_or_when_absent():
    with pytest.raises(ValueError,match="not complete"):
        extract_opening_range(payload(),DAY,START+timedelta(seconds=59))
    with pytest.raises(ValueError,match="Exactly one"):
        extract_opening_range({"timestamp":[],"open":[],"high":[],"low":[],"close":[]},DAY,START+timedelta(minutes=1))


def test_current_dhan_envelope_and_legacy_start_time_are_both_normalized():
    current = {"status": "success", "data": payload()}
    result = extract_opening_range(current, DAY, START + timedelta(minutes=1))
    assert result["high"] == 102

    legacy_epoch = int((START - datetime(1980, 1, 1, 5, 30, tzinfo=IST)).total_seconds())
    legacy = {"start_Time": [legacy_epoch], "open": [100], "high": [102],
              "low": [99], "close": [101]}
    result = extract_opening_range(legacy, DAY, START + timedelta(minutes=1))
    assert result["open"] == 100

