import threading
import time
import pytest
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator


class Ledger:
    def __init__(self):
        self.saved=[]
    def save_tick(self,*args):
        self.saved.append(args)


class Feed:
    def __init__(self,*args): pass
    def configure(self,*args): pass
    def stop(self): pass
    def clear(self): pass


class Api:
    client_id="fixture-client"
    def feed_token(self): return "fixture-token"


def test_dhan_ticks_reach_position_protection_after_1500_until_market_close():
    day=date(2026,12,18)
    ledger=Ledger()
    received=[]
    coordinator=DhanSessionCoordinator(api=Api(),ledger=ledger,feed_factory=Feed,
                                       on_tick_callback=received.append)
    coordinator._session_date=day
    coordinator._mapping={"ABC":{"security_id":"12345"}}
    coordinator._accept_ticks=True
    ist=ZoneInfo("Asia/Kolkata")
    stamps=[
        datetime(2026,12,18,9,14,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,18,9,15,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,18,14,59,59,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,18,15,0,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,18,15,16,59,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,18,15,30,tzinfo=ist).astimezone(timezone.utc),
        datetime(2026,12,17,11,0,tzinfo=ist).astimezone(timezone.utc),
    ]
    for stamp in stamps:
        coordinator.on_tick(Tick("12345",100.0,stamp,generation=1,
                                 received_at=datetime.now(timezone.utc)))
    assert len(received)==4
    assert [row.exchange_time for row in received]==stamps[1:5]
    assert ledger.saved==[]


def test_partial_mapping_starts_feed_for_valid_symbols_only():
    day=date(2026,12,18)
    coordinator=DhanSessionCoordinator(api=Api(),ledger=Ledger(),feed_factory=Feed)
    coordinator.configure(day,
        [{"symbol":"ABC","direction":"LONG"},{"symbol":"BAD","direction":"SHORT"}],
        {"ABC":{"security_id":"12345"}})
    assert coordinator._mapping == {"ABC":{"security_id":"12345"}}
    coordinator.clear_selection()


def test_mapping_refresh_stops_old_candle_worker_before_replacing_it():
    class CandleApi(Api):
        def opening_candle(self, _security_id, _day):
            return {"timestamp": [1797565500], "open": [100], "high": [101],
                    "low": [99], "close": [100.5]}

    coordinator = DhanSessionCoordinator(api=CandleApi(), ledger=Ledger(), feed_factory=Feed,
        clock=lambda: datetime(2026, 12, 18, 8, 30, tzinfo=ZoneInfo("Asia/Kolkata")))
    coordinator.configure(date(2026, 12, 18), [{"symbol": "ABC", "direction": "LONG"}],
                          {"ABC": {"security_id": "1"}})
    old_thread = coordinator._candle_thread
    coordinator.configure(date(2026, 12, 18), [{"symbol": "XYZ", "direction": "SHORT"}],
                          {"XYZ": {"security_id": "2"}})
    assert old_thread is not coordinator._candle_thread
    assert not old_thread.is_alive()
    assert coordinator._mapping == {"XYZ": {"security_id": "2"}}
    coordinator.clear_selection()


def test_opening_candles_fetch_in_parallel_with_rate_limit_and_symbol_isolation():
    day = date(2026, 12, 18)
    ist = ZoneInfo("Asia/Kolkata")
    calls = []
    failed_once = {"2"}
    saved = {}
    active = 0
    max_active = 0
    lock = threading.Lock()

    class CandleApi:
        client_id = "client"

        def feed_token(self):
            return "token"

        def opening_candle(self, security_id, _session_date):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
                calls.append((security_id, time.monotonic()))
            try:
                # Longer than the rate-limit spacing: requests should overlap
                # in flight while their start times remain rate-limited.
                time.sleep(0.05)
                if security_id in failed_once:
                    failed_once.remove(security_id)
                    raise TimeoutError("only symbol B failed")
                return {"timestamp": [1797565500], "open": [100], "high": [101],
                        "low": [99], "close": [100.5]}
            finally:
                with lock:
                    active -= 1

    class CandleLedger:
        def opening_ranges(self, _day):
            return saved

        def save_opening_range(self, _day, symbol, security_id, candle):
            saved[symbol] = {"security_id": security_id, **candle}

    class CandleFeed:
        def __init__(self, *args):
            pass

    coordinator = DhanSessionCoordinator(
        api=CandleApi(), ledger=CandleLedger(), feed_factory=CandleFeed,
        clock=lambda: datetime(2026, 12, 18, 9, 16, 30, tzinfo=ist))
    coordinator._mapping = {
        **{chr(64 + index): {"security_id": str(index)} for index in range(1, 11)},
    }
    stop = threading.Event()
    worker = threading.Thread(target=coordinator._opening_candle_loop, args=(stop, day), daemon=True)
    worker.start()
    deadline = time.monotonic() + 4
    while (len(calls) < 11 or len(saved) < 10) and time.monotonic() < deadline:
        time.sleep(0.01)
    stop.set()
    worker.join(2)
    coordinator._candle_pool.shutdown(wait=True, cancel_futures=True)

    assert {security_id for security_id, _stamp in calls} == {str(index) for index in range(1, 11)}
    assert set(saved) == {chr(64 + index) for index in range(1, 11)}
    first_call_time = calls[0][1]
    first_batch = {security_id for security_id, stamp in calls if stamp < first_call_time + 0.5}
    second_batch = {security_id for security_id, stamp in calls
                    if first_call_time + 0.9 <= stamp < first_call_time + 1.5}
    retry_batch = {security_id for security_id, stamp in calls if stamp >= first_call_time + 1.8}
    assert first_batch == {str(index) for index in range(1, 6)}
    assert second_batch == {str(index) for index in range(6, 11)}
    assert retry_batch == {"2"}
    assert max_active >= 2
    assert not worker.is_alive()
