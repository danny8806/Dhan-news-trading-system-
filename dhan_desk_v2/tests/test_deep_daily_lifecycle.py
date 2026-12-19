"""Deep daily lifecycle, entry-window boundaries and cross-day carry tests."""
from __future__ import annotations

import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)


def ready(**overrides):
    checks = {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch")}
    checks.update(overrides)
    return checks


class Store:
    def __init__(self, positions=None):
        self.lock = threading.Lock()
        self.intents = {}
        self.positions = list(positions or [])

    def reserve_intent(self, record):
        with self.lock:
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = dict(record)
            return True

    def update_intent(self, intent_id, status, detail):
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day=None):
        with self.lock:
            return list(self.positions)

    def confirm_position(self, intent_id, position):
        with self.lock:
            self.positions.append(position)
            self.intents[intent_id]["status"] = "FILLED"


class Broker:
    def __init__(self):
        self.calls = []

    def market_order(self, **payload):
        self.calls.append(payload)
        return {"orderId": f"order-{len(self.calls)}"}


def make_runtime(*, now, store=None, positions=None, settings=None,
                 async_orders=False, broker=None):
    broker = broker or Broker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store or Store(positions), readiness=ready,
        settings=lambda: settings or DeskSettings(quantity=1),
        clock=lambda: now, async_orders=async_orders)
    return runtime, broker


def load_single(runtime, *, signal="LONG", high="101", low="99"):
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": signal}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": high, "low": low}})


@pytest.mark.parametrize("clock_time,entry_allowed", [
    ((9, 15, 59), False),
    ((9, 16, 0), True),
    ((9, 29, 59), True),
    ((9, 30, 0), False),
])
def test_entry_window_exact_boundaries(clock_time, entry_allowed):
    now = datetime(2026, 12, 18, *clock_time, tzinfo=IST)
    runtime, broker = make_runtime(now=now)
    load_single(runtime)
    stamp = now.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    results = runtime.on_tick(Tick("123", 102, stamp, 1, stamp))
    if entry_allowed:
        assert results and results[0]["status"] == "ACKNOWLEDGED"
        assert len(broker.calls) == 1
        assert broker.calls[0]["direction"] == "LONG"
        assert broker.calls[0]["quantity"] == 1
    else:
        assert results == []
        assert broker.calls == []


def test_orb_cross_strict_boundary_and_previous_high_touch():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    runtime, broker = make_runtime(now=now)
    load_single(runtime)
    stamp = now.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    # Closes exactly at ORB high: strict cross requires current > high.
    assert runtime.on_tick(Tick("123", 101, stamp, 1, stamp)) == []
    # Previous == high is allowed; a close above it is the fresh cross.
    results = runtime.on_tick(Tick("123", 101.01, stamp, 1, stamp))
    assert results[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1


def test_generation_change_resets_previous_tick_before_cross():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    runtime, broker = make_runtime(now=now)
    load_single(runtime)
    stamp = now.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    # A reconnect/generation bump makes the stale seed unusable.
    assert runtime.on_tick(Tick("123", 102, stamp, 2, stamp)) == []
    assert broker.calls == []
    runtime.on_tick(Tick("123", 100.5, stamp, 2, stamp))
    results = runtime.on_tick(Tick("123", 103, stamp, 2, stamp))
    assert results[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1


def test_tick_gap_over_five_seconds_resets_cross_but_exact_five_is_fresh():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    first = datetime(2026, 12, 18, 9, 19, 0, tzinfo=IST)

    gap_runtime, gap_broker = make_runtime(now=now)
    load_single(gap_runtime)
    gap_runtime.on_tick(Tick("123", 100.5, first.astimezone(timezone.utc), 1,
                             first.astimezone(timezone.utc)))
    # 5.001s between received timestamps resets the previous price.
    late = (first + timedelta(seconds=5, milliseconds=1)).astimezone(timezone.utc)
    assert gap_runtime.on_tick(Tick("123", 103, late, 1, late)) == []
    assert gap_broker.calls == []
    # Fresh consecutive ticks on the same generation can cross normally.
    t1 = (first + timedelta(seconds=5, milliseconds=5)).astimezone(timezone.utc)
    t2 = (first + timedelta(seconds=5, milliseconds=10)).astimezone(timezone.utc)
    gap_runtime.on_tick(Tick("123", 100.5, t1, 1, t1))
    assert gap_runtime.on_tick(Tick("123", 103, t2, 1, t2))[0]["status"] == "ACKNOWLEDGED"
    assert len(gap_broker.calls) == 1

    exact_runtime, exact_broker = make_runtime(now=now)
    load_single(exact_runtime)
    exact_runtime.on_tick(Tick("123", 100.5, first.astimezone(timezone.utc), 1,
                               first.astimezone(timezone.utc)))
    at_five = (first + timedelta(seconds=5)).astimezone(timezone.utc)
    results = exact_runtime.on_tick(Tick("123", 103, at_five, 1, at_five))
    assert results[0]["status"] == "ACKNOWLEDGED"
    assert len(exact_broker.calls) == 1



@pytest.mark.parametrize("direction,stop,tick_no_exit,tick_exit,exit_side", [
    ("LONG", Decimal("99"), Decimal("99.01"), Decimal("99"), "SHORT"),
    ("SHORT", Decimal("105"), Decimal("104.99"), Decimal("105"), "LONG"),
])
def test_stop_trigger_is_inclusive_at_exact_stop_price(direction, stop,
                                                       tick_no_exit, tick_exit,
                                                       exit_side):
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    position = Position("pos-1", DAY, "ABC", "123", direction, 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), stop)
    runtime, broker = make_runtime(now=now, positions=[position])
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    stamp = now.astimezone(timezone.utc)
    assert runtime.on_tick(Tick("123", tick_no_exit, stamp, 1, stamp)) == []
    assert broker.calls == []
    results = runtime.on_tick(Tick("123", tick_exit, stamp, 1, stamp))
    assert results[0]["status"] == "ACKNOWLEDGED"
    assert results[0]["reason"] == "STOP_LOSS"
    assert broker.calls[0]["direction"] == exit_side
    duplicate = runtime.on_tick(Tick("123", tick_exit, stamp, 1, stamp))
    assert duplicate[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1


def test_eod_tick_reason_precedence_and_timer_never_duplicate_exit():
    position = Position("pos-1", DAY, "ABC", "123", "LONG", 2,
                        Decimal("100"), Decimal("105"), Decimal("95"), Decimal("99"))
    before = datetime(2026, 12, 18, 14, 59, 59, tzinfo=IST)
    runtime_before, broker_before = make_runtime(now=before, positions=[position])
    runtime_before.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    stamp = before.astimezone(timezone.utc)
    stop_result = runtime_before.on_tick(Tick("123", 98, stamp, 1, stamp))
    assert stop_result[0]["reason"] == "STOP_LOSS"
    assert len(broker_before.calls) == 1

    at_eod = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    runtime, broker = make_runtime(now=at_eod, positions=[position])
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    stamp = at_eod.astimezone(timezone.utc)
    tick_result = runtime.on_tick(Tick("123", 98, stamp, 1, stamp))
    assert tick_result[0]["status"] == "ACKNOWLEDGED"
    assert tick_result[0]["reason"] == "EOD"
    assert runtime.on_tick(Tick("123", 98, stamp, 1, stamp))[0]["status"] in {
        "DUPLICATE_OR_ALREADY_RESERVED"}
    timer_result = runtime.on_timer()
    assert timer_result[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1
    assert broker.calls[0]["direction"] == "SHORT"
    assert broker.calls[0]["quantity"] == 2


def test_runtime_readiness_entry_window_and_feed_freshness_boundaries(monkeypatch):
    class Ledger:
        def session(self, day):
            return {"selection": [{"symbol": "ABC", "direction": "LONG"}],
                    "mapping": {"ABC": {"security_id": "123"}}, "locked": True}

        def read_control(self):
            return True

        def opening_ranges(self, day):
            return {"ABC": {"high": "101", "low": "99"}}

    class Coordinator:
        feed_state = "CONNECTED"

        def __init__(self):
            self.age = 10.0

        def snapshot(self):
            return {"last_tick_age_seconds": self.age}

    class Dhan:
        authenticated = True

    coordinator = Coordinator()

    class FakeDateTime(datetime):
        fixed = datetime(2026, 12, 18, 9, 16, tzinfo=IST)

        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return cls.fixed.replace(tzinfo=None)
            return cls.fixed.astimezone(tz)

    monkeypatch.setattr(service, "datetime", FakeDateTime)
    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "dhan", Dhan())
    monkeypatch.setattr(service, "session_coordinator", coordinator)
    monkeypatch.setattr(service, "order_update_state", "CONNECTED")
    monkeypatch.setattr(service, "last_broker_books_monotonic", time.monotonic())
    monkeypatch.setattr(service, "last_broker_books_error", None)

    for clock_time, window in (
            ((9, 15, 59), False), ((9, 16, 0), True),
            ((9, 29, 59), True), ((9, 30, 0), False)):
        FakeDateTime.fixed = datetime(2026, 12, 18, *clock_time, tzinfo=IST)
        checks = service.runtime_readiness()
        assert checks["market_window"] is window, clock_time
        assert checks["mapping_fresh"] is True
        assert checks["opening_candle_complete"] is True
        assert checks["market_feed_fresh"] is True

    # Inside the entry window, fresh feed age is enforced inclusively at 90s.
    FakeDateTime.fixed = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    coordinator.age = 90.0
    assert service.runtime_readiness()["market_feed_fresh"] is True
    coordinator.age = 90.001
    assert service.runtime_readiness()["market_feed_fresh"] is False
    coordinator.age = None
    assert service.runtime_readiness()["market_feed_fresh"] is False
    coordinator.feed_state = "DISCONNECTED"
    coordinator.age = 1.0
    assert service.runtime_readiness()["market_feed_fresh"] is False
    # After the entry window only connection state matters, age is not an entry gate.
    coordinator.feed_state = "CONNECTED"
    coordinator.age = None
    FakeDateTime.fixed = datetime(2026, 12, 18, 9, 30, tzinfo=IST)
    assert service.runtime_readiness()["market_feed_fresh"] is True


class CandleApi:
    client_id = "fixture-client"
    def feed_token(self): return "fixture-token"
    def __init__(self):
        self.calls = []
    def opening_candle(self, security_id, session_date):
        self.calls.append((security_id, session_date))
        start = datetime(2026, 12, 18, 9, 15, tzinfo=IST)
        return {"timestamp": [start.timestamp()], "open": [100], "high": [101],
                "low": [99], "close": [100.5]}


class CandleLedger:
    def __init__(self):
        self.saved = {}
    def opening_ranges(self, day):
        return dict(self.saved)
    def save_opening_range(self, day, symbol, security_id, candle):
        self.saved[symbol] = {"security_id": security_id, **candle}


class NoopFeed:
    def __init__(self, *args): pass
    def configure(self, *args): pass
    def clear(self): pass
    def stop(self): pass


def test_opening_candle_loop_respects_pre_fetch_and_0930_deadlines():
    api = CandleApi()
    ledger = CandleLedger()
    coordinator = DhanSessionCoordinator(
        api=api, ledger=ledger, feed_factory=NoopFeed,
        clock=lambda: datetime(2026, 12, 18, 9, 30, tzinfo=IST))
    coordinator._mapping = {"ABC": {"security_id": "123"}}
    stop = threading.Event()
    coordinator._opening_candle_loop(stop, DAY)
    assert api.calls == [] and ledger.saved == {}

    next_day = DhanSessionCoordinator(
        api=api, ledger=ledger, feed_factory=NoopFeed,
        clock=lambda: datetime(2026, 12, 19, 9, 20, tzinfo=IST))
    next_day._mapping = {"ABC": {"security_id": "123"}}
    next_day._opening_candle_loop(stop, DAY)
    assert api.calls == []

    allowed = DhanSessionCoordinator(
        api=api, ledger=ledger, feed_factory=NoopFeed,
        clock=lambda: datetime(2026, 12, 18, 9, 29, 59, tzinfo=IST))
    allowed._mapping = {"ABC": {"security_id": "123"}}
    allowed._opening_candle_loop(stop, DAY)
    assert api.calls == [("123", DAY.isoformat())]
    assert ledger.saved["ABC"]["high"] == 101
    for item in (coordinator, next_day, allowed):
        item._candle_pool.shutdown(wait=True, cancel_futures=True)


def test_augment_feed_mapping_keeps_valid_cross_day_positions_only(monkeypatch):
    class PositionLedger:
        def list_positions(self):
            return [
                "not-a-row",
                {"symbol": "OLD", "security_id": " 999 ", "direction": "SHORT"},
                {"symbol": "ABC", "security_id": "888", "direction": "LONG"},
                {"symbol": "DUP", "security_id": "999", "direction": "LONG"},
                {"symbol": "BADZERO", "security_id": "0"},
                {"symbol": "BADALPHA", "security_id": "abc"},
                {"symbol": "MISSING", "security_id": ""},
                {"symbol": "WEIRD", "security_id": "777", "direction": "SIDEWAYS"},
            ]

    mapping = {"ABC": {"security_id": "101"}}
    augmented, extras = service._augment_feed_mapping(PositionLedger(), mapping)
    assert augmented == {
        "ABC": {"security_id": "101"},
        "OLD": {"symbol": "OLD", "security_id": "999"},
        "WEIRD": {"symbol": "WEIRD", "security_id": "777"},
    }
    assert extras == [
        {"symbol": "OLD", "direction": "SHORT"},
        {"symbol": "WEIRD", "direction": "LONG"},
    ]
    assert mapping == {"ABC": {"security_id": "101"}}  # input not mutated

    calls = {"runtime": [], "coordinator": []}

    class Runtime:
        def load_session(self, *args):
            calls["runtime"].append(args)

    class Coordinator:
        def configure(self, *args):
            calls["coordinator"].append(args)

    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "session_coordinator", Coordinator())
    selection = [{"symbol": "ABC", "direction": "LONG"}]
    ranges = {"ABC": {"high": "110", "low": "95"}}
    service._apply_session_configuration(PositionLedger(), DAY, selection, mapping, ranges)
    assert calls["runtime"][0][0] == DAY
    assert calls["runtime"][0][1] == selection
    assert calls["runtime"][0][2] == augmented
    assert calls["runtime"][0][3] == ranges
    configured_day, feed_selection, configured_mapping = calls["coordinator"][0]
    assert configured_day == DAY
    assert configured_mapping == augmented
    assert feed_selection == [
        {"symbol": "ABC", "direction": "LONG"},
        {"symbol": "OLD", "direction": "SHORT"},
        {"symbol": "WEIRD", "direction": "LONG"},
    ]
    assert selection == [{"symbol": "ABC", "direction": "LONG"}]


def test_runtime_worker_rest_ltp_fallback_uses_all_open_positions(monkeypatch):
    fixed = datetime(2026, 12, 18, 10, 0, tzinfo=IST)

    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return fixed.replace(tzinfo=None)
            return fixed.astimezone(tz)

    tick_seen = threading.Event()
    recorded = []

    class Runtime:
        def on_timer(self):
            return []

        def on_tick(self, tick):
            recorded.append(tick)
            tick_seen.set()

    class Ledger:
        def __init__(self):
            self.open_days = []

        def open_positions(self, day):
            self.open_days.append(day)
            return [Position("old-pos", date(2026, 12, 17), "OLD", "999",
                             "LONG", 2, Decimal("100"), Decimal("110"),
                             Decimal("95"), Decimal("99"))]

    class Dhan:
        def __init__(self):
            self.ids = []

        def ltp(self, ids):
            self.ids.append(list(ids))
            return {"999": 98.5}

    class Coordinator:
        feed_state = "DISCONNECTED"

    stop = threading.Event()
    ledger = Ledger()
    dhan = Dhan()
    monkeypatch.setattr(service, "datetime", FakeDateTime)
    monkeypatch.setattr(service, "stop_runtime", stop)
    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "dhan", dhan)
    monkeypatch.setattr(service, "session_coordinator", Coordinator())
    monkeypatch.setattr(service, "order_update_state", "DISCONNECTED")
    monkeypatch.setattr(service, "last_book_recovery_poll", time.monotonic())
    monkeypatch.setattr(service, "last_normal_reconcile_poll", time.monotonic())
    monkeypatch.setattr(service, "last_fallback_poll", 0.0)

    worker = threading.Thread(target=service.runtime_worker, daemon=True)
    worker.start()
    try:
        assert tick_seen.wait(3.0), "fallback LTP tick was not applied"
    finally:
        stop.set()
        worker.join(timeout=2)
        assert not worker.is_alive()

    assert ledger.open_days and ledger.open_days[0] is None
    assert dhan.ids == [["999"]]
    assert recorded and recorded[0].security_id == "999"
    assert recorded[0].price == 98.5
