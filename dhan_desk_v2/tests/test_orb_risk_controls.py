from datetime import date, datetime, timedelta, timezone
from dataclasses import replace
from decimal import Decimal
from threading import Event
from collections import Counter
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from dhan_desk_v2.backtest import simulate_protective_exit
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.opening_range import extract_closed_candles, extract_opening_range
from dhan_desk_v2.risk import (exit_reason, initial_protective_stop,
                               update_from_completed_candle)
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.dhan_api import DhanApi

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)


def payload(minutes):
    start = datetime(2026, 12, 18, 3, 45, tzinfo=timezone.utc).timestamp()
    return {"timestamp": [int(start + 60 * i) for i in range(minutes)],
            "open": [100 + i for i in range(minutes)],
            "high": [101 + i for i in range(minutes)],
            "low": [99 + i for i in range(minutes)],
            "close": [100.5 + i for i in range(minutes)]}


@pytest.mark.parametrize("minutes", [1, 2, 3, 5])
def test_selected_orb_aggregates_exact_first_n_candles(minutes):
    result = extract_opening_range(payload(minutes), DAY,
        datetime(2026, 12, 18, 9, 15 + minutes, 1, tzinfo=IST), minutes)
    assert result["minutes"] == minutes
    assert result["open"] == Decimal("100")
    assert result["high"] == Decimal(str(101 + minutes - 1))
    assert result["low"] == Decimal("99")
    assert result["close"] == Decimal(str(100.5 + minutes - 1))


@pytest.mark.parametrize("minutes", [1, 2, 3, 5])
def test_orb_cannot_be_used_before_full_window_or_with_missing_candle(minutes):
    with pytest.raises(ValueError, match="not complete"):
        extract_opening_range(payload(minutes), DAY,
            datetime(2026, 12, 18, 9, 15 + minutes - 1, 59, tzinfo=IST), minutes)
    if minutes > 1:
        broken = payload(minutes)
        for values in broken.values():
            del values[1]
        with pytest.raises(ValueError, match="aligned|consecutive"):
            extract_opening_range(broken, DAY,
                datetime(2026, 12, 18, 9, 15 + minutes, 1, tzinfo=IST), minutes)


@pytest.mark.parametrize("minutes", [1, 2, 3, 5])
def test_runtime_releases_entry_only_after_selected_orb_window(minutes):
    now = [datetime(2026, 12, 18, 9, 14 + minutes, 59, tzinfo=IST)]
    settings = DeskSettings(orb_minutes=minutes, quantity=1)
    broker = Broker()
    runtime = DhanExecutionRuntime(broker=broker, store=Store(),
        readiness=lambda: dict.fromkeys(("dhan_authenticated", "mapping_fresh",
            "opening_candle_complete", "live_switch"), True),
        settings=lambda: settings, clock=lambda: now[0])
    opening = extract_opening_range(payload(minutes), DAY,
        datetime(2026, 12, 18, 9, 15 + minutes, 1, tzinfo=IST), minutes)
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "101"}}, {"ABC": opening})
    try:
        def tick(price):
            stamp = now[0].astimezone(timezone.utc)
            return runtime.on_tick(Tick("101", price, stamp, 1, stamp))
        tick(Decimal("100"))
        assert tick(opening["high"] + 1) == []
        assert not broker.calls
        now[0] = now[0].replace(minute=15 + minutes, second=1)
        tick(Decimal("100"))
        result = tick(opening["high"] + 1)
        assert result[0]["status"] == "ACKNOWLEDGED"
        assert len(broker.calls) == 1
    finally:
        runtime.stop()


@pytest.mark.parametrize("minutes", [1, 2, 3, 5])
def test_trailing_interval_aggregates_only_complete_candles(minutes):
    raw = payload(15)
    now = datetime(2026, 12, 18, 9, 30, 3, tzinfo=IST)
    bars = extract_closed_candles(raw, DAY, now, minutes)
    assert bars
    assert all(row["minutes"] == minutes for row in bars)
    assert all(row["source"] == "DHAN_INTRADAY_1M" for row in bars)
    assert all(datetime.fromisoformat(row["end"]) <= now.replace(second=0)
               for row in bars)
    assert all(row["close"] == Decimal(str(100.5 + int(
        (datetime.fromisoformat(row["end"]).minute - 16) / 1)))
               for row in bars)


def test_independent_long_short_fixed_stops_and_opposite_orb_combine_tighter():
    settings = DeskSettings(fixed_stop_enabled=True, opposite_orb_stop_enabled=True,
        long_stop_percent=Decimal("1"), short_stop_percent=Decimal("2")).validate()
    # Fixed stop rounded toward market; the opposite ORB boundary is farther away.
    from dhan_desk_v2.domain import stop_price
    long_fixed = stop_price(direction="LONG", fill=Decimal("100"), mode="PERCENT",
        percent=settings.long_stop_percent, orb_high=Decimal("105"), orb_low=Decimal("95"))
    short_fixed = stop_price(direction="SHORT", fill=Decimal("100"), mode="PERCENT",
        percent=settings.short_stop_percent, orb_high=Decimal("105"), orb_low=Decimal("95"))
    assert long_fixed == Decimal("99.00")
    assert short_fixed == Decimal("102.00")
    assert initial_protective_stop(direction="LONG", fill=Decimal("100"),
        opening_high=Decimal("105"), opening_low=Decimal("95"), settings=settings,
        tick_size=Decimal("0.05")) == Decimal("99.00")
    assert initial_protective_stop(direction="SHORT", fill=Decimal("100"),
        opening_high=Decimal("105"), opening_low=Decimal("95"), settings=settings,
        tick_size=Decimal("0.05")) == Decimal("102.00")


def test_breakeven_and_staged_trailing_use_close_not_intrabar_extreme():
    config = DeskSettings(trailing_stop_enabled=True, trail_stage_enabled=True,
        long_trail_percent=Decimal("1"), short_trail_percent=Decimal("1"),
        long_trail_stage2_percent=Decimal("0.5"), short_trail_stage2_percent=Decimal("0.5"),
        trail_stage2_activation_percent=Decimal("1"), break_even_enabled=True,
        break_even_percent=Decimal("1")).validate()
    state = update_from_completed_candle(direction="LONG", fill=Decimal("100"),
        current_stop=None, favorable_extreme=None, trail_stage=0,
        high=Decimal("101.20"), low=Decimal("100.10"), close=Decimal("100.80"),
        settings=config, tick_size=Decimal("0.05"))
    # A high above +1% does not activate stage 2 when the closed candle
    # finishes below the +1% threshold.
    assert state.trail_stage == 1
    assert state.favorable_extreme == Decimal("100.80")
    assert state.stop_price == Decimal("99.7920")  # 100.80 * 0.99, unrounded.
    # A subsequent adverse completed candle cannot move the stop backward.
    later = update_from_completed_candle(direction="LONG", fill=Decimal("100"),
        current_stop=state.stop_price, favorable_extreme=state.favorable_extreme,
        trail_stage=state.trail_stage, high=Decimal("100.80"), low=Decimal("100.20"),
        close=Decimal("100.40"), settings=config, tick_size=Decimal("0.05"))
    assert later.stop_price == state.stop_price


def test_short_trail_uses_short_values_and_tightens_monotonically():
    config = DeskSettings(trailing_stop_enabled=True, trail_stage_enabled=False,
        long_trail_percent=Decimal("2"), short_trail_percent=Decimal("0.5")).validate()
    state = update_from_completed_candle(direction="SHORT", fill=Decimal("100"),
        current_stop=None, favorable_extreme=None, trail_stage=0,
        high=Decimal("100.2"), low=Decimal("99"), close=Decimal("99.4"),
        settings=config, tick_size=Decimal("0.05"))
    assert state.stop_price == Decimal("99.8970")  # 99.4 * 1.005, unrounded.
    assert exit_reason(direction="SHORT", price=Decimal("99.90"), stop=state.stop_price,
                       target=None) == "STOP_LOSS"


def test_exit_tie_break_is_stop_first_and_gap_through_is_backtestable():
    assert exit_reason(direction="LONG", price=Decimal("100"), stop=Decimal("100"),
                       target=Decimal("100")) == "STOP_LOSS"
    config = DeskSettings(trailing_stop_enabled=False).validate()
    result = simulate_protective_exit(direction="LONG", entry=Decimal("100"),
        opening_high=Decimal("102"), opening_low=Decimal("98"), settings=config,
        candles=[{"open": "98", "high": "100", "low": "97", "close": "99"}],
        initial_stop=Decimal("99"))
    assert result["reason"] == "STOP_LOSS"
    assert result["exit_price"] == Decimal("98")


class Store:
    def __init__(self):
        self.positions = []
        self.persisted = []
    def open_positions(self, _day): return list(self.positions)
    def reserve_intent(self, _record): return True
    def update_intent(self, *_args): pass
    def confirm_position(self, _intent, position):
        self.positions = [row for row in self.positions if row.position_id != position.position_id]
        self.positions.append(position)
    def update_position_state(self, position_id, stop, favorable, stage, index, candle, entry):
        self.persisted.append(candle)
        self.positions = [
            replace(row, stop_price=stop, favorable_extreme=favorable, trail_stage=stage,
                    entry_bar_index=index, last_processed_candle=candle, entry_at=entry)
            if row.position_id == position_id else row for row in self.positions]


class Broker:
    def __init__(self): self.calls = []
    def market_order(self, **kwargs):
        self.calls.append(kwargs)
        return {"orderId": str(len(self.calls))}


def test_live_runtime_uses_dhan_closed_bars_once_and_persists_cursor():
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    store = Store()
    settings = DeskSettings(trailing_stop_enabled=True, trail_stage_enabled=True,
        long_trail_percent=Decimal("1"), long_trail_stage2_percent=Decimal("0.5"),
        trail_stage2_activation_percent=Decimal("1"), break_even_enabled=True).validate()
    candle_payload = payload(8)
    runtime = DhanExecutionRuntime(broker=Broker(), store=store,
        readiness=lambda: {"dhan_authenticated": True, "ledger_healthy": True,
                          "mapping_fresh": True, "opening_candle_complete": True,
                          "live_switch": True}, settings=lambda: settings,
        clock=lambda: clock[0], candle_fetcher=lambda *_args, **_kwargs: candle_payload)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "101", "tick_size": "0.05"}})
    position = runtime.confirm_fill(intent_id="entry", position_id="p1", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
    assert position.stop_price is None  # Trailing alone starts after a completed bar.
    assert position.trail_stage == 0
    # confirm_fill occurs at 09:20. At 09:22:03 the final complete 1m candle
    # may be consumed; its close, not its high, drives the state.
    clock[0] = datetime(2026, 12, 18, 9, 22, 3, tzinfo=IST)
    result = runtime.on_timer()
    assert result and result[-1]["status"] == "UPDATED"
    assert runtime._positions["ABC"].trail_stage == 2
    assert runtime._positions["ABC"].favorable_extreme == Decimal("106.5")
    assert runtime._positions["ABC"].last_processed_candle is not None
    assert store.persisted
    prior_cursor = runtime._positions["ABC"].last_processed_candle
    runtime.stop()
    restarted = DhanExecutionRuntime(broker=Broker(), store=store, readiness=lambda: {},
        settings=lambda: settings, clock=lambda: clock[0],
        candle_fetcher=lambda *_args, **_kwargs: candle_payload)
    restarted.load_session(DAY, [], {"ABC": {"security_id": "101"}})
    assert restarted.on_timer() == []
    assert restarted._positions["ABC"].last_processed_candle == prior_cursor
    assert len(store.persisted) == 2
    restarted.stop()


def test_candle_fetch_failure_does_not_advance_position_cursor():
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    store = Store()
    settings = DeskSettings(trailing_stop_enabled=True).validate()
    def fail_fetch(*_args, **_kwargs):
        raise RuntimeError("temporary candle fetch failure")
    runtime = DhanExecutionRuntime(broker=Broker(), store=store,
        readiness=lambda: {}, settings=lambda: settings, clock=lambda: clock[0],
        candle_fetcher=fail_fetch)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "101"}})
    runtime.confirm_fill(intent_id="entry", position_id="p1", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
    clock[0] = datetime(2026, 12, 18, 9, 22, 3, tzinfo=IST)
    result = runtime.on_timer()
    assert result[0]["status"] == "RETRY"
    assert runtime._positions["ABC"].last_processed_candle is None
    assert store.persisted == []
    runtime.stop()


def test_historical_price_does_not_send_order_and_current_tick_uses_local_stop():
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    store = Store()
    broker = Broker()
    candles = payload(8)
    candles["open"][5] = 98
    candles["high"][5] = 100
    candles["low"][5] = 97
    candles["close"][5] = 98
    settings = DeskSettings(fixed_stop_enabled=True, stop_mode="PERCENT",
        stop_percent=Decimal("1")).validate()
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True, "ledger_healthy": True},
        settings=lambda: settings, clock=lambda: clock[0],
        candle_fetcher=lambda *_args, **_kwargs: candles)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "101"}})
    position = runtime.confirm_fill(intent_id="entry", position_id="p1", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
    assert position.stop_price == Decimal("99.00")
    clock[0] = datetime(2026, 12, 18, 9, 22, 3, tzinfo=IST)
    assert runtime.on_timer() == []
    assert broker.calls == []
    stamp = clock[0].astimezone(timezone.utc)
    result = runtime.on_tick(Tick("101", 98.0, stamp, 1, stamp))
    assert any(row.get("reason") == "STOP_LOSS" for row in result)
    assert broker.calls and broker.calls[0]["direction"] == "SHORT"
    runtime.stop()


def test_two_minute_orb_ignores_cached_one_minute_range():
    now = datetime(2026, 12, 18, 9, 17, 5, tzinfo=IST)
    stamp = now.astimezone(timezone.utc)
    broker = Broker()
    runtime = DhanExecutionRuntime(broker=broker, store=Store(),
        readiness=lambda: dict.fromkeys(
            ("dhan_authenticated", "mapping_fresh", "opening_candle_complete", "live_switch"), True),
        settings=lambda: DeskSettings(orb_minutes=2, quantity=3), clock=lambda: now)
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "SHORT"}],
        {"ABC": {"security_id": "101"}}, {"ABC": {"minutes": 1, "high": 101, "low": 99}})
    runtime.on_tick(Tick("101", 100.0, stamp, 1, stamp))
    assert runtime.on_tick(Tick("101", 98.5, stamp, 1, stamp)) == []
    runtime.set_opening_range("ABC", {"minutes": 2, "high": 103, "low": 98})
    runtime.on_tick(Tick("101", 100.0, stamp, 1, stamp))
    assert runtime.on_tick(Tick("101", 97.5, stamp, 1, stamp))[0]["status"] == "ACKNOWLEDGED"
    assert [(row["direction"], row["quantity"]) for row in broker.calls] == [("SHORT", 3)]
    runtime.stop()


@pytest.mark.parametrize("trailing_interval", [0, 1, 2, 3, 5])
def test_independent_intervals_do_not_use_entry_partial_candle(trailing_interval):
    config = DeskSettings(orb_minutes=2, trailing_candle_minutes=trailing_interval,
                          trailing_stop_enabled=True)
    interval = trailing_interval or 2
    opened = datetime(2026, 12, 18, 9, 15, tzinfo=IST)
    clock = [opened + timedelta(minutes=2, seconds=15)]
    request = []
    def fetch(security_id, session, *, interval):
        request.append((security_id, session, interval))
        return payload(18)
    runtime = DhanExecutionRuntime(broker=Broker(), store=Store(), readiness=lambda: {},
        settings=lambda: config, clock=lambda: clock[0], candle_fetcher=fetch)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "101"}})
    runtime.confirm_fill(intent_id="entry", position_id="pos", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
    first_start = opened + timedelta(minutes=((2 // interval) + 1) * interval)
    first_end = first_start + timedelta(minutes=interval)
    clock[0] = first_end + timedelta(seconds=2)
    assert runtime.on_timer() == [] and request == []
    clock[0] += timedelta(seconds=1)
    result = runtime.on_timer()
    assert request == [("101", DAY.isoformat(), 1)]
    assert [row["last_processed_candle"] for row in result] == [first_start.isoformat()]
    runtime.stop()


def test_missing_middle_candle_retries_before_advancing(monkeypatch):
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    monotonic_clock = [100.0]
    monkeypatch.setattr("dhan_desk_v2.runtime.monotonic", lambda: monotonic_clock[0])
    full = payload(9)
    data = [{key: values[:6] + values[7:] for key, values in full.items()}]
    store = Store()
    runtime = DhanExecutionRuntime(broker=Broker(), store=store, readiness=lambda: {},
        settings=lambda: DeskSettings(trailing_stop_enabled=True), clock=lambda: clock[0],
        candle_fetcher=lambda *_args, **_kwargs: data[0])
    runtime.load_session(DAY, [], {"ABC": {"security_id": "101"}})
    fill_args = dict(intent_id="entry", position_id="pos", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG",
        average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
    runtime.confirm_fill(quantity=1, **fill_args)
    clock[0] = datetime(2026, 12, 18, 9, 23, 3, tzinfo=IST)
    assert [row["status"] for row in runtime.on_timer()] == ["UPDATED", "RETRY"]
    assert store.persisted == ["2026-12-18T09:20:00+05:30"]
    partial_fill = runtime.confirm_fill(quantity=2, **fill_args)
    assert partial_fill.last_processed_candle == store.persisted[0]
    assert runtime.on_timer() == []
    data[0] = full
    monotonic_clock[0] += 1
    assert [row["status"] for row in runtime.on_timer()] == ["UPDATED", "UPDATED"]
    assert [datetime.fromisoformat(stamp).minute for stamp in store.persisted] == [20, 21, 22]
    runtime.stop()


def test_slow_candle_read_cannot_delay_eod_exit():
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    fetching, release, sent = Event(), Event(), Event()
    def slow_fetch(*_args, **_kwargs):
        fetching.set()
        release.wait(timeout=5)
        return payload(8)
    class SignallingBroker(Broker):
        def market_order(self, **kwargs):
            result = super().market_order(**kwargs)
            sent.set()
            return result
    broker = SignallingBroker()
    runtime = DhanExecutionRuntime(broker=broker, store=Store(),
        readiness=lambda: {"dhan_authenticated": True, "ledger_healthy": True},
        settings=lambda: DeskSettings(trailing_stop_enabled=True, eod_time="09:30"),
        clock=lambda: now[0], candle_fetcher=slow_fetch, async_orders=True)
    try:
        runtime.load_session(DAY, [], {"ABC": {"security_id": "101"}})
        runtime.confirm_fill(intent_id="entry", position_id="pos", session_date=DAY,
            symbol="ABC", security_id="101", direction="LONG", quantity=1,
            average_fill=Decimal("100"), opening_high=Decimal("101"), opening_low=Decimal("99"))
        now[0] += timedelta(minutes=1, seconds=3)
        runtime.on_timer()
        assert fetching.wait(timeout=2)
        now[0] = now[0].replace(minute=30)
        result = runtime.on_timer()
        assert result[0]["reason"] == "EOD"
        assert sent.wait(timeout=2)
        assert broker.calls[0]["direction"] == "SHORT"
    finally:
        release.set()
        runtime.stop()


@pytest.mark.parametrize("minutes", [1, 2])
@pytest.mark.parametrize("side", ["LONG", "SHORT"])
@pytest.mark.parametrize("size_mode", ["QUANTITY", "CAPITAL"])
@pytest.mark.parametrize("trigger", ["SIGNAL_DIRECTION", "FIRST_CROSS_ANY_DIRECTION"])
@pytest.mark.parametrize("mode", [
    "OFF", "FIXED", "OPPOSITE", "TRAIL", "STAGED", "BREAKEVEN", "TARGET", "COMBINED",
])
def test_settings_execution_matrix(minutes, side, size_mode, trigger, mode):
    long = side == "LONG"
    opposite = "SHORT" if long else "LONG"
    entry = Decimal("102.50" if long else "97.50")
    now = [datetime(2026, 12, 18, 9, 18, tzinfo=IST)]
    flags = {
        "fixed_stop_enabled": mode in {"FIXED", "COMBINED"},
        "opposite_orb_stop_enabled": mode in {"OPPOSITE", "COMBINED"},
        "trailing_stop_enabled": mode in {"TRAIL", "STAGED", "COMBINED"},
        "trail_stage_enabled": mode in {"STAGED", "COMBINED"},
        "break_even_enabled": mode in {"BREAKEVEN", "COMBINED"},
        "target_enabled": mode in {"TARGET", "COMBINED"},
    }
    settings = DeskSettings(orb_minutes=minutes, trailing_candle_minutes=1,
        size_mode=size_mode, quantity=7, capital_per_stock=Decimal("100000"),
        trigger_mode=trigger, eod_time="15:17", long_stop_percent=Decimal("1.25"),
        short_stop_percent=Decimal("1.50"), long_trail_percent=Decimal("1.25"),
        short_trail_percent=Decimal("1.50"), long_trail_stage2_percent=Decimal("0.50"),
        short_trail_stage2_percent=Decimal("0.75"),
        target_percent=Decimal("2.25" if mode == "TARGET" else "10"), **flags)
    store, broker = Store(), Broker()
    candles = payload(5)
    close = 105 if long else 95
    for name, val in (("open", close), ("high", close + 1), ("low", close - 1), ("close", close)):
        candles[name][3] = val
    for name, val in (("open", 100), ("high", 102), ("low", 98), ("close", 100)):
        for i in range(minutes):
            candles[name][i] = val
    opening = extract_opening_range(candles, DAY, now[0], minutes)
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: dict.fromkeys(("dhan_authenticated", "ledger_healthy",
            "mapping_fresh", "opening_candle_complete", "live_switch"), True),
        settings=lambda: settings, clock=lambda: now[0],
        candle_fetcher=lambda *_args, **_kwargs: candles)
    signal = side if trigger == "SIGNAL_DIRECTION" else opposite
    runtime.load_session(DAY, [{"symbol":"ABC","direction":signal}],
        {"ABC":{"security_id":"101","tick_size":"0.05"}}, {"ABC":opening})
    def tick(price):
        stamp = now[0].astimezone(timezone.utc)
        return runtime.on_tick(Tick("101", float(price), stamp, 1, stamp))
    try:
        tick(100)
        assert tick(entry)[0]["status"] == "ACKNOWLEDGED"
        qty = 7 if size_mode == "QUANTITY" else 975 if long else 1025
        assert [(row["direction"], row["quantity"]) for row in broker.calls] == [(side, qty)]
        runtime.confirm_fill(intent_id="entry", position_id="pos", session_date=DAY,
            symbol="ABC", security_id="101", direction=side, quantity=qty,
            average_fill=entry, opening_high=opening["high"], opening_low=opening["low"])
        now[0] = now[0].replace(minute=19, second=3)
        runtime.on_timer()
        position = runtime._positions["ABC"]
        if mode == "OFF":
            assert position.stop_price is None and position.target_price is None
            assert tick(80 if long else 120) == []
            now[0] = now[0].replace(hour=15, minute=16, second=59)
            assert runtime.on_timer() == []
            now[0] += timedelta(seconds=1)
            result = runtime.on_timer()
            reason = "EOD"
        elif mode == "TARGET":
            price = Decimal("104.80625" if long else "95.30625")
            assert position.stop_price is None and position.target_price == price
            result, reason = tick(price), "TARGET"
        else:
            prices = {"FIXED": ("101.21875","98.9625"), "OPPOSITE": ("98","102"),
                      "TRAIL": ("103.6875","96.425"), "STAGED": ("104.475","95.7125"),
                      "BREAKEVEN": ("102.50","97.50"), "COMBINED": ("104.475","95.7125")}
            price = Decimal(prices[mode][not long])
            assert position.stop_price == price
            assert len(broker.calls) == 1
            result, reason = tick(price), "STOP_LOSS"
        assert result[0]["reason"] == reason
        assert [(row["direction"], row["quantity"]) for row in broker.calls] == [
            (side, qty), (opposite, qty)]
    finally:
        runtime.stop()


@pytest.mark.parametrize("minutes, cutoff", [(1,17), (2,17), (2,18)])
def test_entry_cutoff_uses_saved_exit_time_even_for_delayed_tick(minutes, cutoff):
    now = datetime(2026, 12, 18, 9, cutoff, tzinfo=IST)
    broker = Broker()
    runtime = DhanExecutionRuntime(broker=broker, store=Store(),
        readiness=lambda: dict.fromkeys(("dhan_authenticated", "mapping_fresh",
            "opening_candle_complete", "live_switch"), True),
        settings=lambda: DeskSettings(orb_minutes=minutes, eod_time=f"09:{cutoff}"),
        clock=lambda: now)
    runtime.load_session(DAY, [{"symbol":"ABC","direction":"LONG"}],
        {"ABC":{"security_id":"101"}}, {"ABC":{"high":102,"low":98,"minutes":minutes}})
    stamp = now.astimezone(timezone.utc)
    before = stamp - timedelta(seconds=1)
    runtime.on_tick(Tick("101", 100, before, 1, stamp))
    assert runtime.on_tick(Tick("101", 103, before, 1, stamp)) == []
    assert runtime.on_tick(Tick("101", 100, stamp, 1, stamp)) == []
    assert runtime.on_tick(Tick("101", 103, stamp, 1, stamp)) == []
    assert not broker.calls
    runtime.stop()


def test_conflicting_duplicate_candle_is_not_used_to_update_stop():
    feed = payload(4)
    for key, values in feed.items():
        values.append(values[1] + (5 if key == "high" else 0))
    now = datetime(2026, 12, 18, 9, 19, 3, tzinfo=IST)
    bars = extract_closed_candles(feed, DAY, now, 2)
    assert [bar["start"] for bar in bars] == ["2026-12-18T09:17:00+05:30"]


@pytest.mark.parametrize("change", ["cutoff", "settings"])
def test_queued_entry_is_revalidated_before_broker_send(change, monkeypatch):
    monkeypatch.setenv("DHAN_ORDER_WORKERS", "1")
    now = [datetime(2026, 12, 18, 9, 19, tzinfo=IST)]
    settings = [DeskSettings(orb_minutes=2, eod_time="09:20")]
    broker = Broker()
    states = []
    class TrackingStore(Store):
        def update_intent(self, intent_id, status, detail):
            states.append((status, detail))
    runtime = DhanExecutionRuntime(broker=broker, store=TrackingStore(),
        readiness=lambda: dict.fromkeys(("dhan_authenticated", "mapping_fresh",
            "opening_candle_complete", "live_switch"), True),
        settings=lambda: settings[0], clock=lambda: now[0], async_orders=True)
    release = Event()
    runtime._order_pool.submit(release.wait, 5)
    try:
        runtime.load_session(DAY, [{"symbol":"ABC","direction":"LONG"}],
            {"ABC":{"security_id":"101"}}, {"ABC":{"high":102,"low":98,"minutes":2}})
        stamp = now[0].astimezone(timezone.utc)
        runtime.on_tick(Tick("101", 100, stamp, 1, stamp))
        assert runtime.on_tick(Tick("101", 103, stamp, 1, stamp))[0]["status"] == "QUEUED"
        if change == "cutoff":
            now[0] = now[0].replace(minute=20)
        else:
            settings[0] = replace(settings[0], quantity=99)
            runtime.invalidate_settings_cache()
        release.set()
        runtime._order_pool.submit(lambda: None).result(timeout=3)
        assert [status for status, _ in states] == ["BLOCKED_BEFORE_SEND"]
        assert not broker.calls
    finally:
        release.set()
        runtime.stop()


def test_saved_position_policy_protects_exit_when_global_settings_cannot_load():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    broker, store = Broker(), Store()
    def offline_settings():
        raise RuntimeError("settings unavailable")
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated":True, "ledger_healthy":True},
        settings=lambda: DeskSettings(fixed_stop_enabled=True), clock=lambda: now)
    runtime.load_session(DAY, [], {"ABC":{"security_id":"101"}})
    runtime.confirm_fill(intent_id="entry", position_id="pos", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("102"), opening_low=Decimal("98"))
    runtime.settings_provider = offline_settings
    runtime.invalidate_settings_cache()
    try:
        stamp = now.astimezone(timezone.utc)
        exit_result = runtime.on_tick(Tick("101", 98, stamp, 1, stamp))
        assert exit_result[0]["reason"] == "STOP_LOSS"
        assert [(row["direction"],row["quantity"]) for row in broker.calls] == [("SHORT",1)]
    finally:
        runtime.stop()


def test_legacy_position_with_1520_exit_is_managed_at_1517():
    opening = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    now = [opening]
    store = Store()
    runtime = DhanExecutionRuntime(broker=Broker(), store=store,
        readiness=lambda: {"dhan_authenticated":True, "ledger_healthy":True},
        settings=lambda: DeskSettings(), clock=lambda: now[0])
    runtime.load_session(DAY, [], {"ABC":{"security_id":"101"}})
    current = runtime.confirm_fill(intent_id="entry", position_id="pos", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG", quantity=1,
        average_fill=Decimal("100"), opening_high=Decimal("102"), opening_low=Decimal("98"))
    store.positions = [replace(current, risk_settings={**current.risk_settings, "eod_time":"15:20"})]
    runtime.refresh_positions()
    try:
        now[0] = opening.replace(hour=15, minute=16, second=59)
        assert runtime.on_timer() == []
        now[0] += timedelta(seconds=1)
        assert runtime.on_timer()[0]["reason"] == "EOD"
    finally:
        runtime.stop()


@pytest.mark.parametrize("count", [10, 25])
def test_every_minute_trailing_shares_five_request_budget_with_opening_and_ltp(count, monkeypatch):
    class RequestClock:
        value = 10.0
        def monotonic(self):
            return self.value
        def sleep(self, seconds):
            self.value += max(0, seconds)
    timer = RequestClock()
    monkeypatch.setattr("dhan_desk_v2.dhan_api.time", timer)
    starts = []
    candles = payload(8)
    class FakeTransport:
        def request(self, method, url, **kwargs):
            starts.append((timer.monotonic(), url, kwargs.get("json") or {}))
            body = candles if url.endswith("/charts/intraday") else {"data":{"NSE_EQ":{}}}
            return SimpleNamespace(status_code=200, json=lambda:body, raise_for_status=lambda:None)
    api = DhanApi("fixture", "fixture", "JBSWY3DPEHPK3PXP", FakeTransport())
    api._token = "dry-token"
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    settings = DeskSettings(orb_minutes=2, trailing_candle_minutes=1, trailing_stop_enabled=True)
    store, broker = Store(), Broker()
    runtime = DhanExecutionRuntime(broker=broker, store=store, readiness=lambda:{},
        settings=lambda:settings, clock=lambda:now[0], candle_fetcher=api.intraday_candles)
    mapping = {f"S{i}":{"security_id":str(100+i)} for i in range(count)}
    runtime.load_session(DAY, [], mapping)
    try:
        for symbol, row in mapping.items():
            runtime.confirm_fill(intent_id=f"entry-{symbol}", position_id=f"pos-{symbol}",
                session_date=DAY, symbol=symbol, security_id=row["security_id"],
                direction="LONG", quantity=1, average_fill=Decimal("100"),
                opening_high=Decimal("102"), opening_low=Decimal("98"))
        api.opening_candle("999",DAY.isoformat())
        api.ltp(["999"])
        for minute in (21,22):
            now[0] = now[0].replace(minute=minute, second=2)
            assert runtime.on_timer() == []
            now[0] += timedelta(seconds=1)
            for _ in range((count+4)//5):
                assert all(row["status"]=="UPDATED" for row in runtime.on_timer())
            assert runtime.on_timer() == []
            assert all(p.last_processed_candle == now[0].replace(
                minute=minute-1, second=0).isoformat() for p in store.positions)
        assert Counter(row[2]["securityId"] for row in starts if "securityId" in row[2]) == {
            **{str(100+i):2 for i in range(count)}, "999":1}
        assert len(starts) == 2*count+2
        assert all(b[0]-a[0] >= .199999 for a,b in zip(starts,starts[1:]))
        assert all(starts[i+5][0]-starts[i][0] >= .99999 for i in range(len(starts)-5))
        assert broker.calls == []
        print(f"{count} stocks: two closed minutes processed once each; {len(starts)} shared data requests, spacing >=0.2s")
    finally:
        runtime.stop()


def test_slow_symbol_does_not_delay_other_trailing_updates_in_batch():
    started, release, healthy_saved = Event(), Event(), Event()
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    class TrackingStore(Store):
        def update_position_state(self, *args):
            super().update_position_state(*args)
            if args[0] == "pos-healthy":
                healthy_saved.set()
    def fetch(sid, *args, **kwargs):
        if sid=="101":
            started.set()
            release.wait(timeout=5)
            raise TimeoutError("one candle unavailable")
        return payload(8)
    store = TrackingStore()
    runtime = DhanExecutionRuntime(broker=Broker(), store=store, readiness=lambda:{},
        settings=lambda:DeskSettings(trailing_stop_enabled=True), clock=lambda:now[0],
        candle_fetcher=fetch, async_orders=True)
    mapping={"SLOW":{"security_id":"101"}, **{
        f"OK{i}":{"security_id":str(102+i)} for i in range(5)}}
    runtime.load_session(DAY,[],mapping)
    try:
        for sym,sid,name in [("SLOW","101","slow"), *[
                (f"OK{i}",str(102+i),"healthy" if i==4 else f"healthy{i}") for i in range(5)]]:
            runtime.confirm_fill(intent_id=f"entry-{name}",position_id=f"pos-{name}",
                session_date=DAY,symbol=sym,security_id=sid,direction="LONG",quantity=1,
                average_fill=Decimal("100"),opening_high=Decimal("102"),opening_low=Decimal("98"))
        now[0] = now[0].replace(minute=21,second=3)
        runtime.on_timer()
        assert started.wait(timeout=2)
        assert healthy_saved.wait(timeout=2)
        assert runtime._positions["SLOW"].last_processed_candle is None
        assert runtime._positions["OK4"].last_processed_candle is not None
        release.set()
        outcome=runtime._candle_future.result(timeout=2)
        assert {row["symbol"]:row["status"] for row in outcome} == {
            "SLOW":"RETRY", **{f"OK{i}":"UPDATED" for i in range(5)}}
    finally:
        release.set()
        runtime.stop()
