from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from dhan_desk_v2.domain import DeskSettings, stop_price
from dhan_desk_v2.opening_range import extract_opening_range
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)
START = datetime(2026, 12, 18, 9, 15, tzinfo=IST)


def candle_payload(minutes):
    stamps = [(START + timedelta(minutes=i)).timestamp() for i in range(minutes)]
    return {"timestamp": stamps,
            "open": [100 + i for i in range(minutes)],
            "high": [101 + i for i in range(minutes)],
            "low": [99 + i for i in range(minutes)],
            "close": [100 + i for i in range(minutes)]}


@pytest.mark.parametrize("minutes", [1, 2, 3, 5])
def test_orb_aggregates_selected_completed_opening_candles(minutes):
    payload = candle_payload(minutes)
    result = extract_opening_range(payload, DAY, START + timedelta(minutes=minutes), minutes)
    assert result["minutes"] == minutes
    assert result["open"] == Decimal("100")
    assert result["high"] == Decimal(str(100 + minutes))
    assert result["low"] == Decimal("99")
    assert result["close"] == Decimal(str(99 + minutes))


def test_orb_requires_all_selected_bars_and_waits_for_last_bar_close():
    with pytest.raises(ValueError, match="not complete"):
        extract_opening_range(candle_payload(3), DAY, START + timedelta(minutes=2, seconds=59), 3)
    with pytest.raises(ValueError, match="Exactly 3"):
        extract_opening_range(candle_payload(2), DAY, START + timedelta(minutes=3), 3)
    payload = candle_payload(3)
    payload["timestamp"][1] = (START + timedelta(minutes=2)).timestamp()
    with pytest.raises(ValueError, match="consecutive"):
        extract_opening_range(payload, DAY, START + timedelta(minutes=3), 3)
    malformed = candle_payload(2)
    malformed["high"][1] = 100
    with pytest.raises(ValueError, match="OHLC is inconsistent"):
        extract_opening_range(malformed, DAY, START + timedelta(minutes=2), 2)


def test_coordinator_fetch_uses_selected_orb_duration():
    class Api:
        client_id = "test"

        def feed_token(self):
            return "test-token"

        def opening_candle(self, security_id, day):
            assert security_id == "777"
            assert day == DAY.isoformat()
            return candle_payload(3)

    settings = DeskSettings(orb_minutes=3)
    class Feed:
        def __init__(self, *args):
            pass
    coordinator = DhanSessionCoordinator(api=Api(), ledger=object(),
        feed_factory=Feed,
        clock=lambda: START + timedelta(minutes=3), settings_provider=lambda: settings)
    result = coordinator._fetch_opening_candle(__import__("threading").Event(), DAY,
        "ABC", {"security_id": "777"})
    assert result[1]["minutes"] == 3
    assert result[1]["high"] == Decimal("103")


def test_candle_coordinator_refetches_saved_range_when_orb_duration_changes():
    class Api:
        client_id = "test"

        def feed_token(self):
            return "test-token"

        def opening_candle(self, security_id, day):
            return candle_payload(2)

    class Ledger:
        def __init__(self):
            self.ranges = {"ABC": {"minutes": "1", "high": "101", "low": "99"}}

        def opening_ranges(self, day):
            return dict(self.ranges)

        def save_opening_range(self, day, symbol, security_id, candle):
            self.ranges[symbol] = {"security_id": security_id,
                                   **{k: str(v) for k,v in candle.items()}}

    class Feed:
        def __init__(self, *args):
            pass

    settings = DeskSettings(orb_minutes=2)
    ledger = Ledger()
    coordinator = DhanSessionCoordinator(api=Api(), ledger=ledger,
        feed_factory=Feed, clock=lambda: START + timedelta(minutes=2),
        settings_provider=lambda: settings)
    coordinator._mapping = {"ABC": {"security_id": "777"}}
    coordinator._opening_candle_loop(__import__("threading").Event(), DAY)
    assert ledger.ranges["ABC"]["minutes"] == "2"
    coordinator._candle_pool.shutdown(wait=True)


def test_custom_orb_longer_than_15_minutes_is_fetched_after_0930():
    class Api:
        client_id = "test"

        def feed_token(self):
            return "test-token"

        def opening_candle(self, security_id, day):
            assert security_id == "777"
            return candle_payload(16)

    class Ledger:
        def __init__(self):
            self.ranges = {}

        def opening_ranges(self, _day):
            return dict(self.ranges)

        def save_opening_range(self, _day, symbol, security_id, candle):
            self.ranges[symbol] = {"security_id": security_id, **candle}

    class Feed:
        def __init__(self, *args):
            pass

    settings = DeskSettings(orb_minutes=0, orb_custom_minutes=16,
                            entry_start="09:31", entry_end="09:45")
    ledger = Ledger()
    coordinator = DhanSessionCoordinator(api=Api(), ledger=ledger, feed_factory=Feed,
        clock=lambda: START + timedelta(minutes=16), settings_provider=lambda: settings)
    coordinator._mapping = {"ABC": {"security_id": "777"}}
    coordinator._opening_candle_loop(__import__("threading").Event(), DAY)
    assert ledger.ranges["ABC"]["minutes"] == 16
    coordinator._candle_pool.shutdown(wait=True)


def test_stop_combination_selects_tighter_side_and_rounds_to_tick():
    assert stop_price(direction="LONG", fill=Decimal("100"), mode="BOTH",
        percent=Decimal("1"), long_percent=Decimal("1"), short_percent=Decimal("2"),
        orb_high=Decimal("105"), orb_low=Decimal("99.25")) == Decimal("99.25")
    assert stop_price(direction="SHORT", fill=Decimal("100"), mode="BOTH",
        percent=Decimal("1"), long_percent=Decimal("1"), short_percent=Decimal("1"),
        orb_high=Decimal("100.80"), orb_low=Decimal("95")) == Decimal("100.80")
    assert stop_price(direction="LONG", fill=Decimal("100"), mode="PERCENT",
        percent=Decimal("1"), long_percent=Decimal("1"), short_percent=Decimal("1"),
        orb_high=Decimal("105"), orb_low=Decimal("95")) == Decimal("99.00")


def test_initial_stop_rounds_toward_market_on_actual_tick_size():
    assert stop_price(direction="LONG", fill=Decimal("100.01"), mode="PERCENT",
        percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95"),
        tick_size=Decimal("0.05")) == Decimal("99.05")
    assert stop_price(direction="SHORT", fill=Decimal("100.01"), mode="PERCENT",
        percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95"),
        tick_size=Decimal("0.05")) == Decimal("101.00")


def test_entry_window_does_not_use_pre_window_tick_as_cross_baseline():
    store, broker = TrailStore(None), TrailBroker()
    now = [datetime(2026, 12, 18, 9, 20, 1, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True, "mapping_fresh": True,
            "opening_candle_complete": True, "live_switch": True},
        settings=lambda: DeskSettings(entry_start="09:20"), clock=lambda: now[0])
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "777"}},
        {"ABC": {"high": "100", "low": "95", "minutes": 1}})

    def send(at, price):
        stamp = at.astimezone(ZoneInfo("UTC"))
        now[0] = at
        return runtime.on_tick(Tick("777", Decimal(price), stamp, 1, stamp))

    assert send(datetime(2026, 12, 18, 9, 19, 59, tzinfo=IST), "99") == []
    assert send(datetime(2026, 12, 18, 9, 20, 1, tzinfo=IST), "101") == []
    assert send(datetime(2026, 12, 18, 9, 20, 2, tzinfo=IST), "99") == []
    result = send(datetime(2026, 12, 18, 9, 20, 3, tzinfo=IST), "101")
    assert result[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.orders) == 1
    runtime.stop()


@pytest.mark.parametrize("changes", [
    {"entry_start": "09:30", "entry_end": "09:16"},
    {"orb_minutes": 4},
    {"trail_reference": "PRICE"},
    {"same_candle_rule": "RANDOM"},
    {"orb_custom_minutes": 0},
])
def test_invalid_strategy_settings_are_rejected(changes):
    with pytest.raises(ValueError):
        DeskSettings(**changes).validate()


@pytest.mark.parametrize("changes", [
    {"stop_mode": "PERCENT", "long_stop_percent": Decimal("0")},
    {"trail_enabled": True, "short_trail_percent": Decimal("0")},
    {"target_enabled": True, "target_percent": Decimal("0")},
    {"trail_activation": "FAVORABLE_MOVE", "trail_activation_percent": Decimal("0")},
])
def test_enabled_risk_controls_reject_zero_percent(changes):
    with pytest.raises(ValueError):
        DeskSettings(**changes).validate()


class TrailStore:
    def __init__(self, position):
        self.position = position
        self.state = None
        self.intents = {}

    def open_positions(self, day):
        return [] if self.position is None else [self.position]

    def update_position_state(self, position_id, stop_price, favorable_extreme):
        self.state = (stop_price, favorable_extreme)
        if self.position is not None:
            from dataclasses import replace
            self.position = replace(self.position, stop_price=stop_price,
                                    favorable_extreme=favorable_extreme)

    def reserve_intent(self, record):
        if record["intent_id"] in self.intents:
            return False
        self.intents[record["intent_id"]] = dict(record)
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def confirm_position(self, intent_id, position):
        self.position = position


class TrailBroker:
    def __init__(self):
        self.orders = []

    def market_order(self, **kwargs):
        self.orders.append(kwargs)
        return {"orderId": f"exit-{len(self.orders)}"}


def test_full_orb_entry_fill_trail_and_exit_cycle():
    store, broker = TrailStore(None), TrailBroker()
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True, "mapping_fresh": True,
            "opening_candle_complete": True, "live_switch": True},
        settings=lambda: DeskSettings(stop_mode="ORB_HIGH_LOW", trail_enabled=True,
            trail_reference="TICK", long_trail_percent=Decimal("1"), trail_with_orb=True),
        clock=lambda: now[0])
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "777"}},
        {"ABC": {"high": "100", "low": "95", "minutes": 1}})

    def send(price):
        stamp = now[0].astimezone(ZoneInfo("UTC"))
        return runtime.on_tick(Tick("777", Decimal(price), stamp, 1, stamp))

    send("100")
    entry = send("101")
    assert entry[0]["status"] == "ACKNOWLEDGED"
    assert broker.orders[0]["direction"] == "LONG"
    intent_id = entry[0]["intent_id"]
    position = runtime.confirm_fill(intent_id=intent_id, position_id="position-1",
        session_date=DAY, symbol="ABC", security_id="777", direction="LONG",
        quantity=1, average_fill=Decimal("101"), opening_high=Decimal("100"),
        opening_low=Decimal("95"))
    assert position.stop_price == Decimal("95.00")
    assert position.initial_stop_price == Decimal("95.00")

    now[0] = datetime(2026, 12, 18, 9, 20, 1, tzinfo=IST)
    send("104")
    assert store.state == (Decimal("103.00"), Decimal("104"))
    now[0] = datetime(2026, 12, 18, 9, 20, 2, tzinfo=IST)
    exit_result = send("102.90")
    assert exit_result[0]["reason"] == "STOP_LOSS"
    assert len(broker.orders) == 2
    assert broker.orders[1]["direction"] == "SHORT"
    runtime.stop()


def test_tick_trail_tightens_persists_and_exits_on_cross():
    position = Position("p1", DAY, "ABC", "123", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    store, broker = TrailStore(position), TrailBroker()
    now = [datetime(2026, 12, 18, 9, 16, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(trail_enabled=True, trail_reference="TICK",
            long_trail_percent=Decimal("1")), clock=lambda: now[0])
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}})
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("123", Decimal("105"), stamp, 1, stamp))
    assert store.state == (Decimal("103.95"), Decimal("105"))
    now[0] = datetime(2026, 12, 18, 9, 16, 1, tzinfo=IST)
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    result = runtime.on_tick(Tick("123", Decimal("103.90"), stamp, 1, stamp))
    assert result[0]["reason"] == "STOP_LOSS"
    assert len(broker.orders) == 1
    runtime.stop()


def test_candle_close_trail_updates_only_after_candle_completion():
    position = Position("p2", DAY, "XYZ", "456", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    store, broker = TrailStore(position), TrailBroker()
    now = [datetime(2026, 12, 18, 9, 16, 10, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(trail_enabled=True, trail_reference="CLOSE",
            trail_minutes=1, long_trail_percent=Decimal("1")), clock=lambda: now[0])
    runtime.load_session(DAY, [], {"XYZ": {"security_id": "456"}})
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("456", Decimal("105"), stamp, 1, stamp))
    assert store.state == (Decimal("99.00"), Decimal("100"))
    now[0] = datetime(2026, 12, 18, 9, 17, 1, tzinfo=IST)
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("456", Decimal("104.50"), stamp, 1, stamp))
    assert store.state == (Decimal("103.95"), Decimal("105"))
    runtime.stop()


def test_break_even_can_be_enabled_without_trailing():
    position = Position("p3", DAY, "QRS", "789", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    store = TrailStore(position)
    now = datetime(2026, 12, 18, 9, 16, tzinfo=IST)
    runtime = DhanExecutionRuntime(broker=TrailBroker(), store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(break_even_enabled=True,
            break_even_percent=Decimal("0.5")), clock=lambda: now)
    runtime.load_session(DAY, [], {"QRS": {"security_id": "789"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("789", Decimal("101"), stamp, 1, stamp))
    assert store.state == (Decimal("100"), Decimal("100"))
    runtime.stop()


def test_break_even_does_not_change_close_trailing_reference_extreme():
    position = Position("p4", DAY, "TUV", "790", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    store = TrailStore(position)
    now = [datetime(2026, 12, 18, 9, 16, 10, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=TrailBroker(), store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(trail_enabled=True, trail_reference="CLOSE",
            break_even_enabled=True, break_even_percent=Decimal("0.5"),
            long_trail_percent=Decimal("1")), clock=lambda: now[0])
    runtime.load_session(DAY, [], {"TUV": {"security_id": "790"}})
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("790", Decimal("105"), stamp, 1, stamp))
    assert store.state == (Decimal("100"), Decimal("100"))
    now[0] = datetime(2026, 12, 18, 9, 17, 1, tzinfo=IST)
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("790", Decimal("104.50"), stamp, 1, stamp))
    assert store.state == (Decimal("103.95"), Decimal("105"))
    runtime.stop()


def test_trailing_stop_and_extreme_survive_runtime_restart():
    position = Position("p5", DAY, "WXY", "791", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("95"))
    store = TrailStore(position)
    now = [datetime(2026, 12, 18, 9, 16, tzinfo=IST)]
    settings = lambda: DeskSettings(trail_enabled=True, trail_reference="TICK",
        long_trail_percent=Decimal("1"))
    runtime = DhanExecutionRuntime(broker=TrailBroker(), store=store,
        readiness=lambda: {"dhan_authenticated": True}, settings=settings, clock=lambda: now[0])
    runtime.load_session(DAY, [], {"WXY": {"security_id": "791"}})
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("791", Decimal("105"), stamp, 1, stamp))
    runtime.stop()

    restarted = DhanExecutionRuntime(broker=TrailBroker(), store=store,
        readiness=lambda: {"dhan_authenticated": True}, settings=settings, clock=lambda: now[0])
    restarted.load_session(DAY, [], {"WXY": {"security_id": "791"}})
    assert restarted._positions["WXY"].favorable_extreme == Decimal("105")
    assert restarted._positions["WXY"].stop_price == Decimal("103.95")
    now[0] = datetime(2026, 12, 18, 9, 16, 1, tzinfo=IST)
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    exited = restarted.on_tick(Tick("791", Decimal("103.90"), stamp, 1, stamp))
    assert exited[0]["reason"] == "STOP_LOSS"
    restarted.stop()


def test_short_tick_trail_tightens_down_then_exits_up_cross():
    position = Position("p6", DAY, "ZZZ", "792", "SHORT", 1,
                        Decimal("100"), Decimal("105"), Decimal("90"), Decimal("105"))
    store, broker = TrailStore(position), TrailBroker()
    now = [datetime(2026, 12, 18, 9, 16, tzinfo=IST)]
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(trail_enabled=True, trail_reference="TICK",
            short_trail_percent=Decimal("1")), clock=lambda: now[0])
    runtime.load_session(DAY, [], {"ZZZ": {"security_id": "792"}})
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("792", Decimal("95"), stamp, 1, stamp))
    assert store.state == (Decimal("95.95"), Decimal("95"))
    now[0] = datetime(2026, 12, 18, 9, 16, 1, tzinfo=IST)
    stamp = now[0].astimezone(ZoneInfo("UTC"))
    exited = runtime.on_tick(Tick("792", Decimal("96"), stamp, 1, stamp))
    assert exited[0]["reason"] == "STOP_LOSS"
    assert broker.orders[0]["direction"] == "LONG"
    runtime.stop()


@pytest.mark.parametrize("inclusive,should_enter", [(False, False), (True, True)])
def test_last_entry_time_obeys_inclusive_setting(inclusive, should_enter):
    store, broker = TrailStore(None), TrailBroker()
    now = datetime(2026, 12, 18, 9, 30, tzinfo=IST)
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True, "mapping_fresh": True,
            "opening_candle_complete": True, "live_switch": True},
        settings=lambda: DeskSettings(entry_end_inclusive=inclusive), clock=lambda: now)
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "777"}},
        {"ABC": {"high": "100", "low": "95", "minutes": 1}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("777", Decimal("100"), stamp, 1, stamp))
    result = runtime.on_tick(Tick("777", Decimal("101"), stamp, 1, stamp))
    assert bool(result) is should_enter
    assert len(broker.orders) == int(should_enter)
    runtime.stop()


def test_target_exit_reason_and_side_are_correct():
    position = Position("p7", DAY, "TGT", "793", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), None,
                        Decimal("100"), Decimal("101"))
    store, broker = TrailStore(position), TrailBroker()
    now = datetime(2026, 12, 18, 10, 0, tzinfo=IST)
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True}, settings=lambda: DeskSettings(),
        clock=lambda: now)
    runtime.load_session(DAY, [], {"TGT": {"security_id": "793"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    result = runtime.on_tick(Tick("793", Decimal("101"), stamp, 1, stamp))
    assert result[0]["reason"] == "TARGET"
    assert broker.orders[0]["direction"] == "SHORT"
    runtime.stop()


@pytest.mark.parametrize("rule,expected", [("STOP_FIRST", "STOP_LOSS"), ("TARGET_FIRST", "TARGET")])
def test_same_tick_stop_target_collision_uses_configured_rule(rule, expected):
    position = Position("p8", DAY, "BOTH", "794", "LONG", 1,
                        Decimal("100"), Decimal("110"), Decimal("90"), Decimal("101"),
                        Decimal("100"), Decimal("101"))
    store, broker = TrailStore(position), TrailBroker()
    now = datetime(2026, 12, 18, 10, 0, tzinfo=IST)
    runtime = DhanExecutionRuntime(broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True},
        settings=lambda: DeskSettings(same_candle_rule=rule),
        clock=lambda: now)
    runtime.load_session(DAY, [], {"BOTH": {"security_id": "794"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    result = runtime.on_tick(Tick("794", Decimal("101"), stamp, 1, stamp))
    assert result[0]["reason"] == expected
    runtime.stop()


@pytest.mark.parametrize("fill,high,low", [
    (Decimal("NaN"), Decimal("110"), Decimal("90")),
    (Decimal("100"), Decimal("90"), Decimal("95")),
    (Decimal("100"), Decimal("110"), Decimal("0")),
])
def test_fill_confirmation_rejects_invalid_fill_or_orb_prices(fill, high, low):
    store = TrailStore(None)
    runtime = DhanExecutionRuntime(broker=TrailBroker(), store=store,
        readiness=lambda: {"dhan_authenticated": True}, settings=lambda: DeskSettings())
    with pytest.raises(ValueError, match="broker-confirmed"):
        runtime.confirm_fill(intent_id="i", position_id="p", session_date=DAY,
            symbol="ABC", security_id="1", direction="LONG", quantity=1,
            average_fill=fill, opening_high=high, opening_low=low)
    runtime.stop()
