from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from dhan_desk_v2.domain import DeskSettings, quantity_for, stop_price
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position


IST = ZoneInfo("Asia/Kolkata")


class Store:
    def __init__(self, positions=None):
        self.positions = list(positions or [])
        self.intents = {}

    def reserve_intent(self, record):
        if record["intent_id"] in self.intents:
            return False
        self.intents[record["intent_id"]] = dict(record)
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day):
        return list(self.positions)

    def confirm_position(self, _intent_id, position):
        self.positions.append(position)


class Broker:
    def __init__(self, response=None, error=None):
        self.calls = []
        self.response = response
        self.error = error

    def market_order(self, **payload):
        self.calls.append(payload)
        if self.error:
            raise self.error
        return self.response if self.response is not None else {"orderId": "order-1"}


def all_ready(**overrides):
    checks = {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch")}
    checks.update(overrides)
    return checks


def test_quantity_and_capital_sizing_boundaries():
    assert quantity_for(Decimal("125"), DeskSettings(size_mode="QUANTITY", quantity=7)) == 7
    assert quantity_for(Decimal("125"), DeskSettings(size_mode="CAPITAL",
                                                     capital_per_stock=Decimal("1000"))) == 8
    assert quantity_for(Decimal("2000"), DeskSettings(size_mode="CAPITAL",
                                                      capital_per_stock=Decimal("1000"))) == 0
    with pytest.raises(ValueError):
        DeskSettings(quantity=0).validate()
    with pytest.raises(ValueError):
        DeskSettings(size_mode="BAD").validate()


def test_all_stop_modes_and_direction_math():
    assert stop_price(direction="LONG", fill=Decimal("100"), mode="OFF",
                      percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95")) is None
    assert stop_price(direction="LONG", fill=Decimal("100"), mode="ORB_HIGH_LOW",
                      percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95")) == Decimal("95.00")
    assert stop_price(direction="SHORT", fill=Decimal("100"), mode="ORB_HIGH_LOW",
                      percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95")) == Decimal("105.00")
    assert stop_price(direction="LONG", fill=Decimal("100"), mode="PERCENT",
                      percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95")) == Decimal("99.00")
    assert stop_price(direction="SHORT", fill=Decimal("100"), mode="PERCENT",
                      percent=Decimal("1"), orb_high=Decimal("105"), orb_low=Decimal("95")) == Decimal("101.00")
    with pytest.raises(ValueError):
        stop_price(direction="LONG", fill=Decimal("100"), mode="PERCENT",
                   percent=Decimal("0"), orb_high=Decimal("105"), orb_low=Decimal("95"))


def test_first_cross_can_trade_against_signal_and_stop_uses_actual_trade_direction():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    broker = Broker()
    store = Store()
    settings = DeskSettings(trigger_mode="FIRST_CROSS_ANY_DIRECTION",
                             stop_mode="ORB_HIGH_LOW", quantity=2)
    runtime = DhanExecutionRuntime(broker=broker, store=store, readiness=all_ready,
                                    settings=lambda: settings, clock=lambda: now)
    day = date(2026, 12, 18)
    runtime.load_session(day, [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}}, {"ABC": {"high": "105", "low": "95"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("1", Decimal("100"), stamp, 1, stamp))
    result = runtime.on_tick(Tick("1", Decimal("94"), stamp, 1, stamp))
    assert result[0]["status"] == "ACKNOWLEDGED"
    assert broker.calls[0]["direction"] == "SHORT"

    position = runtime.confirm_fill(intent_id=result[0]["intent_id"], position_id="p1",
                                    session_date=day, symbol="ABC", security_id="1",
                                    direction="SHORT", quantity=2, average_fill=Decimal("94"),
                                    opening_high=Decimal("105"), opening_low=Decimal("95"))
    assert position.stop_price == Decimal("105.00")


def test_capital_zero_quantity_does_not_send_order():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    broker = Broker()
    store = Store()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=all_ready,
        settings=lambda: DeskSettings(size_mode="CAPITAL", capital_per_stock=Decimal("50")),
        clock=lambda: now)
    runtime.load_session(date(2026, 12, 18), [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}}, {"ABC": {"high": "101", "low": "99"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("1", Decimal("100"), stamp, 1, stamp))
    assert runtime.on_tick(Tick("1", Decimal("102"), stamp, 1, stamp)) == []
    assert broker.calls == []


def test_auth_loss_blocks_entry_exit_and_eod_is_not_sent_without_auth():
    day = date(2026, 12, 18)
    now = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    position = Position("p1", day, "ABC", "1", "LONG", 2, Decimal("100"),
                        Decimal("105"), Decimal("95"), Decimal("99"))
    broker = Broker()
    store = Store([position])
    runtime = DhanExecutionRuntime(
        broker=broker, store=store,
        readiness=lambda: all_ready(dhan_authenticated=False),
        settings=lambda: DeskSettings(stop_mode="PERCENT", eod_time="15:00"),
        clock=lambda: now)
    runtime.load_session(day, [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}}, {})
    result = runtime.on_timer()
    assert result[0]["status"] == "BLOCKED"
    assert broker.calls == []


def test_stop_exit_has_priority_over_entry_and_is_idempotent():
    day = date(2026, 12, 18)
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    position = Position("p1", day, "ABC", "1", "LONG", 2, Decimal("100"),
                        Decimal("105"), Decimal("95"), Decimal("99"))
    broker = Broker()
    store = Store([position])
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=all_ready,
        settings=lambda: DeskSettings(eod_time="15:00"), clock=lambda: now)
    runtime.load_session(day, [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}}, {"ABC": {"high": "105", "low": "95"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    result = runtime.on_tick(Tick("1", Decimal("98"), stamp, 1, stamp))
    assert result[0]["reason"] == "STOP_LOSS"
    assert result[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1
    assert runtime.on_tick(Tick("1", Decimal("98"), stamp, 1, stamp))[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1


def test_malformed_broker_response_becomes_unknown_and_is_not_retried():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    broker = Broker(response={"unexpected": "shape"})
    store = Store()
    runtime = DhanExecutionRuntime(broker=broker, store=store, readiness=all_ready,
                                    settings=lambda: DeskSettings(), clock=lambda: now)
    runtime.load_session(date(2026, 12, 18), [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}}, {"ABC": {"high": "101", "low": "99"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("1", Decimal("100"), stamp, 1, stamp))
    first = runtime.on_tick(Tick("1", Decimal("102"), stamp, 1, stamp))
    runtime.on_tick(Tick("1", Decimal("100"), stamp, 1, stamp))
    second = runtime.on_tick(Tick("1", Decimal("102"), stamp, 1, stamp))
    assert first[0]["status"] == "SUBMISSION_UNKNOWN"
    assert second[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1
