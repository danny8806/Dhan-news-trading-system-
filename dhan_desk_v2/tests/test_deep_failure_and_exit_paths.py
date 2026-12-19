"""Per-symbol failure isolation, malformed inputs and exit-path edge cases."""
from __future__ import annotations

import json
import threading
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)
NOW = datetime(2026, 12, 18, 9, 20, tzinfo=IST)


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
        self.confirmed = []

    def reserve_intent(self, record):
        with self.lock:
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = {**record, "status": "RESERVED"}
            return True

    def update_intent(self, intent_id, status, detail):
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day=None):
        with self.lock:
            return list(self.positions)

    def confirm_position(self, intent_id, position):
        with self.lock:
            self.confirmed.append((intent_id, position))
            self.positions.append(position)
            if intent_id in self.intents:
                self.intents[intent_id]["status"] = "FILLED"


class Broker:
    def __init__(self, responses=None, error=None):
        self.responses = list(responses or [])
        self.error = error
        self.calls = []

    def market_order(self, **payload):
        self.calls.append(dict(payload))
        if self.error:
            raise self.error
        if self.responses:
            value = self.responses.pop(0)
            if isinstance(value, Exception):
                raise value
            return value
        return {"orderId": f"order-{len(self.calls)}"}


def make_runtime(*, broker=None, store=None, now=NOW, settings=None,
                 positions=None):
    broker = broker or Broker()
    store = store or Store(positions)
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=settings or (lambda: DeskSettings(quantity=1)),
        clock=lambda: now)
    return runtime, store, broker


def test_invalid_ticks_increment_counters_and_do_not_block_other_symbols():
    runtime, store, broker = make_runtime()
    runtime.load_session(
        DAY,
        [{"symbol": "A", "direction": "LONG"},
         {"symbol": "B", "direction": "LONG"}],
        {"A": {"security_id": "1"}, "B": {"security_id": "2"}},
        {"A": {"high": "101", "low": "99"},
         "B": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    bad_prices = ["not-a-number", float("nan"), float("inf"), 0, -5, "-1"]
    for price in bad_prices:
        assert runtime.on_tick(Tick("1", price, stamp, 1, stamp)) == []
    telemetry = runtime.telemetry()
    assert telemetry["invalid_ticks"] == len(bad_prices)
    assert telemetry["stale_ticks"] == 0
    assert runtime.latest_ticks() == {}
    assert broker.calls == []

    # A valid tick records a price; a later invalid tick cannot overwrite it.
    assert runtime.on_tick(Tick("1", 100, stamp, 1, stamp)) == []
    assert runtime.latest_ticks()["A"]["price"] == 100.0
    assert runtime.on_tick(Tick("1", "still-bad", stamp, 1, stamp)) == []
    assert runtime.latest_ticks()["A"]["price"] == 100.0
    assert runtime.telemetry()["invalid_ticks"] == len(bad_prices) + 1

    # Healthy symbol B still crosses and submits while A is broken.
    runtime.on_tick(Tick("2", 100.5, stamp, 1, stamp))
    result = runtime.on_tick(Tick("2", 102, stamp, 1, stamp))
    assert result[0]["status"] == "ACKNOWLEDGED"
    assert [call["security_id"] for call in broker.calls] == ["2"]
    assert [row["symbol"] for row in store.intents.values()] == ["B"]


def test_stale_and_future_tick_exact_boundaries(monkeypatch):
    monkeypatch.delenv("DHAN_STALE_TICK_SECONDS", raising=False)
    runtime, _store, broker = make_runtime()
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": "101", "low": "99"}})

    def tick_at(age_seconds: float, price: float):
        received = NOW - timedelta(seconds=age_seconds)
        return Tick("123", price, received, 1, received)

    # 90.001s old is stale and must not even update the latest price.
    assert runtime.on_tick(tick_at(90.001, 100)) == []
    assert runtime.telemetry()["stale_ticks"] == 1
    assert runtime.latest_ticks() == {}
    # Exactly 90s old is accepted (inclusive boundary).
    assert runtime.on_tick(tick_at(90.0, 100)) == []
    assert runtime.latest_ticks()["ABC"]["price"] == 100.0
    assert runtime.telemetry()["stale_ticks"] == 1
    # Older tick cannot overwrite the latest good quote.
    assert runtime.on_tick(tick_at(91.0, 50)) == []
    assert runtime.latest_ticks()["ABC"]["price"] == 100.0
    assert runtime.telemetry()["stale_ticks"] == 2
    # More than 5s in the future is rejected; exactly 5s is accepted.
    assert runtime.on_tick(tick_at(-5.001, 50)) == []
    assert runtime.telemetry()["stale_ticks"] == 3
    assert runtime.latest_ticks()["ABC"]["price"] == 100.0
    assert runtime.on_tick(tick_at(-5.0, 101)) == []
    assert runtime.latest_ticks()["ABC"]["price"] == 101.0
    # Non-datetime received_at is invalid and isolated.
    bad = Tick("123", 50, NOW.astimezone(timezone.utc), 1, "not-a-datetime")
    assert runtime.on_tick(bad) == []
    assert runtime.telemetry()["invalid_ticks"] == 1
    assert runtime.latest_ticks()["ABC"]["price"] == 101.0
    assert broker.calls == []


def test_mapping_reload_validation_failure_preserves_active_session():
    runtime, _store, broker = make_runtime()
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    invalid_mappings = [
        {"ABC": "not-a-row"},
        {"ABC": {"security_id": "0"}},
        {"ABC": {"security_id": "-1"}},
        {"ABC": {"security_id": "12a"}},
        {"ABC": {"security_id": ""}},
        {"A": {"security_id": "7"}, "B": {"security_id": "7"}},
    ]
    for mapping in invalid_mappings:
        with pytest.raises(ValueError):
            runtime.load_session(DAY, [], mapping, {})
    assert runtime._mappings == {"ABC": {"security_id": "123"}}
    assert runtime._mapping_by_id == {"123": "ABC"}
    # The old session mapping and signal remain usable after rejected reloads.
    results = runtime.on_tick(Tick("123", 102, stamp, 1, stamp))
    assert results[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1
    assert broker.calls[0]["security_id"] == "123"

    trimmed, trimmed_store, trimmed_broker = make_runtime()
    trimmed.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": " 456 "}},
        {"ABC": {"high": "101", "low": "99"}})
    trimmed.on_tick(Tick("456", 100, stamp, 1, stamp))
    assert trimmed.on_tick(Tick("456", 102, stamp, 1, stamp))[0]["status"] == "ACKNOWLEDGED"
    assert trimmed_broker.calls[0]["security_id"] == "456"
    assert [row["symbol"] for row in trimmed_store.intents.values()] == ["ABC"]


@pytest.mark.parametrize("response", [
    None, [], "ok", {}, {"orderId": ""}, {"orderId": "   "},
    {"orderId": None}, {"order_id": []}, {"orderId": {"x": 1}},
    {"orderId": True}, {"orderId": 0}, {"orderStatus": "PENDING"},
    {"orderId": " ", "orderStatus": "ACKNOWLEDGED"},
])
def test_malformed_broker_order_id_becomes_unknown_without_retry(response):
    runtime, store, broker = make_runtime(broker=Broker(responses=[response]))
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    results = runtime.on_tick(Tick("123", 102, stamp, 1, stamp))
    assert results[0]["status"] == "SUBMISSION_UNKNOWN"
    assert results[0]["attempts"] == 1
    assert len(broker.calls) == 1
    intent = next(iter(store.intents.values()))
    assert intent["status"] == "SUBMISSION_UNKNOWN"
    assert intent["reconcile_required"] is True


def test_valid_order_id_variants_are_trimmed_and_accepted():
    for response, expected in (
            ({"orderId": "  ord-9  "}, "ord-9"),
            ({"orderId": 456}, "456"),
            ({"order_id": "alt-7"}, "alt-7")):
        runtime, store, broker = make_runtime(broker=Broker(responses=[response]))
        runtime.load_session(
            DAY, [{"symbol": "ABC", "direction": "LONG"}],
            {"ABC": {"security_id": "123"}},
            {"ABC": {"high": "101", "low": "99"}})
        stamp = NOW.astimezone(timezone.utc)
        runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
        results = runtime.on_tick(Tick("123", 102, stamp, 1, stamp))
        assert results[0]["status"] == "ACKNOWLEDGED"
        assert results[0]["broker_order_id"] == expected
        assert len(broker.calls) == 1
        assert next(iter(store.intents.values()))["broker_order_id"] == expected


def test_explicit_broker_rejected_status_retries_once_even_with_order_id():
    broker = Broker(responses=[
        {"orderId": "o-1", "orderStatus": "REJECTED"},
        {"orderStatus": "FAILED"},
    ])
    runtime, store, _ = make_runtime(broker=broker)
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("123", 100, stamp, 1, stamp))
    results = runtime.on_tick(Tick("123", 102, stamp, 1, stamp))
    assert results[0]["status"] == "REJECTED"
    assert results[0]["attempts"] == 2
    assert len(broker.calls) == 2
    assert broker.calls[0]["correlation_id"] == broker.calls[1]["correlation_id"]
    intent = next(iter(store.intents.values()))
    assert intent["status"] == "REJECTED"
    assert intent["reconcile_required"] is False


def test_reconcile_never_matches_unidentified_order_rows(monkeypatch):
    position = Position("pos-blank", DAY, "ABC", "123", "LONG", 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)

    class Ledger:
        def __init__(self):
            self.pending = []
            self.positions = []
            self.settled = []
            self.updates = []
            self.books = []
            self.pending_days = []
            self.open_days = []

        def save_broker_books(self, day, books):
            self.books.append((day, books))

        def opening_ranges(self, day):
            return {"ABC": {"high": "105", "low": "95"}}

        def open_positions(self, day=None):
            self.open_days.append(day)
            return list(self.positions)

        def pending_intents(self, day=None):
            self.pending_days.append(day)
            return list(self.pending)

        def settle_position_exit(self, **payload):
            self.settled.append(payload)
            return {"position_id": payload["position_id"]}

        def update_intent(self, intent_id, status, detail):
            self.updates.append((intent_id, status, detail))

    class Runtime:
        def __init__(self):
            self.refresh_count = 0
            self.confirms = []

        def refresh_positions(self):
            self.refresh_count += 1

        def confirm_fill(self, **payload):
            self.confirms.append(payload)
            return None

    class Broker:
        authenticated = True

        def __init__(self):
            self.books = {}

        def account_books(self):
            return self.books

    ledger = Ledger()
    runtime = Runtime()
    broker = Broker()
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)

    # An exit intent with no broker/correlation id must not match an order row
    # that also has no id, even if that row says TRADED.
    ledger.positions = [position]
    ledger.pending = [{
        "intent_id": "exit-blank", "intent_type": "EXIT", "position_id": "pos-blank",
        "security_id": "123", "symbol": "ABC", "session_date": DAY.isoformat(),
        "quantity": 1, "status": "ACKNOWLEDGED", "broker_order_id": "",
        "correlation_id": "", "payload": json.dumps({"reason": "MANUAL"}),
    }]
    broker.books = {
        "orders": [{"orderStatus": "TRADED"}],
        "positions": [],
        "trades": [{"tradedPrice": "105", "tradedQuantity": 1}],
    }
    service.reconcile_broker_books()
    assert ledger.settled == []
    assert ledger.updates == []
    assert ledger.pending_days == [None]
    assert ledger.open_days and ledger.open_days[0] is None
    assert runtime.confirms == []
    assert service.last_broker_books_error is None

    # An entry intent with missing order/correlation ids still binds from an
    # authoritative broker position, but an unidentified REJECTED order row
    # must not overwrite it.
    ledger.positions = []
    ledger.pending = [{
        "intent_id": "entry-blank", "intent_type": "ENTRY", "position_id": None,
        "security_id": "123", "symbol": "ABC", "session_date": DAY.isoformat(),
        "quantity": 1, "status": "ACKNOWLEDGED", "broker_order_id": "",
        "correlation_id": "", "payload": "{}",
    }]
    broker.books = {
        "orders": [{"orderStatus": "REJECTED"}],
        "positions": [{"securityId": "123", "netQty": 1, "buyAvg": "100"}],
        "trades": [],
    }
    service.reconcile_broker_books()
    assert ledger.updates == []
    assert len(runtime.confirms) == 1
    confirm = runtime.confirms[0]
    assert confirm["intent_id"] == "entry-blank"
    assert confirm["symbol"] == "ABC"
    assert confirm["security_id"] == "123"
    assert confirm["direction"] == "LONG"
    assert confirm["quantity"] == 1
    assert confirm["average_fill"] == Decimal("100")
    assert confirm["opening_high"] == Decimal("105")
    assert confirm["opening_low"] == Decimal("95")
    assert confirm["intent_status"] == "FILLED"
    assert confirm["intent_detail"] == {"target_quantity": 1}


def test_malformed_range_is_isolated_from_healthy_symbol():
    runtime, store, broker = make_runtime()
    runtime.load_session(
        DAY,
        [{"symbol": "A", "direction": "LONG"},
         {"symbol": "B", "direction": "LONG"}],
        {"A": {"security_id": "1"}, "B": {"security_id": "2"}},
        {"A": {"high": "not-a-decimal", "low": "99"},
         "B": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("1", 100, stamp, 1, stamp))
    assert runtime.on_tick(Tick("1", 102, stamp, 1, stamp)) == []
    assert broker.calls == []
    runtime.on_tick(Tick("2", 100.5, stamp, 1, stamp))
    result = runtime.on_tick(Tick("2", 102, stamp, 1, stamp))
    assert result[0]["status"] == "ACKNOWLEDGED"
    assert [call["security_id"] for call in broker.calls] == ["2"]
    assert [row["symbol"] for row in store.intents.values()] == ["B"]


def test_settings_failure_isolates_ticks_and_eod_timer_then_recovers():
    position = Position("pos-1", DAY, "ABC", "123", "LONG", 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    state = {"fail": True}

    def settings():
        if state["fail"]:
            raise ValueError("settings database unavailable")
        return DeskSettings(eod_time="15:00")

    at_eod = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    runtime, store, broker = make_runtime(
        now=at_eod, settings=settings, positions=[position])
    runtime.load_session(
        DAY, [{"symbol": "ABC", "direction": "LONG"}],
        {"ABC": {"security_id": "123"}},
        {"ABC": {"high": "105", "low": "95"}})
    stamp = at_eod.astimezone(timezone.utc)
    assert runtime.on_tick(Tick("123", 100, stamp, 1, stamp)) == []
    assert runtime.on_timer() == []
    assert broker.calls == []
    assert store.intents == {}

    state["fail"] = False
    timer_result = runtime.on_timer()
    assert timer_result[0]["status"] == "ACKNOWLEDGED"
    assert timer_result[0]["reason"] == "EOD"
    assert len(broker.calls) == 1
    assert runtime.on_timer()[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1


@pytest.mark.parametrize("overrides", [
    {"quantity": 0}, {"quantity": -1}, {"quantity": True},
    {"average_fill": Decimal("0")}, {"average_fill": Decimal("-10")},
    {"average_fill": Decimal("NaN")}, {"average_fill": Decimal("Infinity")},
    {"average_fill": "not-a-number"},
    {"direction": "SIDEWAYS"},
    {"opening_high": Decimal("NaN")},
    {"opening_low": Decimal("0")},
    {"opening_high": Decimal("95"), "opening_low": Decimal("95")},
    {"opening_high": Decimal("90"), "opening_low": Decimal("95")},
])
def test_confirm_fill_rejects_invalid_broker_fill_values(overrides):
    runtime, store, _broker = make_runtime()
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    payload = {
        "intent_id": "entry-1", "position_id": "pos-1", "session_date": DAY,
        "symbol": "ABC", "security_id": "123", "direction": "LONG",
        "quantity": 1, "average_fill": Decimal("100"),
        "opening_high": Decimal("105"), "opening_low": Decimal("95"),
    }
    payload.update(overrides)
    with pytest.raises(ValueError):
        runtime.confirm_fill(**payload)
    assert store.confirmed == []
    assert runtime._positions == {}


def test_reconcile_ignores_exit_when_broker_position_still_full_quantity(monkeypatch):
    position = Position("pos-1", DAY, "ABC", "123", "LONG", 4,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    updates = []
    settled = []

    class Ledger:
        def __init__(self):
            self.books = {"orders": [{"orderId": "order-1", "orderStatus": "TRADED"}],
                          "positions": [{"securityId": "123", "netQty": 4}],
                          "trades": []}

        def save_broker_books(self, day, books):
            pass

        def opening_ranges(self, day):
            return {}

        def open_positions(self, day=None):
            return [position]

        def pending_intents(self, day=None):
            return [{
                "intent_id": "exit-1", "intent_type": "EXIT", "position_id": "pos-1",
                "security_id": "123", "symbol": "ABC", "correlation_id": "corr-1",
                "broker_order_id": "order-1", "status": "ACKNOWLEDGED",
                "session_date": DAY.isoformat(), "quantity": 4,
                "payload": json.dumps({"reason": "EOD"}),
            }]

        def settle_position_exit(self, **payload):
            settled.append(payload)

        def update_intent(self, intent_id, status, detail):
            updates.append((intent_id, status, detail))

    class Runtime:
        def refresh_positions(self):
            pass

    class Broker:
        authenticated = True

        def __init__(self):
            self.ledger = Ledger()

        def account_books(self):
            return self.ledger.books

    ledger = Ledger()
    broker = Broker()
    broker.ledger = ledger
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)
    service.reconcile_broker_books()
    # Broker netQty still equals the full local quantity, so no exit happened.
    assert settled == []
    assert updates == []

    ledger.books = {"orders": [{"orderId": "order-1", "orderStatus": "TRADED"}],
                    "positions": [{"securityId": "123", "netQty": 1}],
                    "trades": [{"orderId": "order-1", "tradedPrice": "101",
                                "tradedQuantity": 3}]}
    service.reconcile_broker_books()
    assert len(settled) == 1
    assert settled[0]["terminal"] is False
    assert settled[0]["remaining_quantity"] == 1
    assert updates == [("exit-1", "EXIT_PARTIAL",
                        {"remaining_quantity": 1, "manual_action_required": True})]
