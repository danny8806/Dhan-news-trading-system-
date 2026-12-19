from types import SimpleNamespace
import time
from datetime import date

from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.runtime import DhanExecutionRuntime

import dhan_desk_v2.app as service


def test_partial_mapping_exposes_healthy_symbol_readiness(monkeypatch):
    class Ledger:
        def session(self, _day):
            return {"locked": True,
                    "selection": [{"symbol": "A"}, {"symbol": "B"}],
                    "mapping": {"A": {"security_id": "101"}}}

        def read_control(self):
            return True

        def opening_ranges(self, _day):
            return {"A": {"high": "101", "low": "99"}}

    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "dhan", SimpleNamespace(authenticated=True))
    monkeypatch.setattr(service, "session_coordinator",
                        SimpleNamespace(feed_state="CONNECTED",
                                       snapshot=lambda: {"last_tick_age_seconds": 1}))
    monkeypatch.setattr(service, "order_update_state", "CONNECTED")
    monkeypatch.setattr(service, "last_broker_books_monotonic", time.monotonic())
    monkeypatch.setattr(service, "last_broker_books_error", None)

    checks = service.runtime_readiness()
    assert checks["mapping_fresh"] is False
    assert checks["opening_candle_complete"] is False
    assert checks["symbol_readiness"]["A"]["mapping_fresh"] is True
    assert checks["symbol_readiness"]["A"]["opening_candle_complete"] is True
    assert checks["symbol_readiness"]["B"]["mapping_fresh"] is False
    assert checks["symbol_readiness"]["B"]["opening_candle_complete"] is False


def test_entry_gate_is_per_symbol_not_aggregate():
    class Store:
        def __init__(self):
            self.intents = {}

        def reserve_intent(self, record):
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = dict(record)
            return True

        def update_intent(self, intent_id, status, detail):
            self.intents[intent_id].update(status=status, **detail)

    class Broker:
        def __init__(self):
            self.calls = []

        def market_order(self, **payload):
            self.calls.append(payload)
            return {"orderId": payload["security_id"]}

    store = Store()
    broker = Broker()
    readiness = lambda: {
        "dhan_authenticated": True, "ledger_healthy": False,
        "mapping_fresh": False, "opening_candle_complete": False,
        "market_feed_fresh": False, "market_window": False,
        "live_switch": True,
        "symbol_readiness": {
            "A": {"dhan_authenticated": True, "ledger_healthy": False,
                  "mapping_fresh": True, "opening_candle_complete": True,
                  "market_feed_fresh": False, "market_window": False,
                  "live_switch": True},
            "B": {"dhan_authenticated": True, "ledger_healthy": False,
                  "mapping_fresh": False, "opening_candle_complete": False,
                  "market_feed_fresh": False, "market_window": False,
                  "live_switch": True},
        },
    }
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=readiness,
        settings=lambda: DeskSettings(quantity=1), async_orders=False)

    healthy = runtime._dispatch(kind="ENTRY", session=date(2026, 12, 18),
                                symbol="A", security_id="101", direction="LONG",
                                quantity=1)
    failed = runtime._dispatch(kind="ENTRY", session=date(2026, 12, 18),
                               symbol="B", security_id="102", direction="LONG",
                               quantity=1)
    assert healthy["status"] == "ACKNOWLEDGED"
    assert failed["status"] == "BLOCKED"
    assert [call["security_id"] for call in broker.calls] == ["101"]
    runtime.stop()
