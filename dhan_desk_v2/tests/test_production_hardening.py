from datetime import date, datetime
from decimal import Decimal
import time
from zoneinfo import ZoneInfo

from dhan_desk_v2 import app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.nse_calendar import is_regular_session, previous_regular_session
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position


IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)


def ready():
    return {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch")}


class Store:
    def __init__(self):
        self.intents = {}
        self.positions = {}

    def reserve_intent(self, record):
        if record["intent_id"] in self.intents:
            return False
        self.intents[record["intent_id"]] = dict(record)
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def confirm_position(self, intent_id, position):
        self.positions[position.position_id] = position
        self.intents[intent_id]["status"] = "FILLED"

    def open_positions(self, _day):
        return list(self.positions.values())


def test_nse_holiday_and_previous_session_are_fail_closed():
    assert not is_regular_session(date(2026, 12, 25))
    assert not is_regular_session(date(2026, 12, 26))
    assert previous_regular_session(date(2026, 12, 26)) == date(2026, 12, 24)


def test_partial_fill_remains_partial_until_target_quantity_is_observed():
    store = Store()
    runtime = DhanExecutionRuntime(
        broker=object(), store=store, readiness=ready,
        settings=lambda: DeskSettings(quantity=10),
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST))
    runtime.load_session(DAY, [], {"ABC": {"security_id": "1"}}, {})
    store.intents["entry-1"] = {"status": "ACKNOWLEDGED"}
    position = runtime.confirm_fill(
        intent_id="entry-1", position_id="position-1", session_date=DAY,
        symbol="ABC", security_id="1", direction="LONG", quantity=4,
        average_fill=Decimal("100"), opening_high=Decimal("101"),
        opening_low=Decimal("99"), intent_status="PARTIAL",
        intent_detail={"target_quantity": 10})
    assert position.quantity == 4
    assert store.intents["entry-1"]["status"] == "PARTIAL"


def test_partial_exit_reduces_local_position_and_stays_visible(monkeypatch):
    position = Position("p1", DAY, "ABC", "1", "LONG", 5,
                        Decimal("100"), Decimal("101"), Decimal("99"), None)
    updates = []

    class Ledger:
        def save_broker_books(self, _day, _books):
            pass

        def opening_ranges(self, _day):
            return {}

        def open_positions(self, _day):
            return [position]

        def pending_intents(self, _day):
            return [{"intent_id": "exit-1", "intent_type": "EXIT",
                     "position_id": "p1", "security_id": "1",
                     "correlation_id": "c1", "broker_order_id": "o1"}]

        def update_position_quantity(self, position_id, quantity):
            updates.append(("quantity", position_id, quantity))

        def update_intent(self, intent_id, status, detail):
            updates.append(("intent", intent_id, status, detail))

    class Runtime:
        def refresh_positions(self):
            pass

    class Broker:
        authenticated = True

        def account_books(self):
            return {"orders": [{"orderId": "o1", "orderStatus": "TRADED"}],
                    "positions": [{"securityId": "1", "netQty": 2}],
                    "trades": []}

    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "dhan", Broker())
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    service.reconcile_broker_books()

    assert ("quantity", "p1", 2) in updates
    assert any(row[0:3] == ("intent", "exit-1", "EXIT_PARTIAL") for row in updates)


def test_stale_broker_books_fail_entry_readiness(monkeypatch):
    class Ledger:
        def session(self, _day):
            return {"selection": [], "mapping": {}, "locked": False}

        def read_control(self):
            return False

    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "session_coordinator", None)
    monkeypatch.setattr(service, "dhan", None)
    monkeypatch.setattr(service, "order_update_state", "CONNECTED")
    monkeypatch.setattr(service, "last_broker_books_monotonic", time.monotonic() - 60)
    monkeypatch.setattr(service, "last_broker_books_error", None)
    assert service.runtime_readiness()["broker_books_fresh"] is False
