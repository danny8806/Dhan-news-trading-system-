import threading
import time
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.dhan_api import DhanOrderRejectedError
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator


IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)


def ready():
    return {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "live_switch")}


class Store:
    def __init__(self):
        self.intents = {}
        self.positions = []
        self.lock = threading.Lock()

    def reserve_intent(self, record):
        with self.lock:
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = dict(record)
            return True

    def update_intent(self, intent_id, status, detail):
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day):
        return list(self.positions)

    def confirm_position(self, _intent_id, position):
        self.positions.append(position)


class Feed:
    def __init__(self, *args):
        pass

    def configure(self, _ids):
        pass

    def clear(self):
        pass


def test_multiple_entry_failures_leave_healthy_symbols_running():
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    store = Store()
    failed = {"2", "4", "6"}

    class Broker:
        def market_order(self, **payload):
            if payload["security_id"] in failed:
                raise DhanOrderRejectedError("symbol-specific rejection")
            return {"orderId": payload["security_id"]}

    symbols = ["A", "B", "C", "D", "E", "F"]
    runtime = DhanExecutionRuntime(
        broker=Broker(), store=store, readiness=ready,
        settings=lambda: DeskSettings(quantity=1), clock=lambda: now,
        async_orders=True)
    runtime.load_session(
        DAY, [{"symbol": symbol, "direction": "LONG"} for symbol in symbols],
        {symbol: {"security_id": str(index)} for index, symbol in enumerate(symbols, 1)},
        {symbol: {"high": "101", "low": "99"} for symbol in symbols})
    stamp = now.astimezone(ZoneInfo("UTC"))
    for index in range(1, 7):
        runtime.on_tick(Tick(str(index), 100, stamp, 1, stamp))
    for index in range(1, 7):
        runtime.on_tick(Tick(str(index), 102, stamp, 1, stamp))
    deadline = time.monotonic() + 2
    while len(store.intents) < 6 and time.monotonic() < deadline:
        time.sleep(0.01)
    runtime.stop()

    statuses = {record["security_id"]: record["status"] for record in store.intents.values()}
    assert statuses == {"1": "ACKNOWLEDGED", "2": "REJECTED", "3": "ACKNOWLEDGED",
                        "4": "REJECTED", "5": "ACKNOWLEDGED", "6": "REJECTED"}


def test_multiple_candle_failures_do_not_stop_healthy_symbols():
    calls = []
    saved = {}
    failed = {"2", "4", "6"}

    class Api:
        client_id = "client"

        def feed_token(self):
            return "token"

        def opening_candle(self, security_id, _day):
            calls.append(security_id)
            if security_id in failed:
                raise TimeoutError("symbol-specific candle failure")
            return {"timestamp": [1797565500], "open": [100], "high": [101],
                    "low": [99], "close": [100.5]}

    class Ledger:
        def opening_ranges(self, _day):
            return saved

        def save_opening_range(self, _day, symbol, security_id, candle):
            saved[symbol] = {"security_id": security_id, **candle}

    symbols = ["A", "B", "C", "D", "E", "F"]
    coordinator = DhanSessionCoordinator(
        api=Api(), ledger=Ledger(), feed_factory=Feed,
        clock=lambda: datetime(2026, 12, 18, 9, 16, 30, tzinfo=IST))
    mapping = {symbol: {"security_id": str(index)} for index, symbol in enumerate(symbols, 1)}
    coordinator._mapping = mapping
    stop = threading.Event()
    worker = threading.Thread(target=coordinator._opening_candle_loop, args=(stop, DAY), daemon=True)
    worker.start()
    deadline = time.monotonic() + 2
    while (len(saved) < 3 or "6" not in calls) and time.monotonic() < deadline:
        time.sleep(0.01)
    stop.set()
    worker.join(timeout=2)
    coordinator._candle_pool.shutdown(wait=True, cancel_futures=True)

    assert set(saved) == {"A", "C", "E"}
    assert set(calls) >= {"1", "2", "3", "4", "5", "6"}
    assert not worker.is_alive()
