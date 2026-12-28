import threading
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import dhan_desk_v2.app as service
from dhan_desk_v2.dhan_api import DhanLoginError
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position


IST = ZoneInfo("Asia/Kolkata")


class LoginDhan:
    authenticated = False

    def __init__(self, completed):
        self.completed = completed
        self.calls = 0

    def login(self):
        self.calls += 1
        self.authenticated = True
        self.completed.set()
        return {"authenticated": True}


def test_auto_login_worker_authenticates_and_updates_state(monkeypatch):
    completed = threading.Event()
    fake = LoginDhan(completed)
    stop = threading.Event()
    monkeypatch.setattr(service, "dhan", fake)
    monkeypatch.setattr(service, "stop_auth", stop)
    monkeypatch.setattr(service, "auth_state", {"state": "NOT_CONFIGURED",
                                                   "last_success": None,
                                                   "error": None})

    worker = threading.Thread(target=service.auto_login_worker, daemon=True)
    worker.start()
    assert completed.wait(1)
    stop.set()
    worker.join(1)

    assert fake.calls == 1
    assert service.auth_state["state"] == "AUTHENTICATED"
    assert service.auth_state["error"] is None
    assert not worker.is_alive()


def test_auto_login_worker_reports_missing_credentials_without_crashing(monkeypatch):
    stop = threading.Event()
    observed = threading.Event()

    def missing_credentials():
        observed.set()
        raise ValueError("credentials are missing")

    monkeypatch.setattr(service, "dhan", None)
    monkeypatch.setattr(service, "stop_auth", stop)
    monkeypatch.setattr(service, "auth_state", {"state": "NOT_CONFIGURED",
                                                   "last_success": None,
                                                   "error": None})
    monkeypatch.setattr(service.DhanApi, "from_environment", staticmethod(missing_credentials))

    worker = threading.Thread(target=service.auto_login_worker, daemon=True)
    worker.start()
    assert observed.wait(1)
    for _ in range(20):
        if service.auth_state["state"] == "NEEDS_SETUP":
            break
        threading.Event().wait(0.01)
    stop.set()
    worker.join(1)

    assert service.auth_state == {"state": "NEEDS_SETUP",
                                  "last_success": None,
                                  "error": "Dhan credentials are not configured"}
    assert not worker.is_alive()


def test_login_worker_backs_off_after_two_quick_retries_and_recovers(monkeypatch):
    class VirtualWait:
        now = 0.0
        stopped = False

        def is_set(self):
            return self.stopped

        def wait(self, seconds):
            self.now += seconds
            return self.stopped

    timer = VirtualWait()
    calls = []
    observed_errors = []
    snapshot = {"state": "NOT_CONFIGURED", "last_success": None, "error": None}

    class Broker:
        def login(self):
            calls.append(timer.now)
            if len(calls) < 4:
                raise DhanLoginError("TOKEN_NOT_ISSUED")
            timer.stopped = True

    def record(*args, **kwargs):
        if kwargs.get("final_outcome") == "FAILED":
            observed_errors.append((kwargs["error"], kwargs["retry_count"]))

    monkeypatch.setattr(service, "dhan", Broker())
    monkeypatch.setattr(service, "auth_state", snapshot)
    monkeypatch.setattr(service, "stop_auth", timer)
    monkeypatch.setattr(service, "log_event", record)
    monkeypatch.setattr(service.time, "monotonic", lambda: timer.now)
    service.auto_login_worker()
    assert calls == [0, 35, 70, 370]
    assert observed_errors == [("TOKEN_NOT_ISSUED", n) for n in (1, 2, 3)]
    assert snapshot["state"] == "AUTHENTICATED" and snapshot["error"] is None


class ReconcileDhan:
    authenticated = True

    def account_books(self):
        return {
            "orders": [{"orderId": "order-1", "correlationId": "corr-1",
                        "orderStatus": "TRADED"}],
            "trades": [{"orderId": "order-1", "tradedQuantity": 2}],
            "positions": [{"securityId": "12345", "netQty": 2,
                            "buyAvg": 100.25, "positionType": "LONG"}],
        }


class ReconcileLedger:
    def __init__(self):
        self.saved_books = None
        self.updated = []

    def save_broker_books(self, day, books):
        self.saved_books = (day, books)

    def opening_ranges(self, day):
        return {"ABC": {"high": "101", "low": "99"}}

    def pending_intents(self, day):
        return [{"intent_id": "intent-1", "symbol": "ABC",
                 "security_id": "12345", "quantity": 2,
                 "direction": "LONG", "intent_type": "ENTRY",
                 "correlation_id": "corr-1", "broker_order_id": "order-1"}]

    def update_intent(self, intent_id, status, detail):
        self.updated.append((intent_id, status, detail))


class ReconcileRuntime:
    def __init__(self):
        self.fills = []

    def confirm_fill(self, **payload):
        self.fills.append(payload)


def test_broker_reconciliation_confirms_a_traded_position(monkeypatch):
    ledger = ReconcileLedger()
    runtime = ReconcileRuntime()
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "dhan", ReconcileDhan())
    monkeypatch.setattr(service, "current_day", lambda: date(2026, 12, 18))

    service.reconcile_broker_books()

    assert ledger.saved_books is not None
    assert len(runtime.fills) == 1
    fill = runtime.fills[0]
    assert fill["intent_id"] == "intent-1"
    assert fill["direction"] == "LONG"
    assert fill["quantity"] == 2
    assert fill["average_fill"] == Decimal("100.25")
    assert fill["opening_high"] == Decimal("101")


class LifecycleStore:
    def __init__(self):
        self.intents = {}
        self.positions = []

    def reserve_intent(self, record):
        old = self.intents.get(record["intent_id"])
        if old and old["status"] != "BLOCKED_BEFORE_SEND":
            return False
        self.intents[record["intent_id"]] = {**record, "status": "RESERVED"}
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day):
        return list(self.positions)

    def confirm_position(self, intent_id, position):
        self.positions = [p for p in self.positions if p.position_id != position.position_id]
        self.positions.append(position)
        self.intents[intent_id]["status"] = "FILLED"


class LifecycleBroker:
    authenticated = True

    def __init__(self):
        self.calls = []
        self.books = {"orders": [], "trades": [], "positions": []}

    def market_order(self, **payload):
        self.calls.append(payload)
        order_id = f"order-{len(self.calls)}"
        self.books["orders"].append({"orderId": order_id,
            "correlationId": payload["correlation_id"], "orderStatus": "TRADED"})
        if payload["direction"] == "LONG":
            self.books["positions"] = [{"securityId": payload["security_id"],
                "netQty": payload["quantity"], "buyAvg": 100.25,
                "positionType": "LONG"}]
        else:
            self.books["positions"] = []
        return {"orderId": order_id}

    def account_books(self):
        return self.books


def test_full_entry_reconciliation_and_eod_exit_lifecycle(monkeypatch):
    day = date(2026, 12, 18)
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    store = LifecycleStore()
    broker = LifecycleBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store,
        readiness=lambda: {"dhan_authenticated": True, "ledger_healthy": True,
            "mapping_fresh": True, "opening_candle_complete": True,
            "market_feed_fresh": True, "market_window": True,
            "order_update_connected": True, "broker_books_fresh": True,
            "live_switch": True},
        settings=lambda: DeskSettings(quantity=2), clock=lambda: now[0])
    runtime.load_session(day, [{"symbol": "ABC", "direction": "LONG"},
                                {"symbol": "BAD", "direction": "LONG"}],
        {"ABC": {"security_id": "12345"}},
        {"ABC": {"high": "101", "low": "99"}})

    stamp = now[0].astimezone(ZoneInfo("UTC"))
    assert runtime.on_tick(Tick("99999", 100.0, stamp, 1, stamp)) == []
    assert runtime.on_tick(Tick("12345", 100.0, stamp, 1, stamp)) == []
    entry = runtime.on_tick(Tick("12345", 101.1, stamp, 1, stamp))
    assert entry[0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1

    # Run the application reconciliation against the same broker books.
    fake_ledger = type("Ledger", (), {})()
    fake_ledger.opening_ranges = lambda _day: {"ABC": {"high": "101", "low": "99"}}
    fake_ledger.pending_intents = lambda _day: [
        {"intent_id": key, "symbol": value["symbol"],
         "security_id": value["security_id"], "intent_type": value["intent_type"],
         "position_id": value.get("position_id"),
         "correlation_id": value["correlation_id"],
         "broker_order_id": value.get("broker_order_id")}
        for key, value in store.intents.items()
        if value["status"] not in {"FILLED", "REJECTED", "CANCELLED"}]
    fake_ledger.save_broker_books = lambda _day, books: setattr(fake_ledger, "books", books)
    fake_ledger.update_intent = lambda key, status, detail: store.update_intent(key, status, detail)
    fake_ledger.close_position = lambda position_id: setattr(
        store, "positions", [p for p in store.positions if p.position_id != position_id])
    monkeypatch.setattr(service, "ledger", fake_ledger)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "current_day", lambda: day)
    service.reconcile_broker_books()
    assert len(store.positions) == 1
    assert store.positions[0].direction == "LONG"

    # At EOD the runtime creates one exit intent; reconciliation closes it.
    now[0] = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    runtime.settings_provider = lambda: DeskSettings(quantity=2, eod_time="15:00")
    exit_result = runtime.on_timer()
    assert exit_result[0]["reason"] == "EOD"
    assert len(broker.calls) == 2
    service.reconcile_broker_books()
    assert store.positions == []


def test_symbols_enter_in_parallel_and_one_broker_failure_does_not_block_others():
    day = date(2026, 12, 18)
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    store = LifecycleStore()

    class SelectiveBroker:
        def __init__(self):
            self.calls = []

        def market_order(self, **payload):
            self.calls.append(payload)
            if payload["security_id"] == "2":
                raise TimeoutError("only symbol B timed out")
            return {"orderId": payload["security_id"]}

    broker = SelectiveBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store,
        readiness=lambda: {key: True for key in (
            "dhan_authenticated", "ledger_healthy", "mapping_fresh",
            "opening_candle_complete", "market_feed_fresh", "market_window",
            "order_update_connected", "broker_books_fresh", "live_switch")},
        settings=lambda: DeskSettings(quantity=1), clock=lambda: now)
    symbols = ["A", "B", "C"]
    runtime.load_session(day, [{"symbol": symbol, "direction": "LONG"} for symbol in symbols],
        {symbol: {"security_id": str(index)} for index, symbol in enumerate(symbols, 1)},
        {symbol: {"high": "101", "low": "99"} for symbol in symbols})
    stamp = now.astimezone(ZoneInfo("UTC"))
    for index in range(1, 4):
        runtime.on_tick(Tick(str(index), 100, stamp, 1, stamp))

    results = []
    lock = threading.Lock()

    def cross(index):
        result = runtime.on_tick(Tick(str(index), 102, stamp, 1, stamp))
        with lock:
            results.extend(result)

    threads = [threading.Thread(target=cross, args=(index,)) for index in range(1, 4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(broker.calls) == 3
    assert {row["status"] for row in results} == {"ACKNOWLEDGED", "SUBMISSION_UNKNOWN"}
    assert len([row for row in results if row["status"] == "ACKNOWLEDGED"]) == 2
