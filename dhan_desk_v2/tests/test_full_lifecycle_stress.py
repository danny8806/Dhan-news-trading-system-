"""New stress and lifecycle checks for the Dhan Desk hot path.

These tests deliberately exercise concurrency and shutdown boundaries rather
than repeating the normal happy-path fixtures.
"""
from __future__ import annotations

import threading
import time
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
from pathlib import Path

import requests

from dhan_desk_v2.dhan_api import DhanApi
from dhan_desk_v2.domain import DeskSettings, parse_selection_csv
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)


def ready(**overrides):
    checks = {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch",
    )}
    checks.update(overrides)
    return checks


class ConcurrentStore:
    def __init__(self):
        self.lock = threading.RLock()
        self.intents = {}
        self.positions = {}

    def open_positions(self, _day):
        with self.lock:
            return list(self.positions.values())

    def reserve_intent(self, record):
        with self.lock:
            current = self.intents.get(record["intent_id"])
            if current is not None and current["status"] != "BLOCKED_BEFORE_SEND":
                return False
            self.intents[record["intent_id"]] = dict(record)
            return True

    def update_intent(self, intent_id, status, detail):
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def confirm_position(self, intent_id, position):
        with self.lock:
            self.intents[intent_id]["status"] = "FILLED"
            self.positions[position.symbol] = position


class ConcurrentBroker:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls = []

    def market_order(self, **payload):
        with self.lock:
            self.calls.append(payload)
            index = len(self.calls)
        time.sleep(0.002)
        return {"orderId": f"stress-{index}"}


def make_runtime(symbols):
    store = ConcurrentStore()
    broker = ConcurrentBroker()
    runtime = DhanExecutionRuntime(
        broker=broker,
        store=store,
        readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1),
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST),
    )
    signals = [{"symbol": symbol, "direction": "LONG"} for symbol in symbols]
    mappings = {symbol: {"security_id": str(index + 1)}
                for index, symbol in enumerate(symbols)}
    ranges = {symbol: {"high": "100", "low": "95"} for symbol in symbols}
    runtime.load_session(DAY, signals, mappings, ranges)
    return runtime, store, broker, mappings


def test_actual_dhan_mis_universe_accepts_a_real_ten_symbol_csv():
    root = Path(__file__).resolve().parents[2]
    universe_file = root / "data" / "dhan_mis_symbols.txt"
    universe = {line.strip().upper() for line in universe_file.read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.lower().startswith("symbol")}
    metadata = json.loads((root / "data" / "dhan_mis_universe.json").read_text(encoding="utf-8"))
    assert metadata["universe"] == "DHAN_5X_MIS_NSE_EQ"
    assert len(universe) >= 10

    symbols = sorted(universe)[:10]
    csv_text = "symbol,direction\n" + "\n".join(
        f"{symbol},{'LONG' if index < 5 else 'SHORT'}"
        for index, symbol in enumerate(symbols)
    ) + "\n"
    selection = parse_selection_csv(csv_text, universe)
    assert [row["symbol"] for row in selection] == symbols
    assert [row["direction"] for row in selection].count("LONG") == 5
    assert [row["direction"] for row in selection].count("SHORT") == 5

    duplicate = csv_text.replace(f"{symbols[1]},LONG", f"{symbols[0]},LONG", 1)
    try:
        parse_selection_csv(duplicate, universe)
    except ValueError as exc:
        assert "repeats" in str(exc)
    else:
        raise AssertionError("duplicate actual MIS symbol was accepted")

    outside = csv_text.replace(symbols[0], "NOT_IN_DHAN_MIS", 1)
    try:
        parse_selection_csv(outside, universe)
    except ValueError as exc:
        assert "outside the Dhan MIS universe" in str(exc)
    else:
        raise AssertionError("symbol outside actual MIS universe was accepted")


def test_all_symbols_process_concurrently_without_cross_symbol_blocking():
    symbols = [f"S{index:02d}" for index in range(20)]
    runtime, _store, broker, mappings = make_runtime(symbols)
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=timezone.utc)

    with ThreadPoolExecutor(max_workers=20) as pool:
        list(pool.map(lambda row: runtime.on_tick(
            Tick(row["security_id"], Decimal("99"), stamp, 1, stamp)), mappings.values()))
        results = list(pool.map(lambda row: runtime.on_tick(
            Tick(row["security_id"], Decimal("101"), stamp, 1, stamp)), mappings.values()))

    assert sum(len(rows) for rows in results) == 20
    assert len(broker.calls) == 20
    assert {row["security_id"] for row in broker.calls} == {str(i) for i in range(1, 21)}


def test_same_symbol_concurrent_cross_has_one_order_and_no_deadlock():
    runtime, _store, broker, _mappings = make_runtime(["ABC"])
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=timezone.utc)
    runtime.on_tick(Tick("1", Decimal("99"), stamp, 1, stamp))

    barrier = threading.Barrier(8)

    def cross():
        barrier.wait()
        return runtime.on_tick(Tick("1", Decimal("101"), stamp, 1, stamp))

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(cross) for _ in range(8)]
        results = [future.result(timeout=2) for future in futures]

    assert len(broker.calls) == 1
    assert sum(bool(row) and row[0]["status"] == "ACKNOWLEDGED" for row in results) == 1


def test_live_order_io_is_async_and_does_not_block_tick_callback():
    store = ConcurrentStore()
    entered = threading.Event()
    release = threading.Event()

    class SlowBroker(ConcurrentBroker):
        def market_order(self, **payload):
            entered.set()
            release.wait(2)
            return super().market_order(**payload)

    broker = SlowBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1),
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST),
        async_orders=True,
    )
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}},
                         {"ABC": {"high": "100", "low": "95"}})
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=timezone.utc)
    runtime.on_tick(Tick("1", Decimal("99"), stamp, 1, stamp))
    started = time.perf_counter()
    result = runtime.on_tick(Tick("1", Decimal("101"), stamp, 1, stamp))
    elapsed = time.perf_counter() - started
    assert result[0]["status"] == "QUEUED"
    assert elapsed < 0.08
    assert entered.wait(1)
    release.set()
    runtime.stop()
    assert len(broker.calls) == 1


def test_async_order_worker_failure_is_visible_in_runtime_telemetry():
    class BrokenStore(ConcurrentStore):
        def reserve_intent(self, record):
            raise RuntimeError("database unavailable")

    runtime = DhanExecutionRuntime(
        broker=ConcurrentBroker(), store=BrokenStore(), readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1),
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST),
        async_orders=True,
    )
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": "LONG"}],
                         {"ABC": {"security_id": "1"}},
                         {"ABC": {"high": "100", "low": "95"}})
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=timezone.utc)
    runtime.on_tick(Tick("1", Decimal("99"), stamp, 1, stamp))
    result = runtime.on_tick(Tick("1", Decimal("101"), stamp, 1, stamp))
    assert result[0]["status"] == "QUEUED"
    deadline = time.monotonic() + 1
    while not runtime.worker_errors() and time.monotonic() < deadline:
        time.sleep(0.01)
    runtime.stop()
    assert runtime.worker_errors() == ["RuntimeError"]


def test_tick_callback_does_not_wait_for_tick_persistence():
    saved = []
    saved_lock = threading.Lock()

    class SlowLedger:
        def save_tick(self, *args):
            time.sleep(0.15)
            with saved_lock:
                saved.append(args)

    class Feed:
        def __init__(self, *args):
            pass

        def stop(self):
            pass

        def configure(self, *args):
            pass

        def clear(self):
            pass

    class Api:
        client_id = "client"

        def feed_token(self):
            return "token"

    coordinator = DhanSessionCoordinator(api=Api(), ledger=SlowLedger(), feed_factory=Feed)
    coordinator._session_date = DAY
    coordinator._mapping = {"ABC": {"security_id": "1"}}
    coordinator._accept_ticks = True
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=timezone.utc)

    started = time.perf_counter()
    coordinator.on_tick(Tick("1", 100, stamp, 1, stamp))
    elapsed = time.perf_counter() - started
    assert elapsed < 0.08

    coordinator.stop()
    assert saved == []


def test_clear_and_reconfigure_restarts_the_candle_worker_pool():
    class Feed:
        def __init__(self, *args):
            self.configured = []

        def configure(self, instruments):
            self.configured.append(list(instruments))

        def clear(self):
            pass

        def stop(self):
            pass

    class Api:
        client_id = "client"

        def feed_token(self):
            return "token"

    class Ledger:
        def opening_ranges(self, _day):
            return {}

    coordinator = DhanSessionCoordinator(api=Api(), ledger=Ledger(), feed_factory=Feed,
                                         clock=lambda: datetime(2026, 12, 18, 8, 30, tzinfo=IST))
    coordinator.configure(DAY, [{"symbol": "ABC", "direction": "LONG"}],
                          {"ABC": {"security_id": "1"}})
    coordinator.clear_selection()
    coordinator.configure(DAY, [{"symbol": "XYZ", "direction": "SHORT"}],
                          {"XYZ": {"security_id": "2"}})
    assert coordinator.feed.configured == [["1"], ["2"]]
    coordinator.stop()


def test_read_only_dhan_request_retries_once_but_order_transport_does_not():
    class Response:
        status_code = 200

        def raise_for_status(self):
            pass

        def json(self):
            return {"dhanClientId": "client"}

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url))
            if len(self.calls) == 1:
                raise requests.ConnectionError("temporary read transport failure")
            return Response()

        def post(self, *args, **kwargs):
            return Response()

    session = Session()
    api = DhanApi("client", "pin", "secret", session=session)
    api._token = "token"
    api._expires_at = datetime.now(IST)
    api._expires_at = api._expires_at.replace(year=api._expires_at.year + 1)
    assert api.profile()["authenticated"] is True
    assert len(session.calls) == 2

    class OrderSession(Session):
        def request(self, method, url, **kwargs):
            self.calls.append((method, url))
            raise requests.ConnectionError("order transport failure")

    order_session = OrderSession()
    order_api = DhanApi("client", "pin", "secret", session=order_session)
    order_api._token = "token"
    order_api._expires_at = api._expires_at
    try:
        order_api.market_order(security_id="1", direction="LONG", quantity=1,
                               correlation_id="stress-order")
    except requests.ConnectionError:
        pass
    else:
        raise AssertionError("order transport failure should propagate")
    assert len(order_session.calls) == 1


def test_fifty_open_positions_receive_eod_exit_intents_and_orders():
    symbols = [f"S{index:03d}" for index in range(50)]
    positions = []
    for index, symbol in enumerate(symbols):
        from dhan_desk_v2.runtime import Position
        positions.append(Position(f"pos-{index}", DAY, symbol, str(index + 1),
            "LONG", 1, Decimal("100"), Decimal("105"), Decimal("95"), None))

    store = ConcurrentStore()
    store.positions = {position.symbol: position for position in positions}
    broker = ConcurrentBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(eod_time="15:00"),
        clock=lambda: datetime(2026, 12, 18, 15, 0, tzinfo=IST),
        async_orders=True)
    mappings = {symbol: {"security_id": str(index + 1)}
                for index, symbol in enumerate(symbols)}
    runtime.load_session(DAY, [], mappings, {})
    results = runtime.on_timer()
    deadline = time.monotonic() + 3
    while len(broker.calls) < 50 and time.monotonic() < deadline:
        time.sleep(0.01)
    runtime.stop()

    assert len(results) == 50
    assert len(broker.calls) == 50
    assert {row["security_id"] for row in broker.calls} == {str(index + 1) for index in range(50)}
