"""Concurrency, duplicate-call and queue backpressure tests."""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from fastapi import HTTPException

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


class ConcurrentStore:
    def __init__(self, positions=None):
        self.lock = threading.RLock()
        self.intents = {}
        self.positions = list(positions or [])
        self.events = []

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

    def list_positions(self, day=None):
        with self.lock:
            return [{
                "position_id": p.position_id, "symbol": p.symbol,
                "security_id": p.security_id, "direction": p.direction,
                "quantity": p.quantity, "average_fill": float(p.average_fill),
                "stop_price": (None if p.stop_price is None else float(p.stop_price)),
                "session_date": p.session_date.isoformat(),
            } for p in self.positions]

    def position_exit_intent(self, position_id):
        with self.lock:
            rows = [row for row in self.intents.values()
                    if row.get("intent_type") == "EXIT"
                    and row.get("position_id") == position_id]
            return dict(rows[-1]) if rows else None

    def confirm_position(self, intent_id, position):
        with self.lock:
            self.positions.append(position)
            if intent_id in self.intents:
                self.intents[intent_id]["status"] = "FILLED"

    def record_event(self, day, event_type, detail):
        with self.lock:
            self.events.append((day, event_type, dict(detail)))


class BlockingBroker:
    authenticated = True

    def __init__(self):
        self.lock = threading.Lock()
        self.calls = []
        self.started = threading.Event()
        self.release = threading.Event()

    def market_order(self, **payload):
        with self.lock:
            self.calls.append(dict(payload))
        self.started.set()
        if not self.release.wait(5.0):
            raise RuntimeError("test broker gate timed out")
        return {"orderId": f"order-{len(self.calls)}"}


def wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return False


def test_async_queue_backpressure_inflight_duplicate_and_retry(monkeypatch):
    monkeypatch.setenv("DHAN_ORDER_WORKERS", "1")
    monkeypatch.setenv("DHAN_ORDER_QUEUE_SIZE", "1")
    store = ConcurrentStore()
    broker = BlockingBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW,
        async_orders=True)
    runtime.load_session(
        DAY,
        [{"symbol": "A", "direction": "LONG"},
         {"symbol": "B", "direction": "LONG"}],
        {"A": {"security_id": "1"}, "B": {"security_id": "2"}},
        {"A": {"high": "101", "low": "99"},
         "B": {"high": "101", "low": "99"}})
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("1", 100.5, stamp, 1, stamp))
    runtime.on_tick(Tick("2", 100.5, stamp, 1, stamp))
    try:
        first = runtime.on_tick(Tick("1", 102, stamp, 1, stamp))
        assert first[0]["status"] == "QUEUED"
        assert broker.started.wait(2.0)
        # Same symbol crossing again while the first order is in flight is
        # rejected synchronously by the inflight set.
        runtime.on_tick(Tick("1", 100.5, stamp, 1, stamp))
        duplicate = runtime.on_tick(Tick("1", 102, stamp, 1, stamp))
        assert duplicate[0]["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
        # Queue capacity is one in-flight order; another symbol is backpressured.
        backpressure = runtime.on_tick(Tick("2", 102, stamp, 1, stamp))
        assert backpressure[0]["status"] == "BACKPRESSURE"
        telemetry = runtime.telemetry()
        assert telemetry["inflight_orders"] == 1
        assert telemetry["backpressure_events"] == 1
        assert len(broker.calls) == 1

        broker.release.set()
        assert wait_until(lambda: runtime.telemetry()["inflight_orders"] == 0
                          and store.intents.get(next(iter(store.intents))) is not None
                          and all(row["status"] == "ACKNOWLEDGED"
                                  for row in list(store.intents.values())))
        # The previously backpressured symbol can safely retry once capacity frees.
        runtime.on_tick(Tick("2", 100.5, stamp, 1, stamp))
        retry = runtime.on_tick(Tick("2", 102, stamp, 1, stamp))
        assert retry[0]["status"] == "QUEUED"
        assert wait_until(lambda: len(store.intents) == 2
                          and all(row["status"] == "ACKNOWLEDGED"
                                  for row in store.intents.values())
                          and runtime.telemetry()["inflight_orders"] == 0)
        assert [call["security_id"] for call in broker.calls] == ["1", "2"]

        # A later cross for an already acknowledged entry cannot re-send it.
        runtime.on_tick(Tick("1", 100.5, stamp, 1, stamp))
        runtime.on_tick(Tick("1", 102, stamp, 1, stamp))
        assert wait_until(lambda: runtime.telemetry()["inflight_orders"] == 0)
        assert len(broker.calls) == 2
        assert len(store.intents) == 2
        assert all(row["status"] == "ACKNOWLEDGED"
                   for row in store.intents.values())
    finally:
        broker.release.set()
        runtime.stop()


def test_concurrent_stop_eod_manual_share_one_reserved_exit():
    position = Position("pos-1", DAY, "ABC", "123", "LONG", 2,
                        Decimal("100"), Decimal("105"), Decimal("95"), Decimal("99"))
    store = ConcurrentStore([position])

    class SlowBroker:
        def __init__(self):
            self.lock = threading.Lock()
            self.calls = []

        def market_order(self, **payload):
            with self.lock:
                self.calls.append(dict(payload))
            time.sleep(0.05)
            return {"orderId": "only-exit"}

    broker = SlowBroker()
    at_eod = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(eod_time="15:00"), clock=lambda: at_eod)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    stamp = at_eod.astimezone(timezone.utc)
    barrier = threading.Barrier(3)

    def stop_tick():
        barrier.wait()
        return runtime.on_tick(Tick("123", 98, stamp, 1, stamp))

    def eod_timer():
        barrier.wait()
        return runtime.on_timer()

    def manual():
        barrier.wait()
        return runtime.manual_close("pos-1")

    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(fn) for fn in (stop_tick, eod_timer, manual)]
        outcomes = []
        for future in futures:
            value = future.result(timeout=3)
            outcomes.append(value[0] if isinstance(value, list) else value)

    statuses = [row["status"] for row in outcomes]
    assert statuses.count("ACKNOWLEDGED") == 1
    assert statuses.count("DUPLICATE_OR_ALREADY_RESERVED") == 2
    assert len(broker.calls) == 1
    assert broker.calls[0]["direction"] == "SHORT"
    assert broker.calls[0]["quantity"] == 2
    assert len(store.intents) == 1
    exit_intent = next(iter(store.intents.values()))
    assert exit_intent["status"] == "ACKNOWLEDGED"
    assert exit_intent["intent_type"] == "EXIT"


def test_concurrent_manual_close_endpoint_calls_submit_one_exit(monkeypatch):
    position = Position("pos-1", DAY, "ABC", "123", "LONG", 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    store = ConcurrentStore([position])
    broker = BlockingBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW,
        async_orders=True)
    runtime.load_session(DAY, [], {"ABC": {"security_id": "123"}}, {})
    monkeypatch.setattr(service, "ledger", store)
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    monkeypatch.setattr(service, "runtime_readiness", lambda: ready())
    barrier = threading.Barrier(8)

    def call_close():
        barrier.wait()
        try:
            return 200, service.close_open_position("pos-1")
        except HTTPException as exc:
            return exc.status_code, exc.detail

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = [future.result(timeout=3) for future in
                         [pool.submit(call_close) for _ in range(8)]]
        success = [body for code, body in responses if code == 200]
        conflicts = [body for code, body in responses if code == 409]
        assert len(success) == 1
        assert len(conflicts) == 7
        assert success[0]["queued"] is True
        assert success[0]["submitted"] is True
        assert success[0]["terminal"] is False
        assert success[0]["reconciled"] is False
        assert success[0]["position_id"] == "pos-1"
        assert broker.started.wait(2.0)
        assert len(broker.calls) == 1
        broker.release.set()
        assert wait_until(lambda: len(store.intents) == 1
                          and next(iter(store.intents.values()))["status"] == "ACKNOWLEDGED"
                          and runtime.telemetry()["inflight_orders"] == 0)
        assert [row["intent_type"] for row in store.intents.values()] == ["EXIT"]
        with pytest.raises(HTTPException) as error:
            service.close_open_position("pos-1")
        assert error.value.status_code == 409
        assert len(broker.calls) == 1
    finally:
        broker.release.set()
        runtime.stop()
