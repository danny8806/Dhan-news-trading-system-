"""Multi-symbol isolation matrix for Dhan Desk V2.

The matrix runs 27 distinct failure stages at 6, 10, 25 and 30 symbols.  Each
stage proves that one failing symbol or subsystem is isolated while healthy
symbols keep flowing, orders are never silently capped or duplicated, waits are
bounded and structured logs carry the required fields without secrets.
"""
from __future__ import annotations

import asyncio
import json
import logging
import struct
import threading
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
import requests

import dhan_desk_v2.app as service
from dhan_desk_v2.dhan_api import DhanOrderRejectedError
from dhan_desk_v2.domain import DeskSettings, parse_selection_csv
from dhan_desk_v2.instrument_map import Instrument, parse_master, parse_master_partial
from dhan_desk_v2.market_feed import DhanTickerFeed, Tick, subscription_messages
from dhan_desk_v2.observability import log_event, safe_error, sanitize
from dhan_desk_v2.order_update import OrderUpdateSupervisor
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)  # Friday, regular NSE session
NOW = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
COUNTS = [6, 10, 25, 30]
STAGES = [
    "csv_malformed",
    "csv_outside",
    "mapping_missing",
    "mapping_ambiguous",
    "mapping_duplicate",
    "mapping_lookup_failure",
    "mapping_invalid_id",
    "feed_decode",
    "feed_callback",
    "feed_state_callback",
    "feed_subscribe_send_error",
    "tick_invalid_price",
    "tick_stale",
    "tick_bad_timestamp",
    "tick_signal_error",
    "candle_timeout",
    "candle_malformed",
    "candle_persist",
    "candle_callback",
    "order_reserve_error",
    "order_broker_reject",
    "order_timeout",
    "order_malformed_response",
    "order_queue_backpressure",
    "reconcile_intent_error",
    "exit_dispatch_error",
    "order_update_malformed_callback",
]
MASTER_HEADER = (
    "SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_INSTRUMENT_NAME,"
    "SEM_SMST_SECURITY_ID,SEM_TRADING_SYMBOL\n"
)
REQUIRED_LOG_FIELDS = ("symbol", "stage", "error", "retry_count", "final_outcome")


def symbols_for(count: int) -> list[str]:
    return [f"S{index:03d}" for index in range(count)]


def security_ids_for(count: int) -> list[str]:
    return [str(1000 + index) for index in range(count)]


def mapping_for(symbols: list[str]) -> dict[str, dict[str, str]]:
    return {symbol: {"security_id": str(1000 + index)}
            for index, symbol in enumerate(symbols)}


def ready(**overrides) -> dict[str, bool]:
    checks = {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "live_switch")}
    checks.update(overrides)
    return checks


def wait_until(predicate, timeout: float = 4.0, message: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    pytest.fail(f"Timed out after {timeout}s waiting for {message}")


def structured_records(caplog) -> list[dict]:
    rows = []
    for record in caplog.records:
        message = record.getMessage()
        _prefix, separator, raw = message.partition(" {")
        if not separator:
            continue
        try:
            payload = json.loads("{" + raw)
        except ValueError:
            continue
        if isinstance(payload, dict):
            rows.append(payload)
    return rows


def assert_log_contract(caplog, *, stage: str, final_outcome: str | None = None,
                        symbol: str | None = None, error: str | None = None,
                        min_retry: int = 0) -> list[dict]:
    # Ledger terminal status is written before the worker emits its final log.
    # Wait for that independent event before inspecting the log contract.
    wait_until(lambda: any(
        row.get("stage") == stage
        and (symbol is None or row.get("symbol") == symbol)
        and (final_outcome is None or row.get("final_outcome") == final_outcome)
        and (error is None or row.get("error") == error)
        for row in structured_records(caplog)),
        timeout=4.0, message=f"log event {stage}/{final_outcome}/{symbol}")
    rows = [row for row in structured_records(caplog) if row.get("stage") == stage]
    assert rows, f"no structured log for stage={stage}: "
    if symbol is not None:
        rows = [row for row in rows if row.get("symbol") == symbol]
        assert rows, f"no structured log for stage={stage} symbol={symbol}"
    for row in rows:
        for field in REQUIRED_LOG_FIELDS:
            assert field in row, f"missing {field} in {row}"
        assert row["retry_count"] >= min_retry
    if final_outcome is not None:
        rows = [row for row in rows if row.get("final_outcome") == final_outcome]
        assert rows, f"no log with final_outcome={final_outcome}"
    if error is not None:
        assert any(row.get("error") == error for row in rows), (
            f"no log with error={error}: {rows}")
    return rows


def assert_no_secrets(caplog, *secrets: str) -> None:
    combined = "\n".join(record.getMessage() for record in caplog.records)
    for secret in secrets:
        assert secret not in combined, f"secret leaked into logs: {secret}"


class Store:
    def __init__(self):
        self.lock = threading.RLock()
        self.intents: dict[str, dict] = {}
        self.positions: list[Position] = []

    def reserve_intent(self, record: dict) -> bool:
        with self.lock:
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = {**record, "status": "RESERVED"}
            return True

    def update_intent(self, intent_id: str, status: str, detail: dict) -> None:
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day: date) -> list[Position]:
        with self.lock:
            return list(self.positions)

    def confirm_position(self, intent_id: str, position: Position) -> None:
        with self.lock:
            self.positions.append(position)
            if intent_id in self.intents:
                self.intents[intent_id]["status"] = "FILLED"

    def intents_by_symbol(self) -> dict[str, dict]:
        with self.lock:
            return {row["symbol"]: dict(row) for row in self.intents.values()}


class Broker:
    def __init__(self, failing_security: str | None = None, behaviour: str = "reject"):
        self.lock = threading.Lock()
        self.calls: list[dict] = []
        self.failing_security = failing_security
        self.behaviour = behaviour

    def market_order(self, **payload):
        with self.lock:
            self.calls.append(dict(payload))
            call_number = len(self.calls)
        if payload["security_id"] == self.failing_security:
            if self.behaviour == "reject":
                raise DhanOrderRejectedError("fixture rejection")
            if self.behaviour == "timeout":
                raise TimeoutError("fixture timeout")
            if self.behaviour == "malformed":
                return {"unexpected": "shape"}
        return {"orderId": f"order-{payload['security_id']}-{call_number}"}


def make_entry_runtime(count: int, *, broker: Broker, store: Store,
                       async_orders: bool = False,
                       settings: DeskSettings | None = None) -> DhanExecutionRuntime:
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: settings or DeskSettings(quantity=1),
        clock=lambda: NOW, async_orders=async_orders)
    symbols = symbols_for(count)
    runtime.load_session(
        DAY,
        [{"symbol": symbol, "direction": "LONG"} for symbol in symbols],
        mapping_for(symbols),
        {symbol: {"high": "101", "low": "99"} for symbol in symbols})
    return runtime


def seed_then_cross(runtime: DhanExecutionRuntime, security_id: str, stamp: datetime,
                    *, crossing_price=Decimal("102")) -> list[dict]:
    runtime.on_tick(Tick(security_id, Decimal("100"), stamp, 1, stamp))
    return runtime.on_tick(Tick(security_id, crossing_price, stamp, 1, stamp))


def ticker_packet(security_id: str, ltp: float = 100.5, ltt: int = 1797651900,
                  code: int = 2, segment: int = 1) -> bytes:
    return struct.pack("<BHBIfI", code, 16, segment, int(security_id), ltp, ltt)


class FastStop(threading.Event):
    """Event whose timed waits return immediately while recording durations."""

    def __init__(self):
        super().__init__()
        self.timeouts: list[float] = []

    def wait(self, timeout=None):
        if timeout is None:
            return super().wait()
        self.timeouts.append(float(timeout))
        return self.is_set()


class FeedSocket:
    def __init__(self, url, callbacks, run):
        self.url = url
        self.callbacks = callbacks
        self.run = run
        self.sent: list[str] = []
        self.closed = threading.Event()

    def send(self, message):
        self.sent.append(message)

    def run_forever(self, **_kwargs):
        self.run(self)

    def close(self):
        self.closed.set()


def run_feed_script(symbols: list[str], security_ids: list[str], script, *,
                    on_tick=None, on_state=None, token: str = "fixture-token"):
    created: list[FeedSocket] = []

    def factory(url, **callbacks):
        socket = FeedSocket(url, callbacks, lambda ws: script(ws, callbacks, created))
        created.append(socket)
        return socket

    feed = DhanTickerFeed(
        "fixture-client", lambda: token,
        on_tick or (lambda _tick: None), on_state or (lambda _state: None),
        socket_factory=factory)
    return feed, created


# ---------------------------------------------------------------------------
# Stage implementations
# ---------------------------------------------------------------------------

def stage_csv_malformed(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    universe = set(symbols)
    rows = ["symbol,direction"]
    for index, symbol in enumerate(symbols):
        rows.append(f"{symbol},LONG,EXTRA" if index == 1 else f"{symbol},LONG")
    with pytest.raises(ValueError, match="must contain symbol,direction"):
        parse_selection_csv("\n".join(rows) + "\n", universe)
    clean = "symbol,direction\n" + "\n".join(
        f"{symbol},LONG" for index, symbol in enumerate(symbols) if index != 1) + "\n"
    parsed = parse_selection_csv(clean, universe)
    assert len(parsed) == count - 1
    assert all(row["symbol"] != symbols[1] for row in parsed)


def stage_csv_outside(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    universe = set(symbols)
    rows = ["symbol,direction"]
    for index, symbol in enumerate(symbols):
        rows.append(f"OUTSIDE{index},LONG" if index == 1 else f"{symbol},LONG")
    with pytest.raises(ValueError, match="outside the Dhan MIS universe"):
        parse_selection_csv("\n".join(rows) + "\n", universe)
    clean = "symbol,direction\n" + "\n".join(
        f"{symbol},LONG" for index, symbol in enumerate(symbols) if index != 1) + "\n"
    parsed = parse_selection_csv(clean, universe)
    assert len(parsed) == count - 1


def _master_rows(symbols, ids):
    return "".join(f"NSE,E,EQUITY,{ids[i]},{symbol}\n"
                   for i, symbol in enumerate(symbols))


def stage_mapping_missing(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    rows = []
    for index, symbol in enumerate(symbols):
        exchange = "BSE" if index == 1 else "NSE"
        rows.append(f"{exchange},E,EQUITY,{ids[index]},{symbol}\n")
    master = MASTER_HEADER + "".join(rows)
    universe = set(symbols)
    mapping, errors = parse_master_partial(master, universe, universe)
    assert set(mapping) == set(symbols) - {symbols[1]}
    assert set(errors) == {symbols[1]}
    assert "missing" in errors[symbols[1]]
    with pytest.raises(ValueError, match="missing"):
        parse_master(master, universe, universe)


def stage_mapping_ambiguous(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    rows = []
    for index, symbol in enumerate(symbols):
        rows.append(f"NSE,E,EQUITY,{ids[index]},{symbol}\n")
        if index == 1:
            rows.append(f"NSE,E,EQUITY,{int(ids[index]) + 50000},{symbol}\n")
    master = MASTER_HEADER + "".join(rows)
    universe = set(symbols)
    mapping, errors = parse_master_partial(master, universe, universe)
    assert set(mapping) == set(symbols) - {symbols[1]}
    assert set(errors) == {symbols[1]}
    assert "ambiguous" in errors[symbols[1]]
    with pytest.raises(ValueError, match="ambiguous"):
        parse_master(master, universe, universe)


def stage_mapping_duplicate(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    duplicate_symbols = {symbols[1], symbols[0]}
    ids[1] = ids[0]
    master = MASTER_HEADER + _master_rows(symbols, ids)
    universe = set(symbols)
    mapping, errors = parse_master_partial(master, universe, universe)
    assert set(mapping) == set(symbols) - duplicate_symbols
    assert set(errors) == duplicate_symbols
    assert all("duplicate" in value for value in errors.values())
    with pytest.raises(ValueError, match="duplicate security_id"):
        parse_master(master, universe, universe)


class _FakeBodyRequest:
    def __init__(self, body: str):
        self._body = body

    async def body(self) -> bytes:
        return self._body.encode("utf-8")


class _LockLedger:
    def __init__(self):
        self.sessions = {}
        self.saved = []
        self.mapping_saves = []

    def session(self, day):
        return dict(self.sessions.setdefault(day, {
            "session_date": day.isoformat(), "selection": None, "sha256": None,
            "locked": False, "updated_at": None, "mapping": None}))

    def save_selection(self, day, selection, digest):
        self.sessions[day] = {**self.session(day), "selection": selection,
                              "sha256": digest, "locked": True}
        self.saved.append((day, selection, digest))

    def save_mapping(self, day, mapping, digest):
        self.sessions[day].update(mapping=mapping, mapping_sha256=digest)
        self.mapping_saves.append((day, mapping, digest))

    def read_control(self):
        return False

    def opening_ranges(self, _day):
        return {}


class _FailingMaster:
    def resolve_partial(self, _symbols, _allowed):
        raise requests.ConnectionError("wss://images.dhan.co?token=fixture-token")


class _WorkingMaster:
    def resolve_partial(self, symbols, _allowed):
        ordered = sorted(symbols)
        return ({symbol: Instrument(symbol, str(2000 + index))
                 for index, symbol in enumerate(ordered)}, {})


def stage_mapping_lookup_failure(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    csv_text = "symbol,direction\n" + "\n".join(f"{s},LONG" for s in symbols) + "\n"
    db = _LockLedger()
    monkeypatch.setattr(service, "ledger", db)
    monkeypatch.setattr(service, "execution_runtime", None)
    monkeypatch.setattr(service, "session_coordinator", None)
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    monkeypatch.setattr(service, "load_universe", lambda: set(symbols))
    monkeypatch.setattr(service, "instrument_master", _FailingMaster())
    response = asyncio.run(service.lock_csv(_FakeBodyRequest(csv_text)))
    assert response["locked"] is True
    assert response["mapping_ready"] is False
    assert response["mapping_error"] == "ConnectionError"
    assert len(response["selection"]) == count
    assert response["mapping_errors"] == {}
    assert len(db.saved) == 1 and len(db.saved[0][1]) == count
    assert db.mapping_saves == []

    monkeypatch.setattr(service, "instrument_master", _WorkingMaster())
    refreshed = service.refresh_mapping()
    assert refreshed["mapping_ready"] is True
    assert set(refreshed["mapping"]) == set(symbols)
    assert len(db.mapping_saves) == 1
    assert_log_contract(caplog, stage="csv_lock_mapping", error="ConnectionError",
                        final_outcome="MAPPING_FAILED")
    assert_no_secrets(caplog, "fixture-token")


class _NoopFeed:
    def __init__(self, *args):
        self.configured = []

    def configure(self, security_ids):
        self.configured.append(list(security_ids))

    def clear(self):
        pass

    def stop(self):
        pass


def stage_mapping_invalid_id(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    bad_mapping = mapping_for(symbols)
    bad_mapping[symbols[1]] = {"security_id": "not-decimal"}
    signals = [{"symbol": symbol, "direction": "LONG"} for symbol in symbols]
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    runtime = DhanExecutionRuntime(
        broker=Broker(), store=Store(), readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW)
    with pytest.raises(ValueError, match="invalid security_id"):
        runtime.load_session(DAY, signals, bad_mapping, ranges)
    assert getattr(runtime, "_session_date", None) is None
    assert runtime._mappings == {}

    ready_mapping = mapping_for(symbols)
    runtime.load_session(DAY, signals, ready_mapping, ranges)
    assert runtime._session_date == DAY
    assert len(runtime._mappings) == count

    coordinator = DhanSessionCoordinator(
        api=type("Api", (), {"client_id": "c", "feed_token": lambda self: "t"})(),
        ledger=type("Ledger", (), {"opening_ranges": lambda self, _d: {},
                                   "save_opening_range": lambda self, *a: None})(),
        feed_factory=_NoopFeed,
        clock=lambda: datetime(2026, 12, 18, 8, 30, tzinfo=IST))
    try:
        with pytest.raises(ValueError, match="Invalid Dhan security_id"):
            coordinator.configure(DAY, signals, bad_mapping)
        assert coordinator.feed.configured == []
        assert coordinator._session_date is None
        coordinator.configure(DAY, signals, ready_mapping)
        assert len(coordinator.feed.configured) == 1
        assert set(coordinator.feed.configured[0]) == {
            str(1000 + index) for index in range(count)}
        assert set(coordinator._mapping) == set(symbols)
    finally:
        coordinator.stop()


def _run_feed_stage(symbols, security_ids, monkeypatch, contract, *,
                     with_secret_callback=False, state_raises=False):
    pass


def stage_feed_decode(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    received = []
    stop = threading.Event()

    def script(ws, callbacks, _created):
        callbacks["on_open"](ws)
        callbacks["on_data"](ws, b"short", 2, True)
        callbacks["on_data"](ws, ticker_packet("1", segment=2), 2, True)
        callbacks["on_data"](ws, ticker_packet("1"), 1, True)  # text ignored
        for security_id in ids:
            callbacks["on_data"](ws, ticker_packet(security_id), 2, True)
        stop.set()

    feed, sockets = run_feed_script(symbols, ids, script, on_tick=received.append)
    feed.run([("NSE_EQ", security_id) for security_id in ids], stop)
    assert len(sockets) == 1
    assert "token=fixture-token" in sockets[0].url
    sent = [json.loads(message) for message in sockets[0].sent]
    assert len(sent) == 1 and sent[0]["InstrumentCount"] == count
    assert {row["SecurityId"] for row in sent[0]["InstrumentList"]} == set(ids)
    assert [tick.security_id for tick in received] == ids
    assert feed.malformed_packets == 2
    rows = assert_log_contract(caplog, stage="market_feed_decode", error="ValueError",
                               final_outcome="PACKET_ISOLATED")
    assert all(row["retry_count"] == 0 for row in rows)
    assert_no_secrets(caplog, "fixture-token")


def stage_feed_callback(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    received = []
    stop = threading.Event()

    def on_tick(tick):
        if tick.security_id == ids[1]:
            raise RuntimeError("token=secret-token-value wss://feed.invalid?token=fixture-token")
        received.append(tick)

    def script(ws, callbacks, _created):
        callbacks["on_open"](ws)
        for security_id in ids:
            callbacks["on_data"](ws, ticker_packet(security_id), 2, True)
        stop.set()

    feed, _sockets = run_feed_script(symbols, ids, script, on_tick=on_tick)
    feed.run([("NSE_EQ", security_id) for security_id in ids], stop)
    assert [tick.security_id for tick in received] == [
        security_id for index, security_id in enumerate(ids) if index != 1]
    assert feed.callback_errors == 1
    assert_log_contract(caplog, stage="market_feed_callback", symbol=ids[1],
                        error="RuntimeError", final_outcome="CALLBACK_ISOLATED")
    assert_no_secrets(caplog, "fixture-token", "secret-token-value")


def stage_feed_state_callback(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    received = []
    stop = threading.Event()

    def on_state(_state):
        raise RuntimeError("state-secret-token-value")

    def script(ws, callbacks, _created):
        callbacks["on_open"](ws)
        for security_id in ids:
            callbacks["on_data"](ws, ticker_packet(security_id), 2, True)
        stop.set()

    feed, sockets = run_feed_script(symbols, ids, script, on_tick=received.append,
                                    on_state=on_state)
    feed.run([("NSE_EQ", security_id) for security_id in ids], stop)
    assert [tick.security_id for tick in received] == ids
    assert len(sockets) == 1
    assert_log_contract(caplog, stage="market_feed_state", error="RuntimeError",
                        final_outcome="CALLBACK_ISOLATED")
    assert_no_secrets(caplog, "fixture-token", "state-secret-token-value")


def stage_feed_subscribe_send_error(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    received = []
    stop = FastStop()
    attempts = []

    def script_factory(fail_first):
        def script(ws, callbacks, _created):
            attempts.append(ws)
            if fail_first and len(attempts) == 1:
                original_send = ws.send

                def broken_send(message):
                    original_send(message)
                    raise RuntimeError("token=secret-token-value subscribe failure")

                ws.send = broken_send
                callbacks["on_open"](ws)
                return
            callbacks["on_open"](ws)
            for security_id in ids:
                callbacks["on_data"](ws, ticker_packet(security_id), 2, True)
            stop.set()
        return script

    created = []

    def factory(url, **callbacks):
        fail_first = not created
        script = script_factory(fail_first)
        socket = FeedSocket(url, callbacks, lambda ws: script(ws, callbacks, created))
        created.append(socket)
        return socket

    feed = DhanTickerFeed("fixture-client", lambda: "fixture-token",
                          received.append, lambda _state: None, socket_factory=factory)
    feed.run([("NSE_EQ", security_id) for security_id in ids], stop)
    assert len(created) == 2, "subscribe failure must reconnect once"
    assert created[0].closed.is_set()
    assert len(created[0].sent) == 1 and len(created[1].sent) == 1
    assert json.loads(created[1].sent[0])["InstrumentCount"] == count
    assert [tick.security_id for tick in received] == ids
    assert stop.timeouts and stop.timeouts[0] == 1.0
    assert_log_contract(caplog, stage="market_feed_subscribe", error="RuntimeError",
                        final_outcome="SUBSCRIBE_FAILED", symbol="-")
    assert_log_contract(caplog, stage="market_feed_reconnect", min_retry=1)
    assert_no_secrets(caplog, "fixture-token", "secret-token-value")


def _stage_tick_failure(count, caplog, failure: str):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    broker = Broker()
    store = Store()
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    if failure == "signal_error":
        ranges[symbols[1]] = {"high": "not-a-decimal", "low": "99"}
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW)
    runtime.load_session(
        DAY, [{"symbol": symbol, "direction": "LONG"} for symbol in symbols],
        mapping_for(symbols), ranges)
    stamp = NOW.astimezone(timezone.utc)
    for security_id in ids:
        runtime.on_tick(Tick(security_id, Decimal("100"), stamp, 1, stamp))

    failing_id = ids[1]
    if failure == "invalid_price":
        failed_result = runtime.on_tick(Tick(failing_id, float("nan"), stamp, 1, stamp))
    elif failure == "stale":
        stale = stamp - timedelta(seconds=300)
        failed_result = runtime.on_tick(Tick(failing_id, Decimal("102"), stamp, 1, stale))
    elif failure == "bad_timestamp":
        failed_result = runtime.on_tick(
            Tick(failing_id, Decimal("102"), stamp, 1, "not-a-datetime"))
    elif failure == "signal_error":
        failed_result = runtime.on_tick(Tick(failing_id, Decimal("102"), stamp, 1, stamp))
    else:
        raise AssertionError(failure)
    assert failed_result == []

    for index, security_id in enumerate(ids):
        if index == 1:
            continue
        result = runtime.on_tick(Tick(security_id, Decimal("102"), stamp, 1, stamp))
        assert result and result[0]["status"] == "ACKNOWLEDGED", (symbols[index], result)

    assert len(broker.calls) == count - 1
    assert {call["security_id"] for call in broker.calls} == {
        security_id for index, security_id in enumerate(ids) if index != 1}
    assert set(store.intents_by_symbol()) == set(symbols) - {symbols[1]}
    if failure == "invalid_price":
        assert runtime.telemetry()["invalid_ticks"] == 1
        assert_log_contract(caplog, stage="tick_validate", symbol=symbols[1],
                            error="NonFiniteOrNonPositivePrice",
                            final_outcome="IGNORED_INVALID_PRICE")
    elif failure == "stale":
        assert runtime.telemetry()["stale_ticks"] == 1
        assert_log_contract(caplog, stage="tick_stale", symbol=symbols[1],
                            error="StaleTick", final_outcome="IGNORED_STALE")
    elif failure == "bad_timestamp":
        assert runtime.telemetry()["invalid_ticks"] == 1
        assert_log_contract(caplog, stage="tick_validate", symbol=symbols[1],
                            error="TypeError", final_outcome="IGNORED_INVALID_TIMESTAMP")
    elif failure == "signal_error":
        assert_log_contract(caplog, stage="tick_signal", symbol=symbols[1],
                            error="InvalidOperation", final_outcome="ISOLATED")


def stage_tick_invalid_price(count, caplog, monkeypatch):
    _stage_tick_failure(count, caplog, "invalid_price")


def stage_tick_stale(count, caplog, monkeypatch):
    _stage_tick_failure(count, caplog, "stale")


def stage_tick_bad_timestamp(count, caplog, monkeypatch):
    _stage_tick_failure(count, caplog, "bad_timestamp")


def stage_tick_signal_error(count, caplog, monkeypatch):
    _stage_tick_failure(count, caplog, "signal_error")


class _CandleApi:
    def __init__(self, failing_security: str, behaviour: str, calls: list):
        self.client_id = "fixture-client"
        self.failing_security = failing_security
        self.behaviour = behaviour
        self.calls = calls
        self.lock = threading.Lock()

    def feed_token(self):
        return "fixture-token"

    def opening_candle(self, security_id, _day):
        with self.lock:
            self.calls.append(security_id)
        if security_id == self.failing_security:
            if self.behaviour == "timeout":
                raise TimeoutError("candle timeout")
            if self.behaviour == "malformed":
                return {"timestamp": [], "open": [], "high": [], "low": [], "close": []}
        return {"timestamp": [1797565500], "open": [100], "high": [101],
                "low": [99], "close": [100.5]}


class _CandleLedger:
    def __init__(self, failing_symbol: str, persist_failure: bool):
        self.failing_symbol = failing_symbol
        self.persist_failure = persist_failure
        self.saved: dict[str, dict] = {}

    def opening_ranges(self, _day):
        return dict(self.saved)

    def save_opening_range(self, _day, symbol, security_id, candle):
        if self.persist_failure and symbol == self.failing_symbol:
            raise RuntimeError("candle persist failed")
        self.saved[symbol] = {"security_id": security_id, **candle}


def stage_candle_timeout(count, caplog, monkeypatch):
    _run_candle_stage(count, caplog, "timeout")


def stage_candle_malformed(count, caplog, monkeypatch):
    _run_candle_stage(count, caplog, "malformed")


def stage_candle_persist(count, caplog, monkeypatch):
    _run_candle_stage(count, caplog, "persist")


def stage_candle_callback(count, caplog, monkeypatch):
    _run_candle_stage(count, caplog, "callback")


def _run_candle_stage(count: int, caplog, mode: str):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    failing_symbol = symbols[1]
    failing_security = ids[1]
    calls: list[str] = []
    api = _CandleApi(failing_security,
                     mode if mode in {"timeout", "malformed"} else "ok", calls)
    ledger = _CandleLedger(failing_symbol, persist_failure=(mode == "persist"))
    callback_attempts: list[str] = []

    def callback(symbol, _candle):
        callback_attempts.append(symbol)
        if mode == "callback" and symbol == failing_symbol:
            raise RuntimeError("callback failed")

    coordinator = DhanSessionCoordinator(
        api=api, ledger=ledger, feed_factory=_NoopFeed, clock=lambda: datetime(
            2026, 12, 18, 9, 16, 30, tzinfo=IST),
        on_opening_range_callback=callback if mode == "callback" else None)
    coordinator._mapping = mapping_for(symbols)
    coordinator._candle_batch_interval = 0.02
    coordinator._candle_retry_interval = 0.02
    stop = threading.Event()
    worker = threading.Thread(target=coordinator._opening_candle_loop,
                              args=(stop, DAY), daemon=True)
    worker.start()
    try:
        if mode == "callback":
            wait_until(lambda: len(ledger.saved) == count and len(callback_attempts) == count,
                       timeout=4.0, message="all candle callbacks")
            stop.set()
            worker.join(timeout=2)
            assert not worker.is_alive()
            assert set(ledger.saved) == set(symbols)
            assert set(callback_attempts) == set(symbols)
            assert len(calls) == len(set(calls)) == count
            assert_log_contract(caplog, stage="opening_candle_callback",
                                symbol=failing_symbol, error="RuntimeError",
                                final_outcome="CALLBACK_ISOLATED", min_retry=1)
            assert_log_contract(caplog, stage="opening_candle_fetch",
                                symbol=failing_symbol, final_outcome="SAVED")
        else:
            wait_until(lambda: len(ledger.saved) == count - 1
                       and calls.count(failing_security) >= 2,
                       timeout=4.0, message="candle isolation")
            stop.set()
            worker.join(timeout=2)
            assert not worker.is_alive()
            assert set(ledger.saved) == set(symbols) - {failing_symbol}
            healthy_ids = [sid for index, sid in enumerate(ids) if index != 1]
            for security_id in healthy_ids:
                assert calls.count(security_id) == 1
            assert calls.count(failing_security) >= 2
            if mode in {"timeout", "malformed"}:
                expected_error = "TimeoutError" if mode == "timeout" else "ValueError"
                assert_log_contract(caplog, stage="opening_candle_fetch",
                                    symbol=failing_symbol, error=expected_error,
                                    final_outcome="RETRY_QUEUED", min_retry=1)
            else:
                assert_log_contract(caplog, stage="opening_candle_persist",
                                    symbol=failing_symbol, error="RuntimeError",
                                    final_outcome="RETRY_QUEUED", min_retry=1)
        assert_no_secrets(caplog, "fixture-token")
    finally:
        stop.set()
        if worker.is_alive():
            worker.join(timeout=2)
        coordinator._candle_pool.shutdown(wait=True, cancel_futures=True)


class _ReserveFailureStore(Store):
    def __init__(self, failing_symbol: str):
        super().__init__()
        self.failing_symbol = failing_symbol

    def reserve_intent(self, record: dict) -> bool:
        if record["symbol"] == self.failing_symbol:
            raise RuntimeError("reserve intent failed")
        return super().reserve_intent(record)


def _run_async_entry(runtime: DhanExecutionRuntime, symbols: list[str],
                     ids: list[str], stamp: datetime) -> dict[str, list[dict]]:
    results = {}
    for symbol, security_id in zip(symbols, ids):
        results[symbol] = seed_then_cross(runtime, security_id, stamp)
    return results


def stage_order_reserve_error(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    stamp = NOW.astimezone(timezone.utc)
    store = _ReserveFailureStore(symbols[1])
    broker = Broker()
    runtime = make_entry_runtime(count, broker=broker, store=store, async_orders=True)
    try:
        results = _run_async_entry(runtime, symbols, ids, stamp)
        assert all(row[0]["status"] == "QUEUED" for row in results.values())
        wait_until(lambda: runtime.worker_errors() == ["RuntimeError"]
                   and len(store.intents_by_symbol()) == count - 1
                   and all(row["status"] == "ACKNOWLEDGED"
                           for row in store.intents_by_symbol().values())
                   and runtime.telemetry()["inflight_orders"] == 0,
                   timeout=4.0, message="reserve failure isolation")
        assert len(broker.calls) == count - 1
        assert {call["security_id"] for call in broker.calls} == {
            sid for index, sid in enumerate(ids) if index != 1}
        assert symbols[1] not in store.intents_by_symbol()
        assert runtime.telemetry()["inflight_orders"] == 0
        assert_log_contract(caplog, stage="order_worker", symbol=symbols[1],
                            error="RuntimeError", final_outcome="WORKER_ERROR")
    finally:
        runtime.stop()


def stage_order_broker_reject(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    stamp = NOW.astimezone(timezone.utc)
    store = Store()
    broker = Broker(failing_security=ids[1], behaviour="reject")
    runtime = make_entry_runtime(count, broker=broker, store=store, async_orders=True)
    try:
        _run_async_entry(runtime, symbols, ids, stamp)
        wait_until(lambda: len(store.intents_by_symbol()) == count
                   and store.intents_by_symbol()[symbols[1]]["status"] == "REJECTED"
                   and all(row["status"] == "ACKNOWLEDGED"
                           for symbol, row in store.intents_by_symbol().items()
                           if symbol != symbols[1]),
                   timeout=4.0, message="broker rejection isolation")
        failing_calls = [call for call in broker.calls
                         if call["security_id"] == ids[1]]
        healthy_calls = [call for call in broker.calls
                         if call["security_id"] != ids[1]]
        assert len(failing_calls) == 2
        assert failing_calls[0]["correlation_id"] == failing_calls[1]["correlation_id"]
        assert len(healthy_calls) == count - 1
        assert {call["security_id"] for call in healthy_calls} == {
            sid for index, sid in enumerate(ids) if index != 1}
        assert len({call["correlation_id"] for call in healthy_calls}) == count - 1
        accept_rows = assert_log_contract(
            caplog, stage="broker_order", symbol=symbols[1],
            error="DhanOrderRejectedError", final_outcome="REJECTED")
        final_rows = [row for row in accept_rows if row["final_outcome"] == "REJECTED"]
        assert len(final_rows) == 1 and final_rows[0]["retry_count"] == 2
        retry_rows = assert_log_contract(
            caplog, stage="broker_order", symbol=symbols[1],
            error="DhanOrderRejectedError", final_outcome="REJECTED_RETRY")
        assert len(retry_rows) == 1 and retry_rows[0]["retry_count"] == 1
        assert all(row["retry_count"] in {1, 2} for row in accept_rows)
    finally:
        runtime.stop()


def stage_order_timeout(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    stamp = NOW.astimezone(timezone.utc)
    store = Store()
    broker = Broker(failing_security=ids[1], behaviour="timeout")
    runtime = make_entry_runtime(count, broker=broker, store=store, async_orders=True)
    try:
        _run_async_entry(runtime, symbols, ids, stamp)
        wait_until(lambda: len(store.intents_by_symbol()) == count
                   and store.intents_by_symbol()[symbols[1]]["status"] == "SUBMISSION_UNKNOWN"
                   and all(row["status"] == "ACKNOWLEDGED"
                           for symbol, row in store.intents_by_symbol().items()
                           if symbol != symbols[1]),
                   timeout=4.0, message="order timeout isolation")
        assert len([call for call in broker.calls if call["security_id"] == ids[1]]) == 1
        assert len([call for call in broker.calls if call["security_id"] != ids[1]]) == count - 1
        assert_log_contract(caplog, stage="broker_order", symbol=symbols[1],
                            error="TimeoutError", final_outcome="SUBMISSION_UNKNOWN",
                            min_retry=1)
    finally:
        runtime.stop()


def stage_order_malformed_response(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    stamp = NOW.astimezone(timezone.utc)
    store = Store()
    broker = Broker(failing_security=ids[1], behaviour="malformed")
    runtime = make_entry_runtime(count, broker=broker, store=store, async_orders=True)
    try:
        _run_async_entry(runtime, symbols, ids, stamp)
        wait_until(lambda: len(store.intents_by_symbol()) == count
                   and store.intents_by_symbol()[symbols[1]]["status"] == "SUBMISSION_UNKNOWN"
                   and all(row["status"] == "ACKNOWLEDGED"
                           for symbol, row in store.intents_by_symbol().items()
                           if symbol != symbols[1]),
                   timeout=4.0, message="malformed order response isolation")
        assert len([call for call in broker.calls if call["security_id"] == ids[1]]) == 1
        assert_log_contract(caplog, stage="broker_order", symbol=symbols[1],
                            error="MalformedOrderResponse",
                            final_outcome="SUBMISSION_UNKNOWN", min_retry=1)
    finally:
        runtime.stop()


class _BlockingBroker:
    def __init__(self):
        self.lock = threading.Lock()
        self.calls: list[dict] = []
        self.release = threading.Event()

    def market_order(self, **payload):
        with self.lock:
            self.calls.append(dict(payload))
        if not self.release.wait(5.0):
            raise RuntimeError("broker gate timeout")
        return {"orderId": f"blocked-{payload['security_id']}-{len(self.calls)}"}


def stage_order_queue_backpressure(count, caplog, monkeypatch):
    monkeypatch.setenv("DHAN_ORDER_QUEUE_SIZE", str(count - 1))
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    stamp = NOW.astimezone(timezone.utc)
    store = Store()
    broker = _BlockingBroker()
    runtime = make_entry_runtime(count, broker=broker, store=store, async_orders=True)
    assert runtime._order_queue_limit == count - 1
    try:
        results = _run_async_entry(runtime, symbols, ids, stamp)
        for symbol in symbols[:-1]:
            assert results[symbol][0]["status"] == "QUEUED"
        assert results[symbols[-1]][0]["status"] == "BACKPRESSURE"
        wait_until(lambda: len(broker.calls) == min(count - 1, runtime._order_workers)
                   and runtime.telemetry()["inflight_orders"] == count - 1,
                   timeout=3.0, message="first queue wave")
        assert runtime.telemetry()["backpressure_events"] == 1
        assert {call["security_id"] for call in broker.calls} <= set(ids[:-1])
        broker.release.set()
        wait_until(lambda: len(store.intents_by_symbol()) == count - 1
                   and all(row["status"] == "ACKNOWLEDGED"
                           for row in store.intents_by_symbol().values())
                   and runtime.telemetry()["inflight_orders"] == 0
                   and len(broker.calls) == count - 1,
                   timeout=4.0, message="queued orders complete")
        assert {call["security_id"] for call in broker.calls} == set(ids[:-1])
        assert_log_contract(caplog, stage="order_queue", symbol=symbols[-1],
                            error="OrderQueueFull", final_outcome="BACKPRESSURE")

        # After a queue slot frees, the backpressured symbol can retry safely
        # and healthy symbols never receive a duplicate order.
        seed_then_cross(runtime, ids[-1], stamp)
        wait_until(lambda: symbols[-1] in store.intents_by_symbol()
                   and store.intents_by_symbol()[symbols[-1]]["status"] == "ACKNOWLEDGED",
                   timeout=4.0, message="backpressured symbol retry")
        by_security: dict[str, int] = {}
        for call in broker.calls:
            by_security[call["security_id"]] = by_security.get(call["security_id"], 0) + 1
        assert by_security == {security_id: 1 for security_id in ids}
    finally:
        broker.release.set()
        runtime.stop()


class _ReconcileLedger:
    def __init__(self, store: Store, ranges: dict[str, dict]):
        self.store = store
        self.ranges = ranges
        self.saved_books = None
        self.updates = []

    def save_broker_books(self, day, books):
        self.saved_books = (day, books)

    def opening_ranges(self, _day):
        return dict(self.ranges)

    def pending_intents(self, _day):
        with self.store.lock:
            return [dict(row, intent_id=key) for key, row in self.store.intents.items()
                    if row.get("intent_type") != "EXIT"]

    def open_positions(self, _day):
        with self.store.lock:
            return list(self.store.positions)

    def update_intent(self, intent_id, status, detail):
        self.updates.append((intent_id, status, detail))

    def update_position_quantity(self, _position_id, _quantity):
        pass

    def close_position(self, position_id):
        with self.store.lock:
            self.store.positions = [p for p in self.store.positions
                                    if p.position_id != position_id]


class _ReconcileBroker:
    authenticated = True

    def __init__(self, symbols, ids):
        self.books = {
            "orders": [{"orderId": f"order-{security_id}",
                        "correlationId": f"corr-{security_id}",
                        "orderStatus": "TRADED"}
                       for security_id in ids],
            "positions": [{"securityId": security_id, "netQty": 1,
                           "buyAvg": 100.25, "positionType": "LONG"}
                          for security_id in ids],
            "trades": [],
        }
        self.calls = 0

    def account_books(self):
        self.calls += 1
        return self.books


def stage_reconcile_intent_error(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    failing_symbol = symbols[1]
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    ranges[failing_symbol] = {"high": "not-a-decimal", "low": "99"}
    store = Store()
    for symbol, security_id in zip(symbols, ids):
        record = {
            "intent_id": f"intent-{security_id}", "session_date": DAY.isoformat(),
            "symbol": symbol, "security_id": security_id, "direction": "LONG",
            "quantity": 1, "intent_type": "ENTRY", "position_id": None,
            "correlation_id": f"corr-{security_id}",
            "broker_order_id": f"order-{security_id}", "status": "ACKNOWLEDGED",
        }
        store.intents[record["intent_id"]] = record
    ledger = _ReconcileLedger(store, ranges)
    broker = _ReconcileBroker(symbols, ids)
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW)
    runtime.load_session(DAY, [], mapping_for(symbols), ranges)
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)
    service.reconcile_broker_books()

    assert broker.calls == 1
    assert ledger.saved_books is not None
    assert len(runtime._positions) == count - 1
    assert failing_symbol not in runtime._positions
    assert all(symbol in runtime._positions for symbol in set(symbols) - {failing_symbol})
    assert_log_contract(caplog, stage="reconcile_intent", symbol=failing_symbol,
                        error="InvalidOperation", final_outcome="INTENT_ISOLATED")
    assert ledger.updates == []


class _ExitStore(Store):
    def __init__(self, positions: list[Position], failing_symbol: str):
        super().__init__()
        self.positions = list(positions)
        self.failing_symbol = failing_symbol

    def reserve_intent(self, record: dict) -> bool:
        if record.get("intent_type") == "EXIT" and record["symbol"] == self.failing_symbol:
            raise RuntimeError("exit reserve failed")
        return super().reserve_intent(record)


def stage_exit_dispatch_error(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    positions = [
        Position(f"pos-{index}", DAY, symbol, security_id, "LONG", 1,
                 Decimal("100"), Decimal("101"), Decimal("99"), Decimal("99"))
        for index, (symbol, security_id) in enumerate(zip(symbols, ids))
    ]
    store = _ExitStore(positions, symbols[1])
    broker = Broker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=lambda: ready(),
        settings=lambda: DeskSettings(quantity=1), clock=lambda: NOW)
    runtime.load_session(DAY, [], mapping_for(symbols), {})
    stamp = NOW.astimezone(timezone.utc)
    results_by_symbol = {}
    for symbol, security_id in zip(symbols, ids):
        results_by_symbol[symbol] = runtime.on_tick(
            Tick(security_id, Decimal("98"), stamp, 1, stamp))
    assert results_by_symbol[symbols[1]][0]["status"] == "ERROR"
    assert results_by_symbol[symbols[1]][0]["reason"] == "STOP_LOSS"
    for index, symbol in enumerate(symbols):
        if index == 1:
            continue
        assert results_by_symbol[symbol][0]["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == count - 1
    healthy_ids = [sid for index, sid in enumerate(ids) if index != 1]
    assert [call["security_id"] for call in broker.calls] == healthy_ids
    assert len(runtime._positions) == count
    assert_log_contract(caplog, stage="exit_dispatch", symbol=symbols[1],
                        error="RuntimeError", final_outcome="ISOLATED")


def stage_order_update_malformed_callback(count, caplog, monkeypatch):
    symbols = symbols_for(count)
    ids = security_ids_for(count)
    updates = []
    states = []
    failing_order = f"order-{ids[1]}"
    closed = threading.Event()
    sent_all = threading.Event()

    class FakeSocket:
        def __init__(self, url, **callbacks):
            self.url = url
            self.callbacks = callbacks
            self.sent = []
            self.instance_closed = threading.Event()

        def send(self, value):
            self.sent.append(value)

        def run_forever(self, **_kwargs):
            self.callbacks["on_open"](self)
            self.callbacks["on_message"](self, "not-json")
            self.callbacks["on_message"](self, json.dumps([1, 2, 3]))
            self.callbacks["on_message"](self, json.dumps({"Type": "ping"}))
            self.callbacks["on_message"](self, json.dumps({
                "Type": "order_alert",
                "Data": {"OrderNo": failing_order, "Status": "TRADED"}}))
            for security_id in ids:
                if f"order-{security_id}" == failing_order:
                    continue
                self.callbacks["on_message"](self, json.dumps({
                    "Type": "order_alert",
                    "Data": {"OrderNo": f"order-{security_id}", "Status": "TRADED"}}))
            sent_all.set()
            closed.wait(2)

        def close(self):
            self.instance_closed.set()
            closed.set()

    def on_update(payload):
        order_no = payload["Data"]["OrderNo"]
        if order_no == failing_order:
            raise RuntimeError("callback failed token=secret-token-value")
        updates.append(order_no)

    supervisor = OrderUpdateSupervisor(
        "fixture-client", lambda: "fixture-token", on_update, states.append,
        socket_factory=FakeSocket)
    socket_instances = []
    original_factory = supervisor.socket_factory

    def factory(url, **callbacks):
        socket = original_factory(url, **callbacks)
        socket_instances.append(socket)
        return socket

    supervisor.socket_factory = factory
    supervisor.start()
    try:
        assert sent_all.wait(2)
        wait_until(lambda: len(updates) == count - 1, timeout=2.0,
                   message="healthy order updates")
        supervisor.stop()
        assert supervisor._thread is not None
        supervisor._thread.join(timeout=2)
        assert not supervisor._thread.is_alive()
        assert len(socket_instances) == 1
        assert socket_instances[0].instance_closed.is_set()
        assert updates == [f"order-{security_id}" for security_id in ids
                           if f"order-{security_id}" != failing_order]
        assert supervisor.malformed_messages == 2
        assert supervisor.callback_errors == 1
        assert json.loads(socket_instances[0].sent[0])["LoginReq"]["MsgCode"] == 42
        assert_log_contract(caplog, stage="order_update_decode", error="JSONDecodeError",
                            final_outcome="MESSAGE_ISOLATED")
        assert_log_contract(caplog, stage="order_update_decode", error="UnexpectedPayload",
                            final_outcome="MESSAGE_ISOLATED")
        assert_log_contract(caplog, stage="order_update_callback", symbol=failing_order,
                            error="RuntimeError", final_outcome="CALLBACK_ISOLATED")
        assert_log_contract(caplog, stage="order_update_connect",
                            final_outcome="CONNECTED")
        assert_no_secrets(caplog, "fixture-token", "secret-token-value")
    finally:
        supervisor.stop()


STAGE_HANDLERS = {
    "csv_malformed": stage_csv_malformed,
    "csv_outside": stage_csv_outside,
    "mapping_missing": stage_mapping_missing,
    "mapping_ambiguous": stage_mapping_ambiguous,
    "mapping_duplicate": stage_mapping_duplicate,
    "mapping_lookup_failure": stage_mapping_lookup_failure,
    "mapping_invalid_id": stage_mapping_invalid_id,
    "feed_decode": stage_feed_decode,
    "feed_callback": stage_feed_callback,
    "feed_state_callback": stage_feed_state_callback,
    "feed_subscribe_send_error": stage_feed_subscribe_send_error,
    "tick_invalid_price": stage_tick_invalid_price,
    "tick_stale": stage_tick_stale,
    "tick_bad_timestamp": stage_tick_bad_timestamp,
    "tick_signal_error": stage_tick_signal_error,
    "candle_timeout": stage_candle_timeout,
    "candle_malformed": stage_candle_malformed,
    "candle_persist": stage_candle_persist,
    "candle_callback": stage_candle_callback,
    "order_reserve_error": stage_order_reserve_error,
    "order_broker_reject": stage_order_broker_reject,
    "order_timeout": stage_order_timeout,
    "order_malformed_response": stage_order_malformed_response,
    "order_queue_backpressure": stage_order_queue_backpressure,
    "reconcile_intent_error": stage_reconcile_intent_error,
    "exit_dispatch_error": stage_exit_dispatch_error,
    "order_update_malformed_callback": stage_order_update_malformed_callback,
}


def test_failure_matrix_has_twenty_seven_stages():
    assert len(STAGES) == 27
    assert set(STAGES) == set(STAGE_HANDLERS)


@pytest.mark.parametrize("count", COUNTS)
@pytest.mark.parametrize("stage", STAGES)
def test_failure_stage_isolation_matrix(stage, count, caplog, monkeypatch):
    caplog.set_level(logging.INFO)
    STAGE_HANDLERS[stage](count, caplog, monkeypatch)


# ---------------------------------------------------------------------------
# Capacity, queueing and log contract checks
# ---------------------------------------------------------------------------

def _csv_rows(symbols, directions):
    return "symbol,direction\n" + "\n".join(
        f"{symbol},{direction}" for symbol, direction in zip(symbols, directions)) + "\n"


def test_csv_capacity_has_no_ten_symbol_or_five_per_side_cap():
    for count in (6, 10, 25, 30, 500):
        symbols = [f"CAP{index:04d}" for index in range(count)]
        universe = set(symbols)
        long_count = count // 2
        directions = ["LONG"] * long_count + ["SHORT"] * (count - long_count)
        raw = _csv_rows(symbols, directions)
        selection = parse_selection_csv(raw, universe)
        assert len(selection) == count
        assert [row["symbol"] for row in selection] == symbols
        assert sum(row["direction"] == "LONG" for row in selection) == long_count
        assert sum(row["direction"] == "SHORT" for row in selection) == count - long_count

    symbols = [f"CAP{index:04d}" for index in range(501)]
    raw = _csv_rows(symbols, ["LONG"] * 501)
    with pytest.raises(ValueError, match="1 to 500"):
        parse_selection_csv(raw, set(symbols))

    oversized = "symbol,direction\n" + "".join(
        f"LONG{index:05d},LONG\n" for index in range(6000))
    assert len(oversized.encode("utf-8")) > 64 * 1024
    with pytest.raises(ValueError, match="64 KB"):
        parse_selection_csv(oversized, set())


def test_mapping_and_subscription_capacity_covers_30_and_500_symbols():
    symbols = [f"MAP{index:03d}" for index in range(30)]
    ids = [str(3000 + index) for index in range(30)]
    master = MASTER_HEADER + _master_rows(symbols, ids)
    universe = set(symbols)
    mapping, errors = parse_master_partial(master, universe, universe)
    assert errors == {} and len(mapping) == 30
    assert len(parse_master(master, universe, universe)) == 30

    thirty = subscription_messages([("NSE_EQ", security_id) for security_id in ids])
    assert len(thirty) == 1
    payload = json.loads(thirty[0])
    assert payload["RequestCode"] == 15 and payload["InstrumentCount"] == 30
    assert [row["SecurityId"] for row in payload["InstrumentList"]] == ids

    five_hundred = subscription_messages(
        [("NSE_EQ", str(10000 + index)) for index in range(500)])
    assert len(five_hundred) == 5
    assert [json.loads(message)["InstrumentCount"] for message in five_hundred] == [100] * 5
    with pytest.raises(ValueError):
        subscription_messages([("NSE_EQ", str(10000 + index)) for index in range(501)])

    deduped = subscription_messages(
        [("NSE_EQ", "1"), ("NSE_EQ", "1"), ("NSE_EQ", "2"), ("NSE_EQ", "2")])
    assert len(deduped) == 1
    assert [row["SecurityId"] for row in json.loads(deduped[0])["InstrumentList"]] == ["1", "2"]

    validated = DhanSessionCoordinator._validated_mapping_by_id(mapping_for(symbols))
    assert len(validated) == 30
    duplicate_mapping = mapping_for(symbols)
    duplicate_mapping[symbols[1]]["security_id"] = duplicate_mapping[symbols[0]]["security_id"]
    with pytest.raises(ValueError, match="Duplicate Dhan security_id"):
        DhanSessionCoordinator._validated_mapping_by_id(duplicate_mapping)


class _ParallelProbeBroker:
    def __init__(self):
        self.lock = threading.Lock()
        self.release = threading.Event()
        self.first_wave = threading.Event()
        self.active = 0
        self.max_active = 0
        self.calls: list[dict] = []

    def market_order(self, **payload):
        with self.lock:
            self.calls.append(dict(payload))
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            if self.active >= 25:
                self.first_wave.set()
        try:
            assert self.release.wait(5.0)
            return {"orderId": f"parallel-{payload['security_id']}"}
        finally:
            with self.lock:
                self.active -= 1


def test_order_queue_processes_more_than_25_orders_with_25_workers(monkeypatch):
    monkeypatch.setenv("DHAN_ORDER_WORKERS", "25")
    monkeypatch.setenv("DHAN_ORDER_QUEUE_SIZE", "1024")
    symbols = symbols_for(30)
    ids = security_ids_for(30)
    store = Store()
    broker = _ParallelProbeBroker()
    runtime = make_entry_runtime(30, broker=broker, store=store, async_orders=True)
    stamp = NOW.astimezone(timezone.utc)
    try:
        assert runtime._order_workers == 25
        assert runtime._order_queue_limit == 1024
        results = _run_async_entry(runtime, symbols, ids, stamp)
        assert all(row[0]["status"] == "QUEUED" for row in results.values())
        assert broker.first_wave.wait(3.0), "25 workers did not run orders in parallel"
        with broker.lock:
            assert broker.max_active == 25
            assert len(broker.calls) == 25
        broker.release.set()
        wait_until(lambda: len(store.intents_by_symbol()) == 30
                   and all(row["status"] == "ACKNOWLEDGED"
                           for row in store.intents_by_symbol().values())
                   and runtime.telemetry()["inflight_orders"] == 0,
                   timeout=4.0, message="all 30 orders complete")
        assert len(broker.calls) == 30
        assert len({call["security_id"] for call in broker.calls}) == 30
        assert {call["security_id"] for call in broker.calls} == set(ids)
        assert len({call["correlation_id"] for call in broker.calls}) == 30
        telemetry = runtime.telemetry()
        assert telemetry["order_workers"] == 25
        assert telemetry["backpressure_events"] == 0
        assert runtime.worker_errors() == []
    finally:
        broker.release.set()
        runtime.stop()


def test_structured_logs_redact_secrets_and_keep_required_fields(caplog):
    caplog.set_level(logging.INFO)
    assert sanitize("wss://api-feed.dhan.co?version=2&token=fixture-token") == "<redacted-url>"
    assert "fixture-token" not in sanitize("token=fixture-token&pin=123456")
    assert "123456" not in sanitize("token=fixture-token&pin=123456")
    assert "super-secret-bearer" not in sanitize("Authorization: Bearer super-secret-bearer")
    cleaned_json = sanitize(
        '{"access_token":"tok-123","totp_secret":"BASE32VALUE","password":"hunter2"}')
    for secret in ("tok-123", "BASE32VALUE", "hunter2"):
        assert secret not in cleaned_json
    assert safe_error(RuntimeError("wss://x?token=fixture-token")) == "RuntimeError"
    assert "fixture-token" not in safe_error("token=fixture-token")

    log_event(
        logging.getLogger("dhan_desk_v2.tests.matrix"), logging.WARNING, "dhan.test",
        symbol="SYM", stage="matrix_stage",
        error=RuntimeError("token=fixture-token wss://api-feed.dhan.co?token=fixture-token "
                           "password=hunter2"),
        retry_count=2, final_outcome="ISOLATED",
        detail=("Authorization: Bearer super-secret-bearer wss://x?access_token=abc123 "
                "pin=999999 totp_secret=BASE32VALUE secret=shh"))
    rows = assert_log_contract(caplog, stage="matrix_stage", symbol="SYM",
                               error="RuntimeError", final_outcome="ISOLATED",
                               min_retry=2)
    assert rows[-1]["retry_count"] == 2
    assert_no_secrets(caplog, "fixture-token", "hunter2", "super-secret-bearer",
                      "abc123", "999999", "BASE32VALUE", "shh", "wss://")
