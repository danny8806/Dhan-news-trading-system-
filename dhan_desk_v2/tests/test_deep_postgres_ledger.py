"""Real-PostgreSQL deep integration tests for the Dhan Desk V2 ledger.

These tests create disposable databases on a PostgreSQL server supplied via
``DHAN_TEST_DATABASE_ADMIN_URL`` and always drop them afterwards. They never
contact Dhan or any broker; all broker books/orders are fakes.
"""
from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.engine import make_url

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.instrument_map import Instrument
from dhan_desk_v2.ledger import PostgresLedger
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position

IST = ZoneInfo("Asia/Kolkata")
DAY1 = date(2026, 12, 18)   # Friday
DAY2 = date(2026, 12, 21)   # Monday
ORIGIN = "https://desk.example"


def _admin_url() -> str:
    admin = os.environ.get("DHAN_TEST_DATABASE_ADMIN_URL", "").strip()
    if not admin:
        pytest.skip("set DHAN_TEST_DATABASE_ADMIN_URL to a disposable PostgreSQL admin URL")
    return admin


def _create_database(admin: str) -> tuple[str, str]:
    name = "dhan_deep_" + uuid.uuid4().hex[:14]
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    parsed = make_url(admin)
    url = parsed.set(database=name).render_as_string(hide_password=False)
    return name, url


def _drop_database(admin: str, name: str) -> None:
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname=%s AND pid <> pg_backend_pid()", (name,))
        conn.execute(f'DROP DATABASE IF EXISTS "{name}"')


@pytest.fixture
def pg_database_url():
    admin = _admin_url()
    name, url = _create_database(admin)
    try:
        yield url
    finally:
        _drop_database(admin, name)


@pytest.fixture
def pg_ledger(pg_database_url):
    ledger = PostgresLedger(pg_database_url)
    ledger.initialize()
    try:
        yield ledger
    finally:
        ledger.engine.dispose()


def _ready(**overrides):
    checks = {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch")}
    checks.update(overrides)
    return checks


def _entry_record(intent_id: str, day: date, symbol: str, security_id: str,
                  *, correlation_id: str = "", quantity: int = 1,
                  direction: str = "LONG") -> dict:
    return {"intent_id": intent_id, "correlation_id": correlation_id,
            "intent_type": "ENTRY", "session_date": day.isoformat(),
            "symbol": symbol, "security_id": security_id,
            "direction": direction, "quantity": quantity,
            "position_id": None, "status": "RESERVED"}


def _exit_record(intent_id: str, day: date, position_id: str, symbol: str,
                 security_id: str, *, correlation_id: str = "",
                 quantity: int = 1, direction: str = "SHORT") -> dict:
    return {"intent_id": intent_id, "correlation_id": correlation_id,
            "intent_type": "EXIT", "session_date": day.isoformat(),
            "symbol": symbol, "security_id": security_id,
            "direction": direction, "quantity": quantity,
            "position_id": position_id, "status": "RESERVED"}


def _count(ledger: PostgresLedger, table: str, where: str = "",
           params: dict | None = None) -> int:
    from sqlalchemy import text
    with ledger.engine.connect() as conn:
        return int(conn.execute(
            text(f"SELECT COUNT(*) FROM dhan_desk_v2.{table} {where}"),
            params or {}).scalar() or 0)


# ---------------------------------------------------------------------------
# Schema, settings, control, selection/reset guards and round-trips
# ---------------------------------------------------------------------------

def test_schema_settings_control_and_roundtrips_are_idempotent(pg_ledger):
    pg_ledger.initialize()  # repeated initialization must be safe
    assert pg_ledger.settings()["size_mode"] == "QUANTITY"
    assert pg_ledger.settings()["quantity"] == 2
    assert pg_ledger.read_control() is False
    pg_ledger.set_control(True)
    assert pg_ledger.read_control() is True
    pg_ledger.set_control(False)
    assert pg_ledger.read_control() is False
    updated = {"size_mode": "CAPITAL", "quantity": 7,
               "capital_per_stock": "2500", "trigger_mode": "FIRST_CROSS_ANY_DIRECTION",
               "stop_mode": "PERCENT", "stop_percent": "1.5", "eod_time": "15:15"}
    pg_ledger.update_settings(updated)
    assert pg_ledger.settings() == updated

    selection = [{"symbol": "ABC", "direction": "LONG"},
                 {"symbol": "XYZ", "direction": "SHORT"}]
    mapping = {"ABC": {"symbol": "ABC", "security_id": "101"},
               "XYZ": {"symbol": "XYZ", "security_id": "102"}}
    session = pg_ledger.session(DAY1)
    assert session["locked"] is False and session["selection"] is None

    pg_ledger.set_control(True)
    pg_ledger.save_selection(DAY1, selection, "digest-1")
    assert pg_ledger.read_control() is True
    with pytest.raises(ValueError, match="live switch OFF"):
        pg_ledger.update_settings({**updated, "quantity": 8})
    assert pg_ledger.settings() == updated
    pg_ledger.set_control(False)

    pg_ledger.save_selection(DAY1, selection, "digest-1")  # exact duplicate is idempotent
    with pytest.raises(ValueError, match="different list"):
        pg_ledger.save_selection(DAY1, [{"symbol": "ABC", "direction": "SHORT"}], "other")
    pg_ledger.save_mapping(DAY1, mapping, "mapping-1")
    saved = pg_ledger.session(DAY1)
    assert saved["selection"] == selection
    assert saved["mapping"] == mapping and saved["mapping_sha256"] == "mapping-1"
    assert saved["locked"] is True

    # Mapping requires a locked selection.
    assert pg_ledger.unlock_selection(DAY1) is True
    assert pg_ledger.unlock_selection(DAY1) is False
    with pytest.raises(ValueError, match="Lock the session list"):
        pg_ledger.save_mapping(DAY1, mapping, "mapping-2")
    assert pg_ledger.reset_selection(DAY1) is True
    assert pg_ledger.reset_selection(DAY1) is False

    # Re-lock, reset and verify persisted round-trips.
    pg_ledger.save_selection(DAY1, selection, "digest-2")
    assert pg_ledger.reset_selection(DAY1) is True
    assert pg_ledger.reset_selection(DAY1) is False

    pg_ledger.save_opening_range(DAY1, "ABC", "101", {"high": "105.5", "low": "95.25"})
    assert pg_ledger.opening_ranges(DAY1) == {
        "ABC": {"high": "105.5", "low": "95.25"}}
    stamp = datetime(2026, 12, 18, 3, 50, tzinfo=IST)
    pg_ledger.save_tick(DAY1, "ABC", "101", "100.25", stamp, stamp, 3)
    ticks = pg_ledger.latest_ticks(DAY1)
    assert ticks["ABC"]["price"] == 100.25
    assert ticks["ABC"]["feed_generation"] == 3
    books = {"orders": [], "positions": [{"securityId": "101", "netQty": 2}], "trades": []}
    pg_ledger.save_broker_books(DAY1, books)
    stored_books = pg_ledger.broker_books(DAY1)
    assert stored_books["payload"] == books and stored_books["updated_at"]


def test_scheduled_reset_and_order_activity_guards_on_real_postgres(pg_ledger):
    selection = [{"symbol": "ABC", "direction": "LONG"}]
    mapping = {"ABC": {"symbol": "ABC", "security_id": "101"}}
    future_reset = datetime.now(IST) + timedelta(hours=1)

    pg_ledger.save_selection(DAY2, selection, "digest-a")
    assert pg_ledger.scheduled_reset_selection(DAY2, future_reset) == "RESET"
    assert pg_ledger.session(DAY2)["selection"] is None
    assert pg_ledger.scheduled_reset_selection(DAY2, future_reset) == "ALREADY_RESET"
    pg_ledger.save_selection(DAY2, selection, "digest-b")
    assert pg_ledger.scheduled_reset_selection(DAY2, future_reset) == "SKIPPED_NEWER_SELECTION"
    assert pg_ledger.session(DAY2)["selection"] == selection

    pg_ledger.unlock_selection(DAY2)
    pg_ledger.save_selection(DAY2, selection, "digest-c")
    assert pg_ledger.reserve_intent(_entry_record("entry-day2", DAY2, "ABC", "101"))
    with pytest.raises(ValueError, match="order activity"):
        pg_ledger.save_mapping(DAY2, mapping, "mapping-c")
    pg_ledger.set_control(True)
    assert pg_ledger.reset_selection(DAY2) is True
    assert pg_ledger.read_control() is True
    assert pg_ledger.pending_intents(None)[0]["intent_id"] == "entry-day2"

    position = Position("pos-guard", DAY2, "ABC", "101", "LONG", 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    pg_ledger.confirm_position("entry-day2", position)
    day3 = date(2026, 12, 22)
    pg_ledger.save_selection(day3, selection, "digest-new-day")
    assert pg_ledger.scheduled_reset_selection(day3, future_reset) == "RESET"
    assert pg_ledger.session(day3)["selection"] is None
    assert pg_ledger.open_positions(None) == [position]


def test_local_trail_persists_across_runtime_and_ledger_restart(pg_ledger):
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    opening = datetime(2026, 12, 18, 9, 15, tzinfo=IST)
    prices = [100] * 5 + [101, 102, 103]
    candles = {"timestamp": [int((opening + timedelta(minutes=i)).timestamp())
                            for i in range(len(prices))],
               "open": prices, "high": [p + 1 for p in prices],
               "low": [p - 1 for p in prices], "close": prices}
    config = DeskSettings(trailing_stop_enabled=True)
    def create_runtime():
        runtime = DhanExecutionRuntime(broker=object(), store=pg_ledger,
            readiness=lambda: {}, settings=lambda: config, clock=lambda: clock[0],
            candle_fetcher=lambda *_args, **_kwargs: candles)
        runtime.load_session(DAY1, [], {"ABC": {"security_id": "101"}})
        return runtime
    runtime = create_runtime()
    runtime.confirm_fill(intent_id="entry", position_id="local-trail",
        session_date=DAY1, symbol="ABC", security_id="101", direction="LONG",
        quantity=1, average_fill=Decimal("100"), opening_high=Decimal("101"),
        opening_low=Decimal("99"))
    clock[0] = opening + timedelta(minutes=6, seconds=3)
    assert runtime.on_timer()[0]["stop_price"] == Decimal("100.50")
    runtime.stop()
    pg_ledger.engine.dispose()
    restarted = create_runtime()
    try:
        assert restarted.on_timer() == []
        clock[0] += timedelta(minutes=1)
        assert restarted.on_timer()[0]["stop_price"] == Decimal("101.50")
        position, = pg_ledger.open_positions(DAY1)
        assert position.favorable_extreme == Decimal("102")
        assert position.last_processed_candle == "2026-12-18T09:21:00+05:30"
    finally:
        restarted.stop()


def test_settings_change_and_orb_replacement_do_not_change_an_acknowledged_entry(pg_ledger, monkeypatch):
    clock = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    original = DeskSettings(quantity=3, orb_minutes=2, trailing_stop_enabled=True,
                            long_trail_percent=Decimal("1.25"), eod_time="15:15")
    modified = DeskSettings(quantity=7, orb_minutes=1, fixed_stop_enabled=True,
                            long_stop_percent=Decimal("6"), eod_time="14:00")
    settings = [original]
    mapping = {"ABC":{"security_id":"101","tick_size":"0.10"}}
    selection = [{"symbol":"ABC","direction":"LONG"}]
    opening = {"ABC":{"minutes":2,"high":"102","low":"98"}}
    pg_ledger.save_selection(DAY1, selection, "entry-selection")
    pg_ledger.save_mapping(DAY1, mapping, "entry-mapping")
    pg_ledger.save_opening_range(DAY1, "ABC", "101", opening["ABC"])

    class Broker:
        authenticated = True
        def market_order(self, **order):
            assert order["quantity"] == 3
            return {"orderId":"entry-id"}
        def account_books(self):
            return {"orders":[{"orderId":"entry-id","orderStatus":"TRADED"}],
                    "positions":[{"positionId":"pos", "securityId":"101", "netQty":3,
                                  "buyAvg":"102.50"}], "trades":[]}

    broker = Broker()
    runtime = DhanExecutionRuntime(broker=broker, store=pg_ledger, readiness=_ready,
        settings=lambda: settings[0], clock=lambda: clock[0])
    runtime.load_session(DAY1, selection, mapping, opening)
    stamp = clock[0].astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("101", 101, stamp, 1, stamp))
    assert runtime.on_tick(Tick("101", 102.5, stamp, 1, stamp))[0]["status"] == "ACKNOWLEDGED"
    settings[0] = modified
    pg_ledger.save_opening_range(DAY1, "ABC", "101", {"minutes":1,"high":"101","low":"100"})
    runtime.stop()
    restarted = DhanExecutionRuntime(broker=broker, store=pg_ledger, readiness=_ready,
        settings=lambda: settings[0], clock=lambda: clock[0])
    restarted.load_session(DAY1, selection, {}, pg_ledger.opening_ranges(DAY1))
    monkeypatch.setattr(service, "current_day", lambda: DAY1)
    monkeypatch.setattr(service, "ledger", pg_ledger)
    monkeypatch.setattr(service, "dhan", broker)
    monkeypatch.setattr(service, "execution_runtime", restarted)
    try:
        service.reconcile_broker_books()
        position, = pg_ledger.open_positions(DAY1)
        assert (position.opening_high, position.opening_low) == (Decimal("102"),Decimal("98"))
        assert position.stop_price == Decimal("101.30")
        assert position.risk_settings["tick_size"] == "0.10"
        assert position.risk_settings["orb_minutes"] == 2
        assert position.risk_settings["eod_time"] == "15:15"
    finally:
        restarted.stop()


# ---------------------------------------------------------------------------
# Order intents and order-update persistence semantics
# ---------------------------------------------------------------------------

def test_pending_intents_exclusion_and_record_order_update_are_fail_safe(pg_ledger):
    pg_ledger.save_selection(DAY1, [{"symbol": "ABC", "direction": "LONG"}], "d1")
    record = _entry_record("entry-abc", DAY1, "ABC", "101", correlation_id="corr-abc",
                           quantity=4)
    assert pg_ledger.reserve_intent(record) is True
    assert pg_ledger.reserve_intent(record) is False  # RESERVED duplicate rejected
    pg_ledger.update_intent("entry-abc", "ACKNOWLEDGED", {"broker_order_id": "order-abc"})

    # In-progress broker statuses stay pending and do not mutate internal status.
    for broker_status in ("PENDING", "ACKNOWLEDGED", "PART_TRADED", "TRADED", "FILLED"):
        pg_ledger.record_order_update(DAY2, {
            "Data": {"orderNo": "order-abc", "status": broker_status,
                     "CorrelationId": "corr-abc"}})
        intent = pg_ledger.recent_orders(DAY1)[0]
        assert intent["status"] == "ACKNOWLEDGED"
        assert intent["detail"]["order_update"] == {
            "orderNo": "order-abc", "status": broker_status,
            "CorrelationId": "corr-abc"}
        assert [row["intent_id"] for row in pg_ledger.pending_intents(None)] == ["entry-abc"]
        assert [row["intent_id"] for row in pg_ledger.pending_intents(DAY2)] == []
        assert pg_ledger.pending_intents(DAY1)[0]["intent_id"] == "entry-abc"

    # Matching by correlation id works across sessions; an empty correlation
    # id in an unrelated update must not match another correlation-less intent.
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderId": "other-order", "status": "PENDING",
                 "correlationId": "corr-abc"}})
    assert pg_ledger.recent_orders(DAY1)[0]["broker_order_id"] == "order-abc"
    pg_ledger.update_intent("entry-abc", "REJECTED", {"reason": "test"})
    before = pg_ledger.recent_orders(DAY1)[0]
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderNo": "unknown-order", "status": "CANCELLED"}})
    after = pg_ledger.recent_orders(DAY1)[0]
    assert after["status"] == before["status"] == "REJECTED"
    assert pg_ledger.pending_intents(None) == []
    # Unknown order id alone does not overwrite the most recent intent.
    assert after["detail"] == before["detail"]

    # BLOCKED_BEFORE_SEND and EXPIRED are never returned for reconciliation.
    pg_ledger.update_intent("entry-abc", "FILLED", {})
    # Use a separate day for a new ENTRY symbol because of one-entry-per-symbol.
    pg_ledger.save_selection(DAY2, [{"symbol": "XYZ", "direction": "SHORT"}], "d2")
    assert pg_ledger.reserve_intent(_entry_record("entry-blocked", DAY2, "XYZ", "102"))
    pg_ledger.update_intent("entry-blocked", "BLOCKED_BEFORE_SEND",
                            {"failed_gates": ["market_feed_fresh"]})
    assert pg_ledger.pending_intents(None) == []
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderNo": "never-sent", "status": "REJECTED"}})
    assert pg_ledger.pending_intents(None) == []
    assert pg_ledger.recent_orders(DAY2)[0]["status"] == "BLOCKED_BEFORE_SEND"

    # EXIT reject/cancel/expire updates become EXIT_FAILED and stay reconcilable.
    exit_record = _exit_record("exit-blocked", DAY2, "pos-1", "XYZ", "102")
    assert pg_ledger.reserve_intent(exit_record)
    pg_ledger.update_intent("exit-blocked", "ACKNOWLEDGED", {"broker_order_id": "order-exit"})
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderNo": "order-exit", "status": "REJECTED"}})
    exit_row = next(row for row in pg_ledger.recent_orders(DAY2)
                    if row["intent_id"] == "exit-blocked")
    assert exit_row["status"] == "EXIT_FAILED"
    assert {row["intent_id"] for row in pg_ledger.pending_intents(None)} == {"exit-blocked"}
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderNo": "order-exit", "status": "EXPIRED"}})
    assert {row["intent_id"] for row in pg_ledger.pending_intents(None)} == {"exit-blocked"}

    # Entry terminal reject statuses are recorded and excluded from pending.
    pg_ledger.save_selection(date(2026, 12, 22), [{"symbol": "ABC", "direction": "LONG"}], "d3")
    assert pg_ledger.reserve_intent(
        _entry_record("entry-cancel", date(2026, 12, 22), "ABC", "101"))
    pg_ledger.update_intent("entry-cancel", "ACKNOWLEDGED", {"broker_order_id": "order-c"})
    pg_ledger.record_order_update(date(2026, 12, 22), {
        "Data": {"orderNo": "order-c", "status": "CANCELLED"}})
    assert {row["intent_id"] for row in pg_ledger.pending_intents(None)} == {"exit-blocked"}
    assert _count(pg_ledger, "order_intents",
                  "WHERE intent_id='entry-cancel' AND status='CANCELLED'") == 1

    # A reconciled FILLED intent can never be revived/overwritten by late updates.
    pg_ledger.save_selection(date(2026, 12, 23), [{"symbol": "ABC", "direction": "LONG"}], "d4")
    assert pg_ledger.reserve_intent(
        _entry_record("entry-filled", date(2026, 12, 23), "ABC", "101", quantity=1))
    pg_ledger.update_intent("entry-filled", "ACKNOWLEDGED", {"broker_order_id": "order-f"})
    pos = Position("pos-filled", date(2026, 12, 23), "ABC", "101", "LONG", 1,
                   Decimal("100"), Decimal("105"), Decimal("95"), None)
    pg_ledger.confirm_position("entry-filled", pos)
    pg_ledger.record_order_update(date(2026, 12, 24), {
        "Data": {"orderNo": "order-f", "status": "REJECTED"}})
    assert _count(pg_ledger, "order_intents",
                  "WHERE intent_id='entry-filled' AND status='FILLED'") == 1


# ---------------------------------------------------------------------------
# Fills, positions across sessions, partial/terminal exits, equity/history
# ---------------------------------------------------------------------------

def test_cross_day_positions_partial_terminal_exits_and_equity(pg_ledger):
    pg_ledger.save_selection(DAY1, [{"symbol": "ABC", "direction": "LONG"}], "d1")
    assert pg_ledger.reserve_intent(
        _entry_record("entry-1", DAY1, "ABC", "101", quantity=4))
    pg_ledger.update_intent("entry-1", "ACKNOWLEDGED", {"broker_order_id": "entry-order"})
    position = Position("pos-1", DAY1, "ABC", "101", "LONG", 4, Decimal("100"),
                        Decimal("105"), Decimal("95"), Decimal("99"))
    pg_ledger.confirm_position("entry-1", position)
    # Idempotent re-sync of the same broker fill does not duplicate fills.
    pg_ledger.confirm_position("entry-1", position)

    all_positions = pg_ledger.open_positions(None)
    assert [(p.position_id, p.session_date, p.quantity) for p in all_positions] == [
        ("pos-1", DAY1, 4)]
    assert [p.position_id for p in pg_ledger.open_positions(DAY1)] == ["pos-1"]
    assert pg_ledger.open_positions(DAY2) == []
    listed = pg_ledger.list_positions()
    assert [row["position_id"] for row in listed] == ["pos-1"]
    assert listed[0]["session_date"] == DAY1.isoformat()
    assert pg_ledger.list_positions(DAY2) == []
    assert _count(pg_ledger, "fills", "WHERE intent_type='ENTRY'") == 1
    assert _count(pg_ledger, "order_intents",
                  "WHERE intent_id='entry-1' AND status='FILLED'") == 1

    # Add a second-session position to check all-position vs filtered access.
    temp_day = date(2026, 12, 17)
    pg_ledger.confirm_position("entry-temp", Position(
        "pos-temp", temp_day, "XYZ", "102", "SHORT", 1, Decimal("200"),
        Decimal("205"), Decimal("195"), None))
    assert {p.position_id for p in pg_ledger.open_positions(None)} == {
        "pos-1", "pos-temp"}
    assert [p.position_id for p in pg_ledger.open_positions(temp_day)] == ["pos-temp"]
    assert [p.position_id for p in pg_ledger.open_positions(DAY2)] == []
    assert {row["position_id"] for row in pg_ledger.list_positions()} == {
        "pos-1", "pos-temp"}
    pg_ledger.close_position("pos-temp")
    assert [p.position_id for p in pg_ledger.open_positions(None)] == ["pos-1"]
    assert pg_ledger.reserve_intent(
        _exit_record("exit-pos-1", DAY1, "pos-1", "ABC", "101", quantity=4,
                     correlation_id="corr-exit", direction="SHORT"))
    pg_ledger.update_intent("exit-pos-1", "ACKNOWLEDGED", {"broker_order_id": "exit-order"})

    # Partial exit on the prior-day position leaves live risk in place.
    settled = pg_ledger.settle_position_exit(
        position_id="pos-1", intent_id="exit-pos-1", exit_price="102",
        exit_reason="MANUAL", terminal=False, remaining_quantity=2)
    assert settled["exit_quantity"] == 2 and settled["remaining_quantity"] == 2
    assert settled["realized_pnl"] == 4.0
    assert [(p.quantity, p.session_date) for p in pg_ledger.open_positions(None)] == [
        (2, DAY1)]
    assert pg_ledger.open_positions(None)[0].average_fill == Decimal("100")
    assert _count(pg_ledger, "fills",
                  "WHERE intent_type='EXIT' AND position_id='pos-1'") == 1
    assert _count(pg_ledger, "events",
                  "WHERE event_type='POSITION_PARTIAL_EXIT'") == 1

    # Terminal exit archives the position and realizes the total P&L.
    terminal = pg_ledger.settle_position_exit(
        position_id="pos-1", intent_id="exit-pos-1", exit_price="106",
        exit_reason="EOD", terminal=True, remaining_quantity=0)
    assert terminal["exit_quantity"] == 2 and terminal["realized_pnl"] == 12.0
    assert terminal["terminal"] is True
    assert pg_ledger.open_positions(None) == []
    trades = pg_ledger.recent_trades(DAY1)
    assert len(trades) == 1
    assert trades[0]["position_id"] == "pos-1"
    assert trades[0]["quantity"] == 4
    assert trades[0]["realized_pnl"] == 16.0
    assert trades[0]["exit_price"] == 106.0
    assert trades[0]["exit_reason"] == "EOD"
    assert trades[0]["exit_intent_id"] == "exit-pos-1"
    fills = pg_ledger.recent_fills(DAY1)
    assert {row["fill_id"] for row in fills} == {
        "entry-1:ENTRY", "exit-pos-1:EXIT:4->2", "exit-pos-1:EXIT:2->0"}
    assert pg_ledger.metrics_for_day(DAY1) == {
        "realized_pnl": 16.0, "cumulative_realized_pnl": 16.0,
        "closed_trades": 1, "winning_trades": 1, "losing_trades": 0,
        "unknown_pnl_exits": 0}
    history_by_day = {row["session_date"]: row for row in pg_ledger.daily_history()}
    assert history_by_day[DAY1.isoformat()]["closed_trades"] == 1
    assert history_by_day[DAY1.isoformat()]["exit_fills"] == 2
    assert history_by_day[DAY1.isoformat()]["realized_pnl"] == 16.0
    curve = {row["session_date"]: row for row in pg_ledger.equity_curve()}
    assert curve[DAY1.isoformat()]["cumulative_realized_pnl"] == 16.0

    # Terminal reconciliation marks the exit intent FILLED; then a new session
    # selection can be locked before the legacy quantity/close path check.
    pg_ledger.update_intent("exit-pos-1", "FILLED", {"reconciled": True})
    assert "exit-pos-1" not in {
        row["intent_id"] for row in pg_ledger.pending_intents(None)}
    pg_ledger.save_selection(DAY2, [{"symbol": "XYZ", "direction": "SHORT"}], "d2")
    assert pg_ledger.reserve_intent(
        _entry_record("entry-2", DAY2, "XYZ", "102", quantity=3, direction="SHORT"))
    pg_ledger.confirm_position("entry-2", Position(
        "pos-2", DAY2, "XYZ", "102", "SHORT", 3, Decimal("200"),
        Decimal("205"), Decimal("195"), None))
    pg_ledger.update_position_quantity("pos-2", 5)
    assert [p.quantity for p in pg_ledger.open_positions(DAY2)] == [5]
    pg_ledger.close_position("pos-2")
    assert pg_ledger.open_positions(None) == []
    unknown_trade = pg_ledger.recent_trades(DAY2)[0]
    assert unknown_trade["position_id"] == "pos-2"
    assert unknown_trade["realized_pnl"] is None
    assert unknown_trade["exit_reason"] == "LEGACY_CLOSE"


# ---------------------------------------------------------------------------
# Cross-day reconciliation through the real application + real runtime
# ---------------------------------------------------------------------------

def test_cross_day_reconcile_blocked_intents_and_next_day_exit(pg_ledger, monkeypatch):
    monkeypatch.setattr(service, "current_day", lambda: DAY2)
    monkeypatch.setattr(service, "ledger", pg_ledger)
    books_holder = {"books": {
        "orders": [{"orderId": "order-1", "orderStatus": "TRADED"}],
        "positions": [
            {"securityId": "101", "netQty": 4, "buyAvg": 100,
             "positionId": "pos-1"},
            {"securityId": "202", "netQty": 5, "buyAvg": 90},
        ],
        "trades": [],
    }}
    broker_calls = []

    class OrderBroker:
        def market_order(self, **payload):
            broker_calls.append(payload)
            return {"orderId": "exit-1"}

    class BooksBroker:
        authenticated = True

        def account_books(self):
            return books_holder["books"]

    monkeypatch.setattr(service, "dhan", BooksBroker())
    now = [datetime(2026, 12, 21, 9, 20, tzinfo=IST)]
    runtime = DhanExecutionRuntime(
        broker=OrderBroker(), store=pg_ledger, readiness=_ready,
        settings=lambda: DeskSettings(eod_time="15:00", stop_mode="PERCENT",
                                      stop_percent=Decimal("1")),
        clock=lambda: now[0])
    monkeypatch.setattr(service, "execution_runtime", runtime)

    selection = [{"symbol": "ABC", "direction": "LONG"},
                 {"symbol": "XYZ", "direction": "LONG"}]
    pg_ledger.save_selection(DAY1, selection, "d1")
    pg_ledger.save_opening_range(DAY1, "ABC", "101", {"high": "105", "low": "95"})
    assert pg_ledger.reserve_intent(
        _entry_record("entry-1", DAY1, "ABC", "101", correlation_id="corr-1"))
    pg_ledger.update_intent("entry-1", "ACKNOWLEDGED", {"broker_order_id": "order-1"})
    assert pg_ledger.reserve_intent(
        _entry_record("entry-blocked", DAY1, "XYZ", "202", correlation_id="corr-x"))
    pg_ledger.update_intent("entry-blocked", "BLOCKED_BEFORE_SEND",
                            {"failed_gates": ["market_feed_fresh"]})

    # Never-sent blocked intents are invisible to reconciliation, and an
    # unrelated broker position cannot bind to them. Existing prior-day entry
    # binds using the prior day's opening range and preserves its session date.
    service.reconcile_broker_books()
    entry = next(row for row in pg_ledger.recent_orders(DAY1)
                 if row["intent_id"] == "entry-1")
    assert entry["status"] == "FILLED"
    blocked = next(row for row in pg_ledger.recent_orders(DAY1)
                   if row["intent_id"] == "entry-blocked")
    assert blocked["status"] == "BLOCKED_BEFORE_SEND"
    positions = pg_ledger.open_positions(None)
    assert [(p.position_id, p.symbol, p.session_date, p.quantity)
            for p in positions] == [("pos-1", "ABC", DAY1, 4)]
    assert positions[0].stop_price == Decimal("99.00")
    assert _count(pg_ledger, "fills", "WHERE intent_type='ENTRY'") == 1
    assert service.last_broker_books_error is None
    assert pg_ledger.pending_intents(None) == []

    # Re-running reconciliation is idempotent.
    service.reconcile_broker_books()
    assert _count(pg_ledger, "fills", "WHERE intent_type='ENTRY'") == 1
    assert len(pg_ledger.open_positions(None)) == 1

    # Next session loads a different selection yet keeps the carried position
    # mapped, tracked and EOD-exitable.
    runtime.load_session(DAY2, [{"symbol": "DEF", "direction": "SHORT"}],
                         {"DEF": {"security_id": "303"}},
                         {"DEF": {"high": "200", "low": "190"}})
    assert set(runtime._mapping_by_id) >= {"101", "303"}
    assert "ABC" in runtime._positions
    now[0] = datetime(2026, 12, 21, 15, 0, tzinfo=IST)
    results = runtime.on_timer()
    assert [row["status"] for row in results] == ["ACKNOWLEDGED"]
    assert results[0]["reason"] == "EOD"
    assert [call["security_id"] for call in broker_calls] == ["101"]
    exit_intent = pg_ledger.position_exit_intent("pos-1")
    assert exit_intent["status"] == "ACKNOWLEDGED"
    assert exit_intent["session_date"] == DAY1.isoformat()
    assert exit_intent["broker_order_id"] == "exit-1"

    # A next-day socket update for the prior-day exit is persisted without
    # bypassing reconciliation; broker books then settle it using prior-day data.
    pg_ledger.record_order_update(DAY2, {
        "Data": {"orderNo": "exit-1", "status": "TRADED",
                 "correlationId": exit_intent["correlation_id"]}})
    exit_intent = pg_ledger.position_exit_intent("pos-1")
    assert exit_intent["status"] == "ACKNOWLEDGED"
    assert exit_intent["detail"]["order_update"]["status"] == "TRADED"
    assert [row["intent_id"] for row in pg_ledger.pending_intents(None)] == [
        exit_intent["intent_id"]]

    books_holder["books"] = {
        "orders": [{"orderId": "exit-1", "orderStatus": "TRADED"}],
        "positions": [],
        "trades": [{"orderId": "exit-1", "tradedPrice": "110",
                    "tradedQuantity": 4}],
    }
    service.reconcile_broker_books()
    assert pg_ledger.open_positions(None) == []
    assert runtime._positions == {}
    trade = pg_ledger.recent_trades(DAY1)[0]
    assert trade["position_id"] == "pos-1"
    assert trade["exit_price"] == 110.0 and trade["realized_pnl"] == 40.0
    assert pg_ledger.position_exit_intent("pos-1")["status"] == "FILLED"
    assert pg_ledger.pending_intents(None) == []
    assert _count(pg_ledger, "fills", "WHERE intent_type='EXIT'") == 1

    # Repeated terminal reconciliation never re-settles the archived position.
    service.reconcile_broker_books()
    assert _count(pg_ledger, "fills", "WHERE intent_type='EXIT'") == 1
    assert pg_ledger.metrics_for_day(DAY1)["realized_pnl"] == 40.0


# ---------------------------------------------------------------------------
# Concurrent intent reservation and reconciliation on real PostgreSQL
# ---------------------------------------------------------------------------

def test_concurrent_reserve_and_reconcile_are_atomic_on_real_postgres(
        pg_ledger, monkeypatch):
    pg_ledger.save_selection(DAY1, [{"symbol": "ABC", "direction": "LONG"}], "conc-d1")
    record = _entry_record("entry-conc", DAY1, "ABC", "101",
                           correlation_id="corr-entry", quantity=4)
    barrier = threading.Barrier(8)

    def reserve():
        barrier.wait()
        return pg_ledger.reserve_intent(record)

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = [future.result(timeout=5) for future in
                    [pool.submit(reserve) for _ in range(8)]]
    assert outcomes.count(True) == 1
    assert _count(pg_ledger, "order_intents", "WHERE intent_id='entry-conc'") == 1
    assert _count(pg_ledger, "events",
                  "WHERE event_type='ORDER_INTENT' AND detail->>'intent_id'='entry-conc'") == 1

    pg_ledger.update_intent("entry-conc", "ACKNOWLEDGED", {"broker_order_id": "order-entry"})
    pg_ledger.confirm_position("entry-conc", Position(
        "pos-conc", DAY1, "ABC", "101", "LONG", 4, Decimal("100"),
        Decimal("105"), Decimal("95"), Decimal("99")))
    assert pg_ledger.reserve_intent(_exit_record(
        "exit-conc", DAY1, "pos-conc", "ABC", "101", quantity=4,
        correlation_id="corr-exit"))
    pg_ledger.update_intent("exit-conc", "ACKNOWLEDGED", {"broker_order_id": "order-conc"})

    class Runtime:
        def __init__(self):
            self.refresh_count = 0

        def refresh_positions(self):
            self.refresh_count += 1

    class Broker:
        authenticated = True

        def account_books(self):
            return {
                "orders": [{"orderId": "order-conc", "orderStatus": "TRADED"}],
                "positions": [],
                "trades": [{"orderId": "order-conc", "tradedPrice": "105.5",
                            "tradedQuantity": 4}],
            }

    runtime = Runtime()
    monkeypatch.setattr(service, "current_day", lambda: DAY1)
    monkeypatch.setattr(service, "ledger", pg_ledger)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    monkeypatch.setattr(service, "dhan", Broker())
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)

    start = threading.Barrier(2)

    def reconcile():
        start.wait()
        service.reconcile_broker_books()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(reconcile) for _ in range(2)]
        for future in futures:
            future.result(timeout=10)

    assert service.last_broker_books_error is None
    assert len([p for p in pg_ledger.open_positions(None) if p.position_id == "pos-conc"]) == 0
    assert _count(pg_ledger, "closed_positions",
                  "WHERE position_id='pos-conc'") == 1
    assert _count(pg_ledger, "fills",
                  "WHERE position_id='pos-conc' AND intent_type='EXIT'") == 1
    assert _count(pg_ledger, "events",
                  "WHERE event_type='POSITION_CLOSED' AND detail->>'position_id'='pos-conc'") == 1
    trades = [row for row in pg_ledger.recent_trades(DAY1)
              if row["position_id"] == "pos-conc"]
    assert len(trades) == 1
    assert trades[0]["realized_pnl"] == 22.0
    assert pg_ledger.position_exit_intent("pos-conc")["status"] == "FILLED"
    assert pg_ledger.pending_intents(None) == []
    assert pg_ledger.metrics_for_day(DAY1)["realized_pnl"] == 22.0


# ---------------------------------------------------------------------------
# Real FastAPI + real PostgreSQL end-to-end route flow
# ---------------------------------------------------------------------------

def test_real_api_dashboard_settings_and_cross_day_manual_close(pg_database_url,
                                                                monkeypatch, tmp_path):
    monkeypatch.setenv("LIVE_DATABASE_URL", pg_database_url)
    monkeypatch.setenv("DASHBOARD_PASSWORD", "test-dashboard-password")
    monkeypatch.setenv("DASHBOARD_SESSION_SECRET",
                       "a-test-secret-long-enough-for-session-signing")
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", ORIGIN)
    monkeypatch.setenv("DASHBOARD_COOKIE_SECURE", "false")
    monkeypatch.setenv("DHAN_CLIENT_ID", "")
    monkeypatch.setenv("DHAN_PIN", "")
    monkeypatch.setenv("DHAN_TOTP_SECRET", "")
    universe = tmp_path / "universe.txt"
    universe.write_text("ABC\nXYZ\nOLD\n", encoding="utf-8")
    monkeypatch.setenv("DHAN_MIS_UNIVERSE_FILE", str(universe))
    monkeypatch.setattr(service, "current_day", lambda: DAY2)
    ids = {"ABC": "101", "XYZ": "102", "OLD": "999"}

    def resolve_partial(symbols, allowed):
        missing = {symbol: "missing" for symbol in symbols if symbol not in ids}
        found = {symbol: Instrument(symbol, ids[symbol])
                 for symbol in sorted(symbols) if symbol in ids}
        return found, missing

    monkeypatch.setattr(service.instrument_master, "resolve_partial", resolve_partial)
    origin_headers = {"Origin": ORIGIN}
    with TestClient(service.app) as client:
        login = client.post("/api/auth/login", headers=origin_headers,
                            json={"password": "test-dashboard-password"})
        assert login.status_code == 200
        db = service.ledger
        assert isinstance(db, PostgresLedger)

        # Real API settings validation, persistence and live-switch lock.
        valid = {"size_mode": "CAPITAL", "quantity": 7,
                 "capital_per_stock": "2500", "trigger_mode": "FIRST_CROSS_ANY_DIRECTION",
                 "stop_mode": "PERCENT", "stop_percent": "1.5", "eod_time": "15:15"}
        saved = client.put("/api/settings", headers=origin_headers, json=valid)
        assert saved.status_code == 200 and saved.json()["saved"] is True
        persisted = client.get("/api/settings").json()
        assert all(persisted[key] == value for key, value in valid.items())
        assert persisted["orb_minutes"] == 1
        assert persisted["trailing_candle_minutes"] == 0
        assert persisted["fixed_stop_enabled"] is True
        assert persisted["long_stop_percent"] == persisted["short_stop_percent"] == "1.5"
        expanded = {**valid, "orb_minutes": 2, "trailing_candle_minutes": 3,
            "fixed_stop_enabled": False, "opposite_orb_stop_enabled": True,
            "long_stop_percent": "0.8", "short_stop_percent": "1.2",
            "trailing_stop_enabled": True, "long_trail_percent": "1.2",
            "short_trail_percent": "1.5", "trail_stage_enabled": True,
            "long_trail_stage2_percent": "0.5", "short_trail_stage2_percent": "0.8",
            "trail_activation_percent": "0.3", "trail_stage2_activation_percent": "1.1",
            "trail_reference": "CLOSE", "break_even_enabled": True,
            "break_even_percent": "1.25", "target_enabled": True, "target_percent": "2.5"}
        assert client.put("/api/settings", headers=origin_headers, json=expanded).status_code == 200
        expanded_saved = client.get("/api/settings").json()
        assert all(expanded_saved[key] == value for key, value in expanded.items() if key != "stop_mode")
        runtime_config = service.runtime_settings().validate()
        assert runtime_config.orb_minutes == 2 and runtime_config.trailing_candle_minutes == 3
        assert runtime_config.opposite_orb_stop_enabled and not runtime_config.fixed_stop_enabled
        assert runtime_config.short_trail_stage2_percent == Decimal("0.8")
        assert runtime_config.target_percent == Decimal("2.5")
        for key, value in (
                ("orb_minutes", 1), ("orb_minutes", 2), ("trailing_candle_minutes", 0),
                ("trailing_candle_minutes", 1), ("trailing_candle_minutes", 2),
                ("trailing_candle_minutes", 3), ("trailing_candle_minutes", 5),
                ("size_mode", "QUANTITY"), ("quantity", 9), ("size_mode", "CAPITAL"),
                ("capital_per_stock", "124567.25"), ("trigger_mode", "SIGNAL_DIRECTION"),
                ("fixed_stop_enabled", True), ("long_stop_percent", "0.85"),
                ("short_stop_percent", "1.25"), ("opposite_orb_stop_enabled", False),
                ("opposite_orb_stop_enabled", True), ("long_trail_percent", "2.25"),
                ("short_trail_percent", "1.75"), ("trail_stage_enabled", False),
                ("long_trail_stage2_percent", "0.75"), ("short_trail_stage2_percent", "0.65"),
                ("trail_stage_enabled", True), ("trail_activation_percent", "0.25"),
                ("trail_stage2_activation_percent", "1.75"), ("break_even_percent", "1.25"),
                ("target_percent", "2.75"), ("eod_time", "09:20"), ("trailing_stop_enabled", False),
                ("break_even_enabled", False), ("target_enabled", False)):
            response = client.put("/api/settings", headers=origin_headers, json={key: value})
            assert response.status_code == 200, (key, response.text)
            reloaded = client.get("/api/settings").json()
            assert reloaded[key] == value
            changed = {name for name in reloaded if reloaded[name] != expanded_saved[name]}
            assert changed <= {key, "stop_mode"}, (key, changed)
            expanded_saved = reloaded
        dashboard = client.get("/api/state").json()
        assert dashboard["orb_monitor"]["entry_window_end"] == "09:20"
        response = client.put("/api/settings", headers=origin_headers, json={"stop_percent": "1.15"})
        assert response.status_code == 200
        common = client.get("/api/settings").json()
        assert common["long_stop_percent"] == common["short_stop_percent"] == "1.15"
        for invalid, field in (
                ({"quantity": 0}, "quantity"),
                ({"quantity": 100001}, "quantity"),
                ({"capital_per_stock": "0"}, "capital_per_stock"),
                ({"capital_per_stock": "NaN"}, "capital_per_stock"),
                ({"stop_percent": "20.01"}, "stop_percent"),
                ({"eod_time": "09:16"}, "eod_time"),
                ({"trigger_mode": "NOPE"}, "trigger_mode"),
                ({"stop_mode": "NOPE"}, "stop_mode")):
            response = client.put("/api/settings", headers=origin_headers,
                                  json={**valid, **invalid})
            assert response.status_code == 422, field
        on = client.put("/api/live/control", headers=origin_headers,
                        json={"enabled": True})
        assert on.status_code == 200 and on.json()["live_switch"] is True
        locked_settings = client.put("/api/settings", headers=origin_headers,
                                     json=valid)
        assert locked_settings.status_code == 409
        off = client.put("/api/live/control", headers=origin_headers,
                         json={"enabled": False})
        assert off.status_code == 200

        # CSV lock resolves mapping through the faked instrument master.
        locked = client.post(
            "/api/csv/lock",
            headers={**origin_headers, "Content-Type": "text/csv"},
            content="symbol,direction\nABC,LONG\nXYZ,SHORT\n")
        assert locked.status_code == 200
        assert locked.json()["mapping_ready"] is True
        days_session = db.session(DAY2)
        assert days_session["locked"] is True
        assert days_session["mapping"]["ABC"]["security_id"] == "101"

        # Seed a carried prior-day position for a symbol not in today's list.
        db.save_selection(DAY1, [{"symbol": "OLD", "direction": "LONG"}], "d1")
        db.save_opening_range(DAY1, "OLD", "999", {"high": "110", "low": "95"})
        assert db.reserve_intent(_entry_record("old-entry", DAY1, "OLD", "999",
                                               correlation_id="corr-old", quantity=2))
        db.update_intent("old-entry", "ACKNOWLEDGED", {"broker_order_id": "order-old"})
        db.confirm_position("old-entry", Position(
            "old-pos", DAY1, "OLD", "999", "LONG", 2, Decimal("100"),
            Decimal("110"), Decimal("95"), Decimal("99")))

        # The dashboard must expose carried positions from earlier sessions.
        state = client.get("/api/state")
        assert state.status_code == 200
        by_id = {row["position_id"]: row for row in state.json()["positions"]}
        assert set(by_id) == {"old-pos"}
        assert by_id["old-pos"]["symbol"] == "OLD"
        assert by_id["old-pos"]["session_date"] == DAY1.isoformat()
        assert by_id["old-pos"]["quantity"] == 2

        assert client.post("/api/csv/unlock", headers=origin_headers).status_code == 200
        assert client.post("/api/csv/reset", headers=origin_headers).status_code == 200
        assert [p.position_id for p in db.open_positions(None)] == ["old-pos"]

        broker_calls = []
        books_holder = {"books": {"orders": [], "positions": [
            {"securityId": "999", "netQty": 2, "buyAvg": 100,
             "positionId": "old-pos"}], "trades": []}}

        class Broker:
            authenticated = True

            def market_order(self, **payload):
                broker_calls.append(payload)
                return {"orderId": "exit-old-1"}

            def account_books(self):
                return books_holder["books"]

            def logout_local(self):
                pass

        runtime = DhanExecutionRuntime(
            broker=Broker(), store=db, readiness=_ready,
            settings=lambda: DeskSettings(eod_time="15:00"),
            clock=lambda: datetime(2026, 12, 21, 10, 0, tzinfo=IST))
        monkeypatch.setattr(service, "execution_runtime", runtime)
        monkeypatch.setattr(service, "dhan", Broker())
        # No load_session: the manual-close endpoint must use the cross-day
        # ledger fallback row to route the exit for the carried position.
        closed = client.post("/api/positions/old-pos/close", headers=origin_headers)
        assert closed.status_code == 200
        body = closed.json()
        assert body["submitted"] is True and body["reconciled"] is False
        assert body["terminal"] is False and body["position_id"] == "old-pos"
        assert [call["security_id"] for call in broker_calls] == ["999"]
        exit_intent = db.position_exit_intent("old-pos")
        assert exit_intent["session_date"] == DAY1.isoformat()
        assert exit_intent["status"] == "ACKNOWLEDGED"
        assert exit_intent["detail"]["reason"] == "MANUAL"
        # Position remains open until reconciliation confirms the broker exit.
        assert [p.position_id for p in db.open_positions(None)] == ["old-pos"]
        assert client.post("/api/positions/old-pos/close",
                           headers=origin_headers).status_code == 409

        # Terminal broker book settles the cross-day exit using the real ledger.
        books_holder["books"] = {
            "orders": [{"orderId": "exit-old-1", "orderStatus": "TRADED"}],
            "positions": [],
            "trades": [{"orderId": "exit-old-1", "tradedPrice": "105",
                        "tradedQuantity": 2}],
        }
        service.reconcile_broker_books()
        assert db.open_positions(None) == []
        assert runtime._positions == {}
        trades = db.recent_trades(DAY1)
        assert len(trades) == 1 and trades[0]["position_id"] == "old-pos"
        assert trades[0]["realized_pnl"] == 10.0
        assert client.get("/api/state").json()["positions"] == []
        locked = client.post("/api/csv/lock",
            headers={**origin_headers, "Content-Type": "text/csv"},
            content="symbol,direction\nABC,LONG\nXYZ,SHORT\n")
        assert locked.status_code == 200
        assert client.post("/api/csv/unlock", headers=origin_headers).status_code == 200
