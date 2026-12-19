from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.ledger import realized_pnl_for_exit
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position


IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)
ORIGIN = "https://desk.example"


class DashboardLedger:
    def __init__(self):
        self.enabled = False
        self.positions = [{
            "position_id": "pos-1",
            "session_date": DAY.isoformat(),
            "symbol": "ABC",
            "security_id": "1",
            "direction": "LONG",
            "quantity": 2,
            "entry_quantity": 2,
            "average_fill": 100.0,
            "stop_price": None,
            "opened_at": "2026-12-18T03:50:00+00:00",
            "updated_at": "2026-12-18T03:50:00+00:00",
        }]
        self.exit_intent = None
        self.events = []
        self.saved_settings = {
            "size_mode": "QUANTITY", "quantity": 2, "capital_per_stock": "100000",
            "trigger_mode": "SIGNAL_DIRECTION", "stop_mode": "OFF",
            "stop_percent": "1", "eod_time": "15:00",
        }
        self.session_state = {
            "session_date": DAY.isoformat(),
            "selection": [{"symbol": "ABC", "direction": "LONG"},
                          {"symbol": "XYZ", "direction": "SHORT"}],
            "sha256": "abc", "locked": True, "updated_at": None,
            "mapping": {
                "ABC": {"symbol": "ABC", "security_id": "1",
                        "exchange_segment": "NSE_EQ", "instrument": "EQUITY"},
                "XYZ": {"symbol": "XYZ", "security_id": "2",
                        "exchange_segment": "NSE_EQ", "instrument": "EQUITY"},
            },
            "mapping_sha256": "mapped", "mapped_at": None,
        }

    def initialize(self):
        pass

    def read_control(self):
        return self.enabled

    def set_control(self, enabled):
        self.enabled = enabled

    def settings(self):
        return dict(self.saved_settings)

    def update_settings(self, payload):
        self.saved_settings = dict(payload)

    def session(self, day):
        return dict(self.session_state)

    def save_selection(self, day, selection, digest):
        if self.enabled:
            raise ValueError("Turn the Dhan live switch OFF before changing the stock list")
        self.session_state.update(selection=selection, sha256=digest, locked=True, mapping=None)
        self.events.append(("CSV_LOCKED", {"symbols": len(selection)}))

    def save_mapping(self, day, mapping, digest):
        if self.enabled:
            raise ValueError("Turn the Dhan live switch OFF before changing the stock list")
        self.session_state.update(mapping=mapping, mapping_sha256=digest)

    def unlock_selection(self, day):
        raise AssertionError("not used")

    def reset_selection(self, day):
        raise AssertionError("not used")

    def opening_ranges(self, day):
        return {"ABC": {"high": "101", "low": "99"}}

    def latest_ticks(self, day):
        return {"ABC": {
            "security_id": "1", "price": "100.50",
            "exchange_at": datetime.now(IST).isoformat(),
            "received_at": datetime.now(IST).isoformat(),
            "feed_generation": 3,
        }}

    def list_positions(self, day=None):
        return [dict(row) for row in self.positions]

    def position_exit_intent(self, position_id):
        if position_id != "pos-1":
            return None
        return dict(self.exit_intent) if self.exit_intent else None

    def metrics_for_day(self, day):
        return {"realized_pnl": 25.5, "cumulative_realized_pnl": 125.5,
                "closed_trades": 2, "winning_trades": 1, "losing_trades": 1,
                "unknown_pnl_exits": 0}

    def recent_orders(self, day=None):
        return [{
            "intent_id": "intent-1", "session_date": DAY.isoformat(), "symbol": "ABC",
            "direction": "LONG", "intent_type": "ENTRY", "quantity": 2,
            "status": "FILLED", "position_id": "pos-1", "reason": None,
            "failed_gates": [], "reconciled": True, "manual_action_required": False,
            "broker_order_id": "order-1", "created_at": "2026-12-18T03:49:00+00:00",
            "updated_at": "2026-12-18T03:50:00+00:00",
        }]

    def recent_trades(self, day=None):
        return [{
            "position_id": "old-1", "session_date": DAY.isoformat(), "symbol": "XYZ",
            "direction": "SHORT", "quantity": 1, "entry_price": 200.0,
            "exit_price": 199.5, "exit_reason": "EOD", "exit_intent_id": "exit-old",
            "realized_pnl": 0.5, "opened_at": "2026-12-18T04:00:00+00:00",
            "closed_at": "2026-12-18T09:30:00+00:00",
        }]

    def recent_fills(self, day=None):
        return [{
            "fill_id": "intent-1:ENTRY", "intent_id": "intent-1",
            "session_date": DAY.isoformat(), "symbol": "ABC", "intent_type": "ENTRY",
            "position_id": "pos-1", "side": "LONG", "quantity": 2,
            "price": 100.0, "realized_pnl": None, "detail": {},
            "created_at": "2026-12-18T03:50:00+00:00",
        }]

    def recent_events(self, day=None, limit=50):
        return list(self.events)[-limit:]

    def record_event(self, day, event_type, detail):
        self.events.append({"event_type": event_type, "detail": detail,
                            "created_at": datetime.now(IST).isoformat()})

    def daily_history(self, limit=30):
        return [{"session_date": DAY.isoformat(), "realized_pnl": 25.5,
                 "cumulative_realized_pnl": 125.5, "exit_fills": 2,
                 "closed_trades": 2, "winning_trades": 1, "losing_trades": 1}]

    def equity_curve(self, limit=90):
        return [{"session_date": "2026-12-17", "cumulative_realized_pnl": 100.0},
                {"session_date": DAY.isoformat(), "cumulative_realized_pnl": 125.5}]


def configure_environment(monkeypatch, tmp_path, ledger):
    monkeypatch.setattr(service, "PostgresLedger", lambda _url: ledger)
    monkeypatch.setenv("LIVE_DATABASE_URL", "postgresql://test-only")
    monkeypatch.setenv("DASHBOARD_PASSWORD", "test-dashboard-password")
    monkeypatch.setenv("DASHBOARD_SESSION_SECRET",
                       "a-test-secret-long-enough-for-session-signing")
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", ORIGIN)
    monkeypatch.setenv("DASHBOARD_COOKIE_SECURE", "false")
    monkeypatch.setenv("DHAN_CLIENT_ID", "")
    monkeypatch.setenv("DHAN_PIN", "")
    monkeypatch.setenv("DHAN_TOTP_SECRET", "")
    universe = tmp_path / "universe.txt"
    universe.write_text("ABC\nXYZ\n", encoding="utf-8")
    monkeypatch.setenv("DHAN_MIS_UNIVERSE_FILE", str(universe))


def login(client):
    response = client.post("/api/auth/login", headers={"Origin": ORIGIN},
                           json={"password": "test-dashboard-password"})
    assert response.status_code == 200


def test_realized_pnl_for_exit_is_direction_aware_and_never_invents_prices():
    assert realized_pnl_for_exit(direction="LONG", average_fill="100",
                                 exit_price="105.5", quantity=2) == Decimal("11.00")
    assert realized_pnl_for_exit(direction="SHORT", average_fill="100",
                                 exit_price="95.25", quantity=4) == Decimal("19.00")
    assert realized_pnl_for_exit(direction="LONG", average_fill="100",
                                 exit_price=None, quantity=2) is None
    assert realized_pnl_for_exit(direction="LONG", average_fill="100",
                                 exit_price="0", quantity=2) is None
    assert realized_pnl_for_exit(direction="FLAT", average_fill="100",
                                 exit_price="101", quantity=1) is None


def test_state_payload_exposes_live_desk_data(monkeypatch, tmp_path):
    ledger = DashboardLedger()
    configure_environment(monkeypatch, tmp_path, ledger)
    with TestClient(service.app) as client:
        assert client.get("/api/state").status_code == 401
        login(client)
        response = client.get("/api/state")
        assert response.status_code == 200
        body = response.json()

    assert body["positions"][0]["symbol"] == "ABC"
    assert body["positions"][0]["mark_price"] == 100.5
    assert body["positions"][0]["unrealized_pnl"] == 1.0
    assert body["positions"][0]["unrealized_pnl_percent"] == 0.5
    assert body["positions"][0]["exit_intent"] is None
    assert body["metrics"]["realized_pnl"] == 25.5
    assert body["metrics"]["cumulative_realized_pnl"] == 125.5
    assert body["metrics"]["open_pnl"] == 1.0
    assert body["metrics"]["open_pnl_complete"] is True
    assert body["metrics"]["positions_marked"] == 1
    assert body["metrics"]["closed_trades"] == 2
    assert [row["intent_id"] for row in body["orders"]] == ["intent-1"]
    assert body["trades"][0]["realized_pnl"] == 0.5
    assert body["fills"][0]["fill_id"] == "intent-1:ENTRY"
    assert body["daily_history"][0]["realized_pnl"] == 25.5
    assert len(body["equity_curve"]) == 2
    assert body["ticks"]["ABC"]["price"] == 100.5
    assert body["mapping_monitor"]["mapping_complete"] is True
    assert body["mapping_monitor"]["mapped_count"] == 2
    assert body["mapping_monitor"]["opening_ranges_ready"] == 1
    orb_by_symbol = {row["symbol"]: row for row in body["orb_monitor"]["symbols"]}
    assert orb_by_symbol["ABC"]["opening_candle_ready"] is True
    assert orb_by_symbol["ABC"]["last_price"] == 100.5
    assert orb_by_symbol["XYZ"]["state"] == "AWAITING_OPENING_CANDLE"
    assert body["ready"] is False
    assert body["entry_ready"] is False
    assert body["exit_ready"] is False


class CloseRuntime:
    def __init__(self, outcome=None):
        self.outcome = outcome or {"status": "ACKNOWLEDGED", "intent_id": "intent-exit-1",
                                   "broker_order_id": "order-exit-1", "attempts": 1}
        self.calls = []
        self.stopped = False

    def manual_close(self, position_id, fallback=None):
        self.calls.append((position_id, dict(fallback or {})))
        return dict(self.outcome)

    def stop(self):
        self.stopped = True


class CloseDhan:
    authenticated = True

    def __init__(self):
        self.logged_out = False

    def logout_local(self):
        self.logged_out = True


def setup_close_client(monkeypatch, tmp_path, outcome=None, exit_intent=None):
    ledger = DashboardLedger()
    ledger.exit_intent = exit_intent
    configure_environment(monkeypatch, tmp_path, ledger)
    return ledger, CloseRuntime(outcome)


def test_manual_close_requires_login_and_origin(monkeypatch, tmp_path):
    ledger, runtime = setup_close_client(monkeypatch, tmp_path)
    with TestClient(service.app) as client:
        monkeypatch.setattr(service, "execution_runtime", runtime)
        monkeypatch.setattr(service, "dhan", CloseDhan())
        assert client.post("/api/positions/pos-1/close").status_code == 401
        login(client)
        assert client.post("/api/positions/pos-1/close").status_code == 403
        assert runtime.calls == []


def test_manual_close_submits_broker_routed_exit_without_deleting_position(monkeypatch, tmp_path):
    ledger, runtime = setup_close_client(monkeypatch, tmp_path)
    with TestClient(service.app) as client:
        monkeypatch.setattr(service, "execution_runtime", runtime)
        monkeypatch.setattr(service, "dhan", CloseDhan())
        login(client)
        response = client.post("/api/positions/pos-1/close",
                               headers={"Origin": ORIGIN})
        assert response.status_code == 200
        body = response.json()
        assert body["submitted"] is True
        assert body["reconciled"] is False
        assert body["terminal"] is False
        assert body["status"] == "ACKNOWLEDGED"
        assert body["intent_id"] == "intent-exit-1"
        assert len(runtime.calls) == 1
        assert runtime.calls[0][0] == "pos-1"
        assert runtime.calls[0][1]["symbol"] == "ABC"
        assert runtime.calls[0][1]["direction"] == "LONG"
        assert runtime.calls[0][1]["quantity"] == 2
        assert [row["position_id"] for row in ledger.positions] == ["pos-1"]
        event_types = [row["event_type"] for row in ledger.events]
        assert "MANUAL_CLOSE_REQUESTED" in event_types
        assert "MANUAL_CLOSE_DISPATCHED" in event_types


def test_manual_close_rejects_active_exit_and_unknown_position(monkeypatch, tmp_path):
    ledger, runtime = setup_close_client(
        monkeypatch, tmp_path,
        exit_intent={"intent_id": "old", "status": "ACKNOWLEDGED", "reason": "MANUAL",
                     "manual_action_required": False})
    with TestClient(service.app) as client:
        monkeypatch.setattr(service, "execution_runtime", runtime)
        monkeypatch.setattr(service, "dhan", CloseDhan())
        login(client)
        assert client.post("/api/positions/pos-1/close",
                           headers={"Origin": ORIGIN}).status_code == 409
        assert client.post("/api/positions/missing/close",
                           headers={"Origin": ORIGIN}).status_code == 404
        assert runtime.calls == []
        ledger.exit_intent = {"intent_id": "old", "status": "EXIT_FAILED",
                              "reason": "MANUAL", "manual_action_required": True}
        retry = client.post("/api/positions/pos-1/close", headers={"Origin": ORIGIN})
        assert retry.status_code == 200 and len(runtime.calls) == 1


def test_manual_close_maps_blocked_unknown_and_rejected_outcomes(monkeypatch, tmp_path):
    ledger, runtime = setup_close_client(monkeypatch, tmp_path)
    with TestClient(service.app) as client:
        monkeypatch.setattr(service, "execution_runtime", runtime)
        monkeypatch.setattr(service, "dhan", CloseDhan())
        login(client)

        runtime.outcome = {"status": "BLOCKED", "intent_id": "i1",
                           "failed_gates": ["dhan_authenticated", "ledger_healthy"]}
        blocked = client.post("/api/positions/pos-1/close", headers={"Origin": ORIGIN})
        assert blocked.status_code == 409
        assert "dhan_authenticated" in blocked.json()["detail"]
        assert any(row["event_type"] == "MANUAL_CLOSE_BLOCKED" for row in ledger.events)

        runtime.outcome = {"status": "SUBMISSION_UNKNOWN", "intent_id": "i1",
                           "attempts": 1}
        unknown = client.post("/api/positions/pos-1/close", headers={"Origin": ORIGIN})
        assert unknown.status_code == 202
        assert unknown.json()["reconciled"] is False
        assert unknown.json()["requires_reconciliation"] is True
        assert unknown.json()["submitted"] is False

        runtime.outcome = {"status": "REJECTED", "intent_id": "i1", "attempts": 2}
        rejected = client.post("/api/positions/pos-1/close", headers={"Origin": ORIGIN})
        assert rejected.status_code == 502
        assert [row["position_id"] for row in ledger.positions] == ["pos-1"]

        runtime.outcome = {"status": "DUPLICATE_OR_ALREADY_RESERVED", "intent_id": "i1"}
        duplicate = client.post("/api/positions/pos-1/close", headers={"Origin": ORIGIN})
        assert duplicate.status_code == 409

        monkeypatch.setattr(service, "dhan", None)
        assert client.post("/api/positions/pos-1/close",
                           headers={"Origin": ORIGIN}).status_code == 503
        monkeypatch.setattr(service, "dhan", CloseDhan())
        monkeypatch.setattr(service, "execution_runtime", None)
        assert client.post("/api/positions/pos-1/close",
                           headers={"Origin": ORIGIN}).status_code == 503


class RuntimeStore:
    def __init__(self, positions):
        self.positions = list(positions)
        self.intents = {}

    def reserve_intent(self, record):
        current = self.intents.get(record["intent_id"])
        if current and current["status"] not in {
                "BLOCKED_BEFORE_SEND", "REJECTED", "EXIT_FAILED"}:
            return False
        self.intents[record["intent_id"]] = {**record, "status": "RESERVED"}
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, day):
        return list(self.positions)

    def confirm_position(self, intent_id, position):
        self.positions = [p for p in self.positions if p.position_id != position.position_id]
        self.positions.append(position)


class RuntimeBroker:
    def __init__(self):
        self.calls = []

    def market_order(self, **payload):
        self.calls.append(payload)
        return {"orderId": f"order-{len(self.calls)}"}


def runtime_ready(**overrides):
    checks = {
        "dhan_authenticated": True, "ledger_healthy": True, "mapping_fresh": True,
        "opening_candle_complete": True, "market_feed_fresh": True,
        "market_window": True, "live_switch": True,
    }
    checks.update(overrides)
    return checks


def test_runtime_manual_close_routes_exit_without_archiving_and_blocks_duplicates():
    position = Position("pos-1", DAY, "ABC", "12345", "LONG", 2,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    store = RuntimeStore([position])
    broker = RuntimeBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=runtime_ready,
        settings=lambda: DeskSettings(quantity=2),
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST))
    runtime.load_session(DAY, [], {"ABC": {"security_id": "12345"}})

    result = runtime.manual_close("pos-1")
    assert result["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1
    assert broker.calls[0]["security_id"] == "12345"
    assert broker.calls[0]["direction"] == "SHORT"
    assert broker.calls[0]["quantity"] == 2
    intent = next(iter(store.intents.values()))
    assert intent["intent_type"] == "EXIT"
    assert intent["reason"] == "MANUAL"
    assert intent["position_id"] == "pos-1"
    assert intent["status"] == "ACKNOWLEDGED"
    assert "ABC" in runtime._positions

    duplicate = runtime.manual_close("pos-1")
    assert duplicate["status"] == "DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls) == 1
    assert "ABC" in runtime._positions


def test_runtime_manual_close_blocks_failed_exit_gate_and_uses_ledger_fallback():
    position = Position("pos-1", DAY, "ABC", "12345", "LONG", 1,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    store = RuntimeStore([])
    broker = RuntimeBroker()
    runtime = DhanExecutionRuntime(
        broker=broker, store=store,
        readiness=lambda: runtime_ready(dhan_authenticated=False),
        settings=lambda: DeskSettings(), clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST))
    runtime.load_session(DAY, [], {})
    blocked = runtime.manual_close("pos-1", fallback={
        "session_date": DAY.isoformat(), "symbol": "ABC", "security_id": "12345",
        "direction": "LONG", "quantity": 1})
    assert blocked["status"] == "BLOCKED"
    assert blocked["failed_gates"] == ["dhan_authenticated"]
    assert broker.calls == []
    intent = next(iter(store.intents.values()))
    assert intent["status"] == "BLOCKED_BEFORE_SEND"
    assert intent["reason"] == "MANUAL"

    runtime.readiness = runtime_ready
    fallback = runtime.manual_close("pos-1", fallback={
        "session_date": DAY.isoformat(), "symbol": "ABC", "security_id": "12345",
        "direction": "LONG", "quantity": 1})
    assert fallback["status"] == "ACKNOWLEDGED"
    assert len(broker.calls) == 1
    assert runtime.manual_close("pos-1", fallback={"symbol": "ABC"})[
        "status"] == "INVALID_POSITION"


def test_reconcile_settles_terminal_exit_with_authoritative_trade_price(monkeypatch):
    position = Position("pos-1", DAY, "ABC", "12345", "LONG", 2,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    settled = []
    updates = []

    class Ledger:
        def save_broker_books(self, day, books):
            self.books = books

        def opening_ranges(self, day):
            return {}

        def open_positions(self, day):
            return [position]

        def pending_intents(self, day):
            return [{
                "intent_id": "exit-1", "intent_type": "EXIT", "position_id": "pos-1",
                "security_id": "12345", "symbol": "ABC", "correlation_id": "corr-1",
                "broker_order_id": "order-1", "status": "ACKNOWLEDGED",
                "payload": json.dumps({"reason": "MANUAL"}),
            }]

        def settle_position_exit(self, **payload):
            settled.append(payload)

        def close_position(self, position_id):
            raise AssertionError("terminal settlement should use settle_position_exit")

        def update_intent(self, intent_id, status, detail):
            updates.append((intent_id, status, detail))

    class Runtime:
        def refresh_positions(self):
            pass

    class Broker:
        authenticated = True

        def account_books(self):
            return {
                "orders": [{"orderId": "order-1", "orderStatus": "TRADED"}],
                "positions": [],
                "trades": [
                    {"orderId": "order-1", "tradedPrice": "105.5", "tradedQuantity": 1},
                    {"orderId": "order-1", "tradedPrice": "106.5", "tradedQuantity": 1},
                ],
            }

    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "dhan", Broker())
    monkeypatch.setattr(service, "current_day", lambda: DAY)
    service.reconcile_broker_books()

    assert len(settled) == 1
    assert settled[0]["position_id"] == "pos-1"
    assert settled[0]["intent_id"] == "exit-1"
    assert settled[0]["exit_price"] == Decimal("106.0000")
    assert settled[0]["exit_reason"] == "MANUAL"
    assert settled[0]["terminal"] is True
    assert updates == [("exit-1", "FILLED", {"reconciled": True})]


def test_reconcile_partial_exit_requires_explicit_nonzero_broker_position(monkeypatch):
    position = Position("pos-1", DAY, "ABC", "12345", "LONG", 2,
                        Decimal("100"), Decimal("105"), Decimal("95"), None)
    settled = []
    updates = []
    broker_positions = []

    class Ledger:
        def save_broker_books(self, day, books):
            pass

        def opening_ranges(self, day):
            return {}

        def open_positions(self, day):
            return [position]

        def pending_intents(self, day):
            return [{
                "intent_id": "exit-1", "intent_type": "EXIT", "position_id": "pos-1",
                "security_id": "12345", "symbol": "ABC", "correlation_id": "corr-1",
                "broker_order_id": "order-1", "status": "ACKNOWLEDGED",
                "payload": json.dumps({"reason": "MANUAL"}),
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

        def account_books(self):
            return {
                "orders": [{"orderId": "order-1", "orderStatus": "PART_TRADED"}],
                "positions": broker_positions,
                "trades": [{"orderId": "order-1", "tradedPrice": "101",
                            "tradedQuantity": 1}],
            }

    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "dhan", Broker())
    monkeypatch.setattr(service, "current_day", lambda: DAY)

    # An absent broker position row is not evidence of a partial fill.
    service.reconcile_broker_books()
    assert settled == []
    assert updates == []

    # An explicit non-zero broker position is required and settles the
    # remaining quantity without archiving the local position.
    broker_positions.append({"securityId": "12345", "netQty": 1})
    service.reconcile_broker_books()
    assert len(settled) == 1
    assert settled[0]["position_id"] == "pos-1"
    assert settled[0]["terminal"] is False
    assert settled[0]["remaining_quantity"] == 1
    assert updates == [("exit-1", "EXIT_PARTIAL",
                        {"remaining_quantity": 1, "manual_action_required": True})]
