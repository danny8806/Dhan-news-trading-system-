"""New PostgreSQL ledger namespace for Dhan Desk V2."""
from __future__ import annotations

import json
import hashlib
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text

IST = ZoneInfo("Asia/Kolkata")
ACTIVE_ORDER_STATUSES = ("RESERVED", "SUBMITTING", "SUBMISSION_UNKNOWN",
                         "ACKNOWLEDGED", "PARTIAL", "EXIT_PARTIAL", "EXIT_RECOVERY")


def _decimal_or_none(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _money_str(value: Any) -> str | None:
    parsed = _decimal_or_none(value)
    if parsed is None:
        return None
    return str(parsed.quantize(Decimal("0.01")))


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


def _number(value: Any, digits: int | None = 2) -> float | None:
    parsed = _decimal_or_none(value)
    if parsed is None:
        return None
    # Legacy price callers pass4; retain their full numeric precision as well.
    return float(parsed) if digits in (None, 4) else float(round(parsed, digits))


def _price_str(value: Any) -> str | None:
    """Exact price for API/display; never quantize a local trigger level."""
    parsed = _decimal_or_none(value)
    return format(parsed, "f") if parsed is not None else None


def realized_pnl_for_exit(*, direction: str, average_fill: Any,
                          exit_price: Any, quantity: int) -> Decimal | None:
    """Return realized P&L for one exit fill without inventing a fill price."""
    entry = _decimal_or_none(average_fill)
    exit_value = _decimal_or_none(exit_price)
    if (entry is None or exit_value is None or exit_value <= 0
            or entry <= 0 or quantity <= 0 or direction not in {"LONG", "SHORT"}):
        return None
    if direction == "LONG":
        pnl = (exit_value - entry) * Decimal(quantity)
    else:
        pnl = (entry - exit_value) * Decimal(quantity)
    return pnl.quantize(Decimal("0.01"))


def existing_reset_outcome(marker_outcome: str, has_newer_selection: bool) -> str:
    """Decide what a repeated scheduled-reset tick should report.

    A selection saved after the stored reset marker is never cleared by an old
    marker.  Otherwise a stored RESET is reported as ALREADY_RESET so callers
    can make their in-memory cleanup idempotent instead of clearing newly
    selected symbols on every maintenance tick.
    """
    if has_newer_selection:
        return "SKIPPED_NEWER_SELECTION"
    if marker_outcome == "RESET":
        return "ALREADY_RESET"
    return marker_outcome


class PostgresLedger:
    def __init__(self, url: str):
        if not url.startswith(("postgresql://", "postgresql+psycopg://")):
            raise ValueError("A PostgreSQL LIVE_DATABASE_URL is required")
        # The execution runtime may have up to 25 order workers plus
        # reconciliation/readiness reads. Keep enough connections that the
        # database pool is not a throughput bottleneck; pool_timeout keeps
        # saturation bounded and visible.
        self.engine = create_engine(url, pool_pre_ping=True, pool_size=15,
                                    max_overflow=25, pool_timeout=15)

    def initialize(self) -> None:
        statements = [
            "CREATE SCHEMA IF NOT EXISTS dhan_desk_v2",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.control (id SMALLINT PRIMARY KEY CHECK (id=1), live_switch BOOLEAN NOT NULL DEFAULT FALSE, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "INSERT INTO dhan_desk_v2.control (id, live_switch) VALUES (1, FALSE) ON CONFLICT (id) DO NOTHING",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.settings (id SMALLINT PRIMARY KEY CHECK (id=1), payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.sessions (session_date DATE PRIMARY KEY, selection JSONB, selection_sha256 TEXT, locked BOOLEAN NOT NULL DEFAULT FALSE, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "ALTER TABLE dhan_desk_v2.sessions ADD COLUMN IF NOT EXISTS mapping JSONB",
            "ALTER TABLE dhan_desk_v2.sessions ADD COLUMN IF NOT EXISTS mapping_sha256 TEXT",
            "ALTER TABLE dhan_desk_v2.sessions ADD COLUMN IF NOT EXISTS mapped_at TIMESTAMPTZ",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.events (id BIGSERIAL PRIMARY KEY, session_date DATE, event_type TEXT NOT NULL, detail JSONB NOT NULL DEFAULT '{}'::jsonb, created_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.order_intents (intent_id TEXT PRIMARY KEY, session_date DATE NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL, payload JSONB NOT NULL, status TEXT NOT NULL, intent_type TEXT NOT NULL DEFAULT 'ENTRY', position_id TEXT, correlation_id TEXT, security_id TEXT, quantity INTEGER, broker_order_id TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS intent_type TEXT NOT NULL DEFAULT 'ENTRY'",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS position_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS correlation_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS security_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS quantity INTEGER",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS broker_order_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now()",
            "CREATE UNIQUE INDEX IF NOT EXISTS dhan_desk_v2_one_entry_per_symbol ON dhan_desk_v2.order_intents(session_date,symbol) WHERE intent_type='ENTRY'",
            "CREATE UNIQUE INDEX IF NOT EXISTS dhan_desk_v2_one_exit_per_position ON dhan_desk_v2.order_intents(position_id) WHERE intent_type='EXIT'",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.fills (fill_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL, payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS session_date DATE",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS symbol TEXT",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS intent_type TEXT",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS position_id TEXT",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS realized_pnl NUMERIC",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS quantity INTEGER",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS price NUMERIC",
            "ALTER TABLE dhan_desk_v2.fills ADD COLUMN IF NOT EXISTS side TEXT",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_fills_session_idx ON dhan_desk_v2.fills(session_date)",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_fills_position_idx ON dhan_desk_v2.fills(position_id)",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_order_intents_session_idx ON dhan_desk_v2.order_intents(session_date)",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_events_session_idx ON dhan_desk_v2.events(session_date)",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.positions (position_id TEXT PRIMARY KEY, session_date DATE NOT NULL, symbol TEXT NOT NULL, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "ALTER TABLE dhan_desk_v2.positions ADD COLUMN IF NOT EXISTS opened_at TIMESTAMPTZ NOT NULL DEFAULT now()",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.closed_positions (position_id TEXT PRIMARY KEY, session_date DATE NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL, quantity INTEGER NOT NULL, entry_payload JSONB NOT NULL, exit_price NUMERIC, exit_reason TEXT, exit_intent_id TEXT, realized_pnl NUMERIC, opened_at TIMESTAMPTZ, closed_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_closed_positions_session_idx ON dhan_desk_v2.closed_positions(session_date)",
            "CREATE INDEX IF NOT EXISTS dhan_desk_v2_closed_positions_closed_idx ON dhan_desk_v2.closed_positions(closed_at)",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.equity_snapshots (session_date DATE PRIMARY KEY, realized_pnl NUMERIC NOT NULL DEFAULT 0, cumulative_realized_pnl NUMERIC NOT NULL DEFAULT 0, closed_trades INTEGER NOT NULL DEFAULT 0, winning_trades INTEGER NOT NULL DEFAULT 0, losing_trades INTEGER NOT NULL DEFAULT 0, snapshot JSONB NOT NULL DEFAULT '{}'::jsonb, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.opening_ranges (session_date DATE NOT NULL, symbol TEXT NOT NULL, security_id TEXT NOT NULL, payload JSONB NOT NULL, saved_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY(session_date,symbol))",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.latest_ticks (session_date DATE NOT NULL, symbol TEXT NOT NULL, security_id TEXT NOT NULL, price NUMERIC NOT NULL, exchange_at TIMESTAMPTZ NOT NULL, received_at TIMESTAMPTZ NOT NULL, feed_generation INTEGER NOT NULL, PRIMARY KEY(session_date,symbol))",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.broker_books (session_date DATE PRIMARY KEY, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.session_resets (session_date DATE PRIMARY KEY, reset_at TIMESTAMPTZ NOT NULL, outcome TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
        ]
        with self.engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))
            conn.execute(text("INSERT INTO dhan_desk_v2.settings (id,payload) VALUES (1,CAST(:payload AS jsonb)) ON CONFLICT (id) DO NOTHING"),
                         {"payload": json.dumps({"size_mode": "QUANTITY", "quantity": 2,
                            "capital_per_stock": "100000", "trigger_mode": "SIGNAL_DIRECTION",
                            "stop_mode": "OFF", "stop_percent": "1", "eod_time": "15:00"})})

    def read_control(self) -> bool:
        with self.engine.connect() as conn:
            row = conn.execute(text("SELECT live_switch FROM dhan_desk_v2.control WHERE id=1")).first()
            if row is None:
                raise RuntimeError("Dhan live control state is missing")
            return bool(row[0])

    def set_control(self, enabled: bool) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("UPDATE dhan_desk_v2.control SET live_switch=:enabled,updated_at=now() WHERE id=1"),
                         {"enabled": enabled})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'LIVE_SWITCH',CAST(:detail AS jsonb))"),
                         {"day": datetime.now(IST).date(), "detail": json.dumps({"enabled": enabled})})

    def settings(self) -> dict[str, Any]:
        with self.engine.connect() as conn:
            row = conn.execute(text("SELECT payload FROM dhan_desk_v2.settings WHERE id=1")).first()
            if row is None:
                raise RuntimeError("Dhan settings state is missing")
            return dict(row[0])

    def update_settings(self, payload: dict[str, Any]) -> None:
        with self.engine.begin() as conn:
            live = conn.execute(text(
                "SELECT live_switch FROM dhan_desk_v2.control WHERE id=1 FOR UPDATE")).scalar_one()
            if live:
                raise ValueError("Turn the live switch OFF before changing settings")
            conn.execute(text("UPDATE dhan_desk_v2.settings SET payload=CAST(:payload AS jsonb),updated_at=now() WHERE id=1"),
                         {"payload": json.dumps(payload)})

    def session(self, day: date) -> dict[str, Any]:
        with self.engine.begin() as conn:
            conn.execute(text("INSERT INTO dhan_desk_v2.sessions (session_date) VALUES (:day) ON CONFLICT (session_date) DO NOTHING"), {"day": day})
            row = conn.execute(text("SELECT selection,selection_sha256,locked,updated_at,mapping,mapping_sha256,mapped_at FROM dhan_desk_v2.sessions WHERE session_date=:day"), {"day": day}).first()
            if row is None:
                raise RuntimeError("Current-session ledger state is unavailable")
            return {"session_date": day.isoformat(), "selection": row[0], "sha256": row[1],
                    "locked": bool(row[2]), "updated_at": row[3].isoformat() if row[3] else None,
                    "mapping":row[4],"mapping_sha256":row[5],
                    "mapped_at":row[6].isoformat() if row[6] else None}

    def save_selection(self, day: date, selection: list[dict[str, str]], digest: str) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("SELECT session_date FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            conn.execute(text("INSERT INTO dhan_desk_v2.sessions (session_date,selection,selection_sha256,locked) VALUES (:day,CAST(:selection AS jsonb),:digest,TRUE) ON CONFLICT (session_date) DO UPDATE SET selection=EXCLUDED.selection,selection_sha256=EXCLUDED.selection_sha256,locked=TRUE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() WHERE dhan_desk_v2.sessions.locked=FALSE"),
                         {"day": day, "selection": json.dumps(selection), "digest": digest})
            row = conn.execute(text("SELECT locked,selection_sha256 FROM dhan_desk_v2.sessions WHERE session_date=:day"), {"day": day}).first()
            if not row or not row[0] or row[1] != digest:
                raise ValueError("A different list is already locked for this session")
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'CSV_LOCKED',CAST(:detail AS jsonb))"),
                         {"day": day, "detail": json.dumps({"sha256": digest, "symbols": len(selection)})})

    @staticmethod
    def _has_order_activity(conn,day:date) -> bool:
        # Any open position (including one carried from a previous session) or
        # unresolved live order intent protects state from list/reset edits.
        # Expand the status values into explicit bind parameters; a tuple bound
        # to "IN :param" is not expanded by SQLAlchemy text() and produces
        # invalid SQL on both SQLite and PostgreSQL.
        active_params = {f"active_{index}": status
                         for index, status in enumerate(ACTIVE_ORDER_STATUSES)}
        placeholders = ", ".join(f":active_{index}"
                                 for index in range(len(ACTIVE_ORDER_STATUSES)))
        return bool(conn.execute(text(
            "SELECT EXISTS(SELECT 1 FROM dhan_desk_v2.positions) "
            "OR EXISTS(SELECT 1 FROM dhan_desk_v2.order_intents "
            f"WHERE status IN ({placeholders}))"),
            active_params).scalar())

    @staticmethod
    def _assert_selection_change_allowed(conn, day: date) -> None:
        # The live switch controls broker dispatch only.
        return None

    def unlock_selection(self,day:date) -> bool:
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn,day)
            row=conn.execute(text("SELECT locked FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if row is None or not row[0]:
                return False
            conn.execute(text("UPDATE dhan_desk_v2.sessions SET locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() WHERE session_date=:day"),{"day":day})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'SELECTION_UNLOCKED','{}'::jsonb)"),{"day":day})
            return True

    def reset_selection(self,day:date) -> bool:
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn,day)
            row=conn.execute(text("SELECT locked,selection FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if row is None or (not row[0] and row[1] is None):
                return False
            conn.execute(text("UPDATE dhan_desk_v2.sessions SET selection=NULL,selection_sha256=NULL,locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() WHERE session_date=:day"),{"day":day})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'SELECTION_RESET','{}'::jsonb)"),{"day":day})
            return True

    def scheduled_reset_selection(self, day: date, reset_at: datetime) -> str:
        """Idempotently clear one session's active selection for maintenance."""
        with self.engine.begin() as conn:
            session_query = text(
                "SELECT selection,locked,updated_at FROM dhan_desk_v2.sessions "
                "WHERE session_date=:day FOR UPDATE")
            args = {"day": day}
            session = conn.execute(session_query, args).first()
            if session is None:
                conn.execute(text(
                    "INSERT INTO dhan_desk_v2.sessions (session_date) VALUES (:day) "
                    "ON CONFLICT (session_date) DO NOTHING"), args)
                session = conn.execute(session_query, args).first()
            marker = conn.execute(text(
                "SELECT outcome,reset_at,updated_at FROM dhan_desk_v2.session_resets "
                "WHERE session_date=:day"), args).first()
            has_selection = session[0] is not None or session[1]
            if marker is not None:
                if marker[0] == "SKIPPED_NEWER_SELECTION" or (
                        has_selection and session[2] > marker[2]):
                    return "SKIPPED_NEWER_SELECTION"
                return "ALREADY_RESET"
            if has_selection and session[2] > reset_at:
                outcome = "SKIPPED_NEWER_SELECTION"
            else:
                conn.execute(text(
                    "UPDATE dhan_desk_v2.sessions SET selection=NULL,selection_sha256=NULL,"
                    "locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() "
                    "WHERE session_date=:day"), args)
                outcome = "RESET"
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.session_resets(session_date,reset_at,outcome) "
                "VALUES (:day,:reset_at,:outcome)"),
                {"day": day, "reset_at": reset_at, "outcome": outcome})
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.events(session_date,event_type,detail) "
                "VALUES (:day,:event,CAST(:detail AS jsonb))"),
                {"day": day,
                 "event": "SELECTION_RESET_SKIPPED" if outcome != "RESET" else "SELECTION_RESET",
                 "detail": json.dumps({"scheduled": True, "outcome": outcome})})
            return outcome

    def save_mapping(self, day:date, mapping:dict[str,dict], digest:str) -> None:
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn,day)
            row=conn.execute(text("SELECT locked FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if row is None or not row[0]:
                raise ValueError("Lock the session list before saving Dhan mappings")
            if self._has_order_activity(conn,day):
                raise ValueError("Dhan mappings cannot change after order activity or a position exists")
            conn.execute(text("UPDATE dhan_desk_v2.sessions SET mapping=CAST(:mapping AS jsonb),mapping_sha256=:digest,mapped_at=now(),updated_at=now() WHERE session_date=:day AND locked=TRUE"),
                         {"day":day,"mapping":json.dumps(mapping),"digest":digest})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'MAPPING_REFRESHED',CAST(:detail AS jsonb))"),
                         {"day":day,"detail":json.dumps({"sha256":digest,"mapped_symbols":len(mapping)})})

    def save_tick(self, day:date, symbol:str, security_id:str, price:str,
                  exchange_at:datetime, received_at:datetime, generation:int) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("INSERT INTO dhan_desk_v2.latest_ticks (session_date,symbol,security_id,price,exchange_at,received_at,feed_generation) VALUES (:day,:symbol,:security,:price,:exchange_at,:received_at,:generation) ON CONFLICT (session_date,symbol) DO UPDATE SET security_id=EXCLUDED.security_id,price=EXCLUDED.price,exchange_at=EXCLUDED.exchange_at,received_at=EXCLUDED.received_at,feed_generation=EXCLUDED.feed_generation"),
                         {"day":day,"symbol":symbol,"security":security_id,"price":price,
                          "exchange_at":exchange_at,"received_at":received_at,"generation":generation})

    def save_opening_range(self, day:date, symbol:str, security_id:str, payload:dict) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("INSERT INTO dhan_desk_v2.opening_ranges (session_date,symbol,security_id,payload) VALUES (:day,:symbol,:security,CAST(:payload AS jsonb)) ON CONFLICT (session_date,symbol) DO UPDATE SET security_id=EXCLUDED.security_id,payload=EXCLUDED.payload,saved_at=now()"),
                         {"day":day,"symbol":symbol,"security":security_id,"payload":json.dumps({k:str(v) for k,v in payload.items()})})

    def opening_ranges(self, day:date) -> dict[str,dict]:
        with self.engine.connect() as conn:
            rows=conn.execute(text("SELECT symbol,payload FROM dhan_desk_v2.opening_ranges WHERE session_date=:day"),{"day":day}).all()
        return {symbol:dict(payload) for symbol,payload in rows}

    def save_broker_books(self, day:date, books:dict) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("INSERT INTO dhan_desk_v2.broker_books (session_date,payload,updated_at) VALUES (:day,CAST(:payload AS jsonb),now()) ON CONFLICT (session_date) DO UPDATE SET payload=EXCLUDED.payload,updated_at=now()"),
                         {"day":day,"payload":json.dumps(books)})

    def broker_books(self, day:date) -> dict[str,Any] | None:
        with self.engine.connect() as conn:
            row=conn.execute(text("SELECT payload,updated_at FROM dhan_desk_v2.broker_books WHERE session_date=:day"),{"day":day}).first()
        if row is None:
            return None
        return {"payload":dict(row[0]),"updated_at":row[1].isoformat() if row[1] else None}

    def reserve_intent(self,record:dict) -> bool:
        session_day = date.fromisoformat(record["session_date"])
        with self.engine.begin() as conn:
            if record.get("intent_type","ENTRY")=="ENTRY":
                locked=conn.execute(text("SELECT locked FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),
                                    {"day":session_day}).scalar()
                if locked is not True:
                    return False
            result=conn.execute(text(
                "INSERT INTO dhan_desk_v2.order_intents "
                "(intent_id,session_date,symbol,direction,payload,status,intent_type,"
                "position_id,correlation_id,security_id,quantity) VALUES "
                "(:intent_id,:session_date,:symbol,:direction,CAST(:payload AS jsonb),"
                ":status,:intent_type,:position_id,:correlation_id,:security_id,:quantity) "
                "ON CONFLICT (intent_id) DO UPDATE SET status='RESERVED', "
                "direction=EXCLUDED.direction, quantity=EXCLUDED.quantity, "
                "position_id=EXCLUDED.position_id, correlation_id=EXCLUDED.correlation_id, "
                "security_id=EXCLUDED.security_id, payload=EXCLUDED.payload, updated_at=now() "
                "WHERE (dhan_desk_v2.order_intents.intent_type='ENTRY' "
                "       AND dhan_desk_v2.order_intents.status='BLOCKED_BEFORE_SEND') "
                "   OR (dhan_desk_v2.order_intents.intent_type='EXIT' "
                "       AND dhan_desk_v2.order_intents.status IN "
                "           ('BLOCKED_BEFORE_SEND','REJECTED','EXIT_FAILED') "
                "       AND NOT (COALESCE(dhan_desk_v2.order_intents.payload->>'reason','')='EOD' "
                "           AND (dhan_desk_v2.order_intents.broker_order_id IS NOT NULL "
                "                OR dhan_desk_v2.order_intents.status='EXIT_FAILED')))"),
                {"intent_id": record["intent_id"],
                 "session_date": session_day,
                 "symbol": record["symbol"], "direction": record["direction"],
                 "payload": json.dumps(record), "status": record.get("status", "RESERVED"),
                 "intent_type": record.get("intent_type", "ENTRY"),
                 "position_id": record.get("position_id"),
                 "correlation_id": record.get("correlation_id"),
                 "security_id": record.get("security_id"),
                 "quantity": record.get("quantity")})
            if result.rowcount != 1:
                return False
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                "VALUES (:day,'ORDER_INTENT',CAST(:detail AS jsonb))"),
                {"day": session_day, "detail": json.dumps({
                    "status": "RESERVED", "intent_id": record["intent_id"],
                    "symbol": record["symbol"], "direction": record["direction"],
                    "intent_type": record.get("intent_type", "ENTRY"),
                    "position_id": record.get("position_id"),
                    "quantity": record.get("quantity"),
                    "reason": record.get("reason")})})
            return True

    def update_intent(self, intent_id:str, status:str, detail:dict) -> None:
        notable = status.upper() in {
            "ACKNOWLEDGED", "BLOCKED_BEFORE_SEND", "SUBMISSION_UNKNOWN",
            "PARTIAL", "EXIT_PARTIAL", "EXIT_FAILED", "REJECTED", "FILLED",
            "CANCELLED", "EXPIRED", "EXIT_RECOVERY"}
        with self.engine.begin() as conn:
            row = None
            if notable:
                row = conn.execute(text(
                    "SELECT session_date,symbol,intent_type,position_id "
                    "FROM dhan_desk_v2.order_intents WHERE intent_id=:intent_id"),
                    {"intent_id": intent_id}).mappings().first()
            conn.execute(text("UPDATE dhan_desk_v2.order_intents SET status=:status,payload=payload || CAST(:detail AS jsonb),broker_order_id=COALESCE(:broker_order_id,broker_order_id),updated_at=now() WHERE intent_id=:intent_id"),
                         {"intent_id":intent_id,"status":status,"detail":json.dumps(detail),
                          "broker_order_id":detail.get("broker_order_id")})
            if row is not None:
                day = row["session_date"]
                if isinstance(day, str):
                    day = date.fromisoformat(day)
                event = {"status": status, "intent_id": intent_id,
                         "symbol": row["symbol"], "intent_type": row["intent_type"],
                         "position_id": row["position_id"]}
                for key in ("reason", "broker_status", "failed_gates",
                            "manual_action_required", "reconciled", "remaining_quantity",
                            "broker_order_id", "attempt", "cancel_attempts",
                            "cancel_requested_for", "stage"):
                    if key in detail:
                        event[key] = detail[key]
                conn.execute(text(
                    "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                    "VALUES (:day,'ORDER_INTENT',CAST(:detail AS jsonb))"),
                    {"day": day, "detail": json.dumps(event)})

    def pending_intents(self, day: date | None = None) -> list[dict[str, Any]]:
        """Return unresolved intents for reconciliation.

        ``day`` is an optional session filter; callers reconciling across a
        carried overnight position pass ``None`` so older-session intents are
        not lost. Never-sent blocked intents are excluded so reconciliation
        cannot bind an unrelated broker position to them.
        """
        query = ("SELECT intent_id,session_date,symbol,direction,payload,status,"
                 "intent_type,position_id,correlation_id,security_id,quantity,"
                 "broker_order_id FROM dhan_desk_v2.order_intents "
                 "WHERE status NOT IN "
                 "('FILLED','REJECTED','CANCELLED','BLOCKED_BEFORE_SEND','EXPIRED')")
        params: dict[str, Any] = {}
        if day is not None:
            query += " AND session_date=:day"
            params["day"] = day
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        return [dict(row) for row in rows]

    def eod_exit_candidates(self) -> list[dict]:
        with self.engine.connect() as conn:
            rows = conn.execute(text(
                self._ORDER_SELECT + " WHERE intent_type='EXIT' AND payload->>'reason'='EOD' "
                "AND status NOT IN ('FILLED','BLOCKED_BEFORE_SEND') "
                "AND (broker_order_id IS NOT NULL OR payload ? 'eod_recovery') "
                "AND EXISTS (SELECT 1 FROM dhan_desk_v2.positions p "
                "WHERE p.position_id=dhan_desk_v2.order_intents.position_id) "
                "ORDER BY created_at")).mappings().all()
        return [self._order_dict(row) for row in rows]

    @contextmanager
    def eod_exit_lock(self, intent_id: str):
        """Cross-process ownership; released automatically if a worker dies."""
        key = int.from_bytes(hashlib.sha256(("eod:" + intent_id).encode()).digest()[:8],
                             "big", signed=True)
        with self.engine.connect() as conn:
            acquired = conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key":key}).scalar_one()
            try:
                yield bool(acquired)
            finally:
                if acquired:
                    conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key":key})

    def claim_eod_recovery(self, intent_id: str, broker_id: str | None) -> dict | None:
        with self.engine.begin() as conn:
            row = conn.execute(text(
                self._ORDER_SELECT + " WHERE intent_id=:id FOR UPDATE"), {"id":intent_id}).mappings().first()
            if (row is None or row["status"] == "FILLED"
                    or row["broker_order_id"] != broker_id):
                return None
            conn.execute(text(
                "UPDATE dhan_desk_v2.order_intents SET status='EXIT_RECOVERY', "
                "payload=payload || CAST(:detail AS jsonb) "
                "WHERE intent_id=:id"), {"id":intent_id,"detail":json.dumps({"eod_recovery":True})})
            return self._order_dict(row)

    def prepare_eod_replacement(self, intent_id: str, broker_id: str,
                                quantity: int, submitted_at: str) -> dict | None:
        with self.engine.begin() as conn:
            row = conn.execute(text(
                self._ORDER_SELECT + " WHERE intent_id=:id FOR UPDATE"), {"id":intent_id}).mappings().first()
            if (row is None or row["status"] != "EXIT_RECOVERY"
                    or row["broker_order_id"] != broker_id):
                return None
            position = conn.execute(text(
                "SELECT payload FROM dhan_desk_v2.positions WHERE position_id=:id FOR UPDATE"),
                {"id":row["position_id"]}).first()
            if position is None or int(position[0]["quantity"]) != quantity or quantity <= 0:
                return None
            payload = dict(row["payload"])
            attempts = list(payload.get("eod_attempts") or [])
            attempts.append({"broker_order_id":broker_id, "correlation_id":row["correlation_id"],
                             "quantity":row["quantity"], "submitted_at":payload.get("submitted_at")})
            correlation = "de" + hashlib.sha256(
                f"{intent_id}:{len(attempts)}".encode()).hexdigest()[:28]
            payload.update(eod_attempts=attempts, cancel_requested_for=None,
                           known_unsent=True, cancel_attempts=0, cancel_requested_at=None,
                           manual_action_required=False,
                           quantity=quantity, correlation_id=correlation, eod_recovery=True,
                           broker_order_id=None, submitted_at=submitted_at)
            conn.execute(text(
                "UPDATE dhan_desk_v2.order_intents SET status='SUBMITTING', "
                "broker_order_id=NULL, correlation_id=:correlation, quantity=:quantity, "
                "payload=CAST(:payload AS jsonb), updated_at=now() WHERE intent_id=:id"),
                {"id":intent_id,"correlation":correlation,"quantity":quantity,
                 "payload":json.dumps(payload)})
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                "VALUES (:day,'EOD_REPLACEMENT',CAST(:detail AS jsonb))"),
                {"day":row["session_date"], "detail":json.dumps({
                    "symbol":row["symbol"], "intent_id":intent_id,
                    "previous_order_id":broker_id, "remaining_quantity":quantity,
                    "retry_count":len(attempts), "order_type":"MARKET"})})
            return {**self._order_dict(row), "quantity":quantity,
                    "correlation_id":correlation, "broker_order_id":None, "detail":payload}

    def record_order_update(self, day: date, update: dict[str, Any]) -> None:
        """Annotate a live order intent without bypassing reconciliation.

        Broker fill/progress updates are stored in the intent payload only:
        the internal status must stay active/pending until broker books
        reconciliation confirms the position or exit.  Terminal reject-type
        updates are recorded directly, but a late update can never overwrite
        a reconciled ``FILLED`` intent.  Matching is by broker order or
        correlation id across sessions because next-day updates can refer to
        a position/exit carried from a prior session; ``day`` is accepted for
        API compatibility only.
        """
        data = update.get("Data") if isinstance(update, dict) else None
        if not isinstance(data, dict):
            return
        order_id = str(data.get("orderNo") or data.get("OrderNo") or
                       data.get("orderId") or data.get("OrderId") or "")
        status = str(data.get("status") or data.get("Status") or
                     data.get("orderStatus") or data.get("OrderStatus") or "").upper()
        if not order_id or not status:
            return
        correlation_id = str(data.get("correlationId") or
                             data.get("CorrelationId") or "")
        predicate = ("(broker_order_id=:order_id OR "
                     "(:correlation_id <> '' AND correlation_id=:correlation_id))")
        params = {"status": status, "order_id": order_id,
                  "correlation_id": correlation_id,
                  "detail": json.dumps({"order_update": data})}
        with self.engine.begin() as conn:
            if status in {"REJECTED", "CANCELLED", "EXPIRED"}:
                conn.execute(text(
                    "UPDATE dhan_desk_v2.order_intents SET status=CASE "
                    "WHEN status='FILLED' THEN status "
                    "WHEN intent_type='EXIT' AND payload->>'reason'='EOD' THEN status "
                    "WHEN intent_type='EXIT' THEN 'EXIT_FAILED' "
                    "ELSE :status END, "
                    "broker_order_id=COALESCE(broker_order_id,:order_id), "
                    "payload=payload || CAST(:detail AS jsonb), updated_at=now() "
                    "WHERE " + predicate), params)
            else:
                # Keep the internal active status untouched for acknowledged,
                # working, partial or fill updates until reconciliation proves
                # the resulting position/exit from the broker books.
                conn.execute(text(
                    "UPDATE dhan_desk_v2.order_intents SET "
                    "broker_order_id=COALESCE(broker_order_id,:order_id), "
                    "payload=payload || CAST(:detail AS jsonb), updated_at=now() "
                    "WHERE " + predicate), params)

    @staticmethod
    def _insert_fill(conn, *, fill_id: str, intent_id: str, session_date: date,
                     symbol: str, intent_type: str, position_id: str | None,
                     side: str | None, quantity: int | None, price,
                     realized_pnl, payload: dict, overwrite: bool = False) -> None:
        conflict = (
            "ON CONFLICT (fill_id) DO UPDATE SET intent_id=EXCLUDED.intent_id, "
            "session_date=EXCLUDED.session_date, symbol=EXCLUDED.symbol, "
            "intent_type=EXCLUDED.intent_type, position_id=EXCLUDED.position_id, "
            "side=EXCLUDED.side, quantity=EXCLUDED.quantity, price=EXCLUDED.price, "
            "realized_pnl=EXCLUDED.realized_pnl, payload=EXCLUDED.payload"
            if overwrite else "ON CONFLICT (fill_id) DO NOTHING")
        conn.execute(text(
            "INSERT INTO dhan_desk_v2.fills "
            "(fill_id,intent_id,session_date,symbol,intent_type,position_id,side,"
            "quantity,price,realized_pnl,payload) VALUES "
            "(:fill_id,:intent_id,:session_date,:symbol,:intent_type,:position_id,"
            ":side,:quantity,:price,:realized_pnl,CAST(:payload AS jsonb)) " + conflict),
            {"fill_id": fill_id, "intent_id": intent_id,
             "session_date": session_date, "symbol": symbol,
             "intent_type": intent_type, "position_id": position_id,
             "side": side, "quantity": quantity,
             "price": _decimal_or_none(price),
             "realized_pnl": _decimal_or_none(realized_pnl),
             "payload": json.dumps(payload)})

    @staticmethod
    def _daily_summary_rows(conn) -> list[dict[str, Any]]:
        rows = conn.execute(text(
            "WITH fill_days AS ("
            "  SELECT session_date AS day, COALESCE(SUM(realized_pnl),0) AS realized, "
            "         COUNT(*) AS exit_fills "
            "  FROM dhan_desk_v2.fills WHERE intent_type='EXIT' AND realized_pnl IS NOT NULL "
            "  GROUP BY session_date), "
            "closed_days AS ("
            "  SELECT session_date AS day, COUNT(*) AS closed_trades, "
            "         COUNT(*) FILTER (WHERE realized_pnl > 0) AS wins, "
            "         COUNT(*) FILTER (WHERE realized_pnl < 0) AS losses "
            "  FROM dhan_desk_v2.closed_positions GROUP BY session_date), "
            "days AS (SELECT day FROM fill_days UNION SELECT day FROM closed_days) "
            "SELECT d.day, COALESCE(f.realized,0), COALESCE(f.exit_fills,0), "
            "       COALESCE(c.closed_trades,0), COALESCE(c.wins,0), COALESCE(c.losses,0) "
            "FROM days d LEFT JOIN fill_days f ON f.day=d.day "
            "LEFT JOIN closed_days c ON c.day=d.day ORDER BY d.day ASC")).all()
        summary: list[dict[str, Any]] = []
        for day, realized, exit_fills, closed_trades, wins, losses in rows:
            if isinstance(day, str):
                day = date.fromisoformat(day)
            summary.append({
                "day": day,
                "realized": _decimal_or_none(realized) or Decimal("0"),
                "exit_fills": int(exit_fills or 0),
                "closed_trades": int(closed_trades or 0),
                "wins": int(wins or 0),
                "losses": int(losses or 0)})
        return summary

    def _refresh_equity_snapshot(self, conn, day: date) -> None:
        if isinstance(day, str):
            day = date.fromisoformat(day)
        rows = self._daily_summary_rows(conn)
        cumulative = Decimal("0")
        target = None
        for row in rows:
            cumulative += row["realized"]
            if row["day"] == day:
                target = {**row, "cumulative": cumulative}
        if target is None:
            cumulative_to_day = sum((row["realized"] for row in rows
                                     if row["day"] <= day), Decimal("0"))
            target = {"day": day, "realized": Decimal("0"), "cumulative": cumulative_to_day,
                      "closed_trades": 0, "wins": 0, "losses": 0}
        open_positions = int(conn.execute(
            text("SELECT COUNT(*) FROM dhan_desk_v2.positions")).scalar() or 0)
        snapshot = json.dumps({"session_date": day.isoformat(),
                               "open_positions": open_positions,
                               "closed_trades": target["closed_trades"]})
        conn.execute(text(
            "INSERT INTO dhan_desk_v2.equity_snapshots "
            "(session_date,realized_pnl,cumulative_realized_pnl,closed_trades,"
            "winning_trades,losing_trades,snapshot,updated_at) "
            "VALUES (:day,:realized,:cumulative,:closed,:wins,:losses,"
            "CAST(:snapshot AS jsonb),now()) "
            "ON CONFLICT (session_date) DO UPDATE SET "
            "realized_pnl=EXCLUDED.realized_pnl, "
            "cumulative_realized_pnl=EXCLUDED.cumulative_realized_pnl, "
            "closed_trades=EXCLUDED.closed_trades, winning_trades=EXCLUDED.winning_trades, "
            "losing_trades=EXCLUDED.losing_trades, snapshot=EXCLUDED.snapshot, updated_at=now()"),
            {"day": day, "realized": target["realized"],
             "cumulative": target["cumulative"],
             "closed": target["closed_trades"], "wins": target["wins"],
             "losses": target["losses"], "snapshot": snapshot})

    def _archive_position(self, conn, *, position_id: str, payload: dict,
                          session_date: date, symbol: str, opened_at,
                          exit_price=None, exit_reason: str | None = None,
                          exit_intent_id: str | None = None) -> None:
        direction = str(payload.get("direction") or "LONG")
        entry_quantity = int(payload.get("entry_quantity") or payload.get("quantity") or 0)
        totals = conn.execute(text(
            "SELECT COUNT(*) AS total_fills, "
            "       COUNT(*) FILTER (WHERE realized_pnl IS NULL) AS unknown_pnl, "
            "       COALESCE(SUM(realized_pnl),0) AS total_pnl "
            "FROM dhan_desk_v2.fills WHERE position_id=:position_id AND intent_type='EXIT'"),
            {"position_id": position_id}).mappings().first()
        realized = None
        if totals and int(totals["total_fills"] or 0) > 0 and int(totals["unknown_pnl"] or 0) == 0:
            realized = _decimal_or_none(totals["total_pnl"])
            if realized is not None:
                realized = realized.quantize(Decimal("0.01"))
        exit_value = _decimal_or_none(exit_price)
        if exit_value is not None and exit_value <= 0:
            exit_value = None
        conn.execute(text(
            "INSERT INTO dhan_desk_v2.closed_positions "
            "(position_id,session_date,symbol,direction,quantity,entry_payload,"
            "exit_price,exit_reason,exit_intent_id,realized_pnl,opened_at,closed_at) "
            "VALUES (:position_id,:session_date,:symbol,:direction,:quantity,"
            "CAST(:entry_payload AS jsonb),:exit_price,:exit_reason,:exit_intent_id,"
            ":realized_pnl,:opened_at,now()) "
            "ON CONFLICT (position_id) DO UPDATE SET "
            "session_date=EXCLUDED.session_date, symbol=EXCLUDED.symbol, "
            "direction=EXCLUDED.direction, quantity=EXCLUDED.quantity, "
            "entry_payload=EXCLUDED.entry_payload, exit_price=EXCLUDED.exit_price, "
            "exit_reason=EXCLUDED.exit_reason, exit_intent_id=EXCLUDED.exit_intent_id, "
            "realized_pnl=EXCLUDED.realized_pnl, opened_at=EXCLUDED.opened_at, "
            "closed_at=now()"),
            {"position_id": position_id, "session_date": session_date,
             "symbol": symbol, "direction": direction, "quantity": entry_quantity,
             "entry_payload": json.dumps(payload), "exit_price": exit_value,
             "exit_reason": exit_reason, "exit_intent_id": exit_intent_id,
             "realized_pnl": realized, "opened_at": opened_at})
        conn.execute(text("DELETE FROM dhan_desk_v2.positions WHERE position_id=:position_id"),
                     {"position_id": position_id})
        conn.execute(text(
            "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
            "VALUES (:day,'POSITION_CLOSED',CAST(:detail AS jsonb))"),
            {"day": session_date, "detail": json.dumps({
                "position_id": position_id, "symbol": symbol, "direction": direction,
                "quantity": entry_quantity, "exit_price": _number(exit_value, 4),
                "realized_pnl": _number(realized, 2), "reason": exit_reason,
                "intent_id": exit_intent_id})})
        self._refresh_equity_snapshot(conn, session_date)

    def close_position(self, position_id: str) -> None:
        """Archive an open position even when no terminal exit price is known."""
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT payload,session_date,symbol,opened_at FROM dhan_desk_v2.positions "
                "WHERE position_id=:position_id FOR UPDATE"),
                {"position_id": position_id}).first()
            if row is None:
                return
            payload = dict(row[0] or {})
            session_date = row[1]
            if isinstance(session_date, str):
                session_date = date.fromisoformat(session_date)
            symbol = str(row[2] or payload.get("symbol") or "")
            quantity = int(payload.get("quantity") or 0)
            self._insert_fill(
                conn, fill_id=f"{position_id}:EXIT:LEGACY", intent_id="LEGACY",
                session_date=session_date, symbol=symbol, intent_type="EXIT",
                position_id=position_id, side=payload.get("direction"),
                quantity=quantity, price=None, realized_pnl=None,
                payload={"reason": "LEGACY_CLOSE", "quantity": quantity})
            self._archive_position(
                conn, position_id=position_id, payload=payload,
                session_date=session_date, symbol=symbol, opened_at=row[3],
                exit_price=None, exit_reason="LEGACY_CLOSE", exit_intent_id=None)

    def settle_position_exit(self, *, position_id: str, intent_id: str,
                             exit_price=None, exit_reason: str | None = None,
                             terminal: bool = True,
                             remaining_quantity: int = 0) -> dict[str, Any] | None:
        """Record one broker-reconciled exit transition and update open risk."""
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT payload,session_date,symbol,opened_at FROM dhan_desk_v2.positions "
                "WHERE position_id=:position_id FOR UPDATE"),
                {"position_id": position_id}).first()
            if row is None:
                return None
            payload = dict(row[0] or {})
            session_date = row[1]
            if isinstance(session_date, str):
                session_date = date.fromisoformat(session_date)
            symbol = str(row[2] or payload.get("symbol") or "")
            old_quantity = int(payload.get("quantity") or 0)
            if old_quantity <= 0:
                return None
            remaining = 0 if terminal else max(0, min(old_quantity, int(remaining_quantity or 0)))
            # A non-terminal ("partial") exit must leave a positive open
            # quantity; callers must use terminal=True for a full exit.
            if not terminal and (remaining <= 0 or remaining >= old_quantity):
                return None
            exit_quantity = old_quantity - remaining
            if exit_quantity <= 0:
                return None
            exit_value = _decimal_or_none(exit_price)
            if exit_value is not None and exit_value <= 0:
                exit_value = None
            direction = str(payload.get("direction") or "LONG")
            pnl = realized_pnl_for_exit(
                direction=direction, average_fill=payload.get("average_fill"),
                exit_price=exit_value, quantity=exit_quantity)
            fill_id = f"{intent_id}:EXIT:{old_quantity}->{remaining}"
            self._insert_fill(
                conn, fill_id=fill_id, intent_id=intent_id,
                session_date=session_date, symbol=symbol, intent_type="EXIT",
                position_id=position_id, side=direction, quantity=exit_quantity,
                price=exit_value, realized_pnl=pnl,
                payload={"intent_id": intent_id, "position_id": position_id,
                         "symbol": symbol, "direction": direction,
                         "quantity": exit_quantity, "old_quantity": old_quantity,
                         "remaining_quantity": remaining,
                         "price": _number(exit_value, 4),
                         "average_fill": payload.get("average_fill"),
                         "realized_pnl": _number(pnl, 2),
                         "reason": exit_reason, "terminal": bool(terminal)})
            if terminal:
                self._archive_position(
                    conn, position_id=position_id, payload=payload,
                    session_date=session_date, symbol=symbol, opened_at=row[3],
                    exit_price=exit_value, exit_reason=exit_reason,
                    exit_intent_id=intent_id)
                if exit_reason == "EOD":
                    # Archive and terminal intent state must commit together.
                    # A crash between those writes must not leave an orphaned
                    # recovery intent after its open position has disappeared.
                    conn.execute(text(
                        "UPDATE dhan_desk_v2.order_intents SET status='FILLED', "
                        "payload=payload || CAST(:detail AS jsonb),updated_at=now() "
                        "WHERE intent_id=:id AND intent_type='EXIT' "
                        "AND payload->>'reason'='EOD'"),
                        {"id":intent_id,"detail":json.dumps({"reconciled":True})})
            else:
                new_payload = dict(payload)
                new_payload.setdefault("entry_quantity", old_quantity)
                new_payload["quantity"] = remaining
                conn.execute(text(
                    "UPDATE dhan_desk_v2.positions SET payload=CAST(:payload AS jsonb), "
                    "updated_at=now() WHERE position_id=:position_id"),
                    {"position_id": position_id, "payload": json.dumps(new_payload)})
                conn.execute(text(
                    "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                    "VALUES (:day,'POSITION_PARTIAL_EXIT',CAST(:detail AS jsonb))"),
                    {"day": session_date, "detail": json.dumps({
                        "position_id": position_id, "symbol": symbol,
                        "direction": direction, "exit_quantity": exit_quantity,
                        "remaining_quantity": remaining, "exit_price": _number(exit_value, 4),
                        "realized_pnl": _number(pnl, 2), "reason": exit_reason,
                        "intent_id": intent_id})})
                self._refresh_equity_snapshot(conn, session_date)
            return {"position_id": position_id, "intent_id": intent_id,
                    "fill_id": fill_id, "exit_quantity": exit_quantity,
                    "remaining_quantity": remaining,
                    "exit_price": _number(exit_value, 4),
                    "realized_pnl": _number(pnl, 2),
                    "terminal": bool(terminal)}

    def update_position_quantity(self, position_id: str, quantity: int) -> None:
        if quantity <= 0:
            self.close_position(position_id)
            return
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT payload FROM dhan_desk_v2.positions WHERE position_id=:position_id "
                "FOR UPDATE"), {"position_id": position_id}).first()
            if row is None:
                return
            payload = dict(row[0] or {})
            payload.setdefault("entry_quantity", int(payload.get("quantity") or 0))
            payload["quantity"] = int(quantity)
            conn.execute(text(
                "UPDATE dhan_desk_v2.positions SET payload=CAST(:payload AS jsonb), "
                "updated_at=now() WHERE position_id=:position_id"),
                {"position_id": position_id, "payload": json.dumps(payload)})

    def update_position_state(self, position_id: str, stop_price,
                              favorable_extreme, trail_stage: int,
                              entry_bar_index: int | None = None,
                              last_processed_candle: str | None = None,
                              entry_at: str | None = None) -> None:
        """Persist the synthetic protective stop and candle-trail state atomically."""
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT payload FROM dhan_desk_v2.positions WHERE position_id=:position_id FOR UPDATE"),
                {"position_id": position_id}).first()
            if row is None:
                return
            payload = dict(row[0] or {})
            payload["stop_price"] = None if stop_price is None else str(stop_price)
            payload["favorable_extreme"] = (None if favorable_extreme is None
                                               else str(favorable_extreme))
            payload["trail_stage"] = int(trail_stage)
            if entry_bar_index is not None:
                payload["entry_bar_index"] = int(entry_bar_index)
            if last_processed_candle is not None:
                payload["last_processed_candle"] = str(last_processed_candle)
            if entry_at is not None:
                payload["entry_at"] = str(entry_at)
            conn.execute(text(
                "UPDATE dhan_desk_v2.positions SET payload=CAST(:payload AS jsonb), "
                "updated_at=now() WHERE position_id=:position_id"),
                {"position_id": position_id, "payload": json.dumps(payload)})

    def open_positions(self, day: date | None = None):
        from dhan_desk_v2.runtime import Position
        query = "SELECT position_id,session_date,payload FROM dhan_desk_v2.positions"
        params: dict[str, Any] = {}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).all()
        positions = []
        for position_id, session_date, payload in rows:
            p = payload
            if isinstance(session_date, str):
                session_date = date.fromisoformat(session_date)
            positions.append(Position(position_id=position_id, session_date=session_date,
                symbol=p["symbol"], security_id=p["security_id"], direction=p["direction"],
                quantity=int(p["quantity"]),
                average_fill=Decimal(str(p["average_fill"])),
                opening_high=Decimal(str(p["opening_high"])),
                opening_low=Decimal(str(p["opening_low"])),
                stop_price=None if p.get("stop_price") is None else Decimal(str(p["stop_price"])),
                favorable_extreme=(None if p.get("favorable_extreme") is None
                                   else Decimal(str(p["favorable_extreme"]))),
                trail_stage=int(p.get("trail_stage") or 0),
                target_price=(None if p.get("target_price") is None
                              else Decimal(str(p["target_price"]))),
                initial_stop_price=(None if p.get("initial_stop_price") is None
                                    else Decimal(str(p["initial_stop_price"]))),
                risk_settings=dict(p.get("risk_settings") or {}),
                entry_bar_index=(None if p.get("entry_bar_index") is None
                                 else int(p["entry_bar_index"])),
                entry_at=p.get("entry_at"),
                last_processed_candle=p.get("last_processed_candle")))
        return positions

    def list_positions(self, day: date | None = None) -> list[dict[str, Any]]:
        query = ("SELECT position_id, session_date, symbol, payload, opened_at, updated_at "
                 "FROM dhan_desk_v2.positions")
        params: dict[str, Any] = {}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        query += " ORDER BY opened_at ASC, symbol ASC"
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        output = []
        for row in rows:
            payload = dict(row["payload"] or {})
            output.append({
                "position_id": row["position_id"],
                "session_date": _iso(row["session_date"]),
                "symbol": row["symbol"] or payload.get("symbol"),
                "symbol_name": payload.get("symbol"),
                "security_id": str(payload.get("security_id") or ""),
                "direction": payload.get("direction"),
                "quantity": int(payload.get("quantity") or 0),
                "entry_quantity": int(payload.get("entry_quantity") or payload.get("quantity") or 0),
                "average_fill": _number(payload.get("average_fill"), None),
                **{key + "_exact": _price_str(payload.get(key)) for key in (
                    "average_fill", "opening_high", "opening_low", "stop_price",
                    "initial_stop_price", "favorable_extreme", "target_price")},
                "opening_high": _number(payload.get("opening_high"), None),
                "opening_low": _number(payload.get("opening_low"), None),
                "stop_price": (_number(payload.get("stop_price"), None)
                               if payload.get("stop_price") is not None else None),
                "initial_stop_price": (_number(payload.get("initial_stop_price"), None)
                                       if payload.get("initial_stop_price") is not None else None),
                "favorable_extreme": (_number(payload.get("favorable_extreme"), None)
                                      if payload.get("favorable_extreme") is not None else None),
                "trail_stage": int(payload.get("trail_stage") or 0),
                "target_price": (_number(payload.get("target_price"), None)
                                 if payload.get("target_price") is not None else None),
                "risk_settings": dict(payload.get("risk_settings") or {}),
                "intent_id": payload.get("intent_id"),
                "entry_at": payload.get("entry_at"),
                "last_processed_candle": payload.get("last_processed_candle"),
                "opened_at": _iso(row["opened_at"]),
                "updated_at": _iso(row["updated_at"])})
        return output

    def confirm_position(self, intent_id: str, position) -> None:
        payload = {"intent_id": intent_id, "symbol": position.symbol,
                   "security_id": position.security_id, "direction": position.direction,
                   "quantity": position.quantity,
                   "entry_quantity": position.quantity,
                   "average_fill": str(position.average_fill),
                   "opening_high": str(position.opening_high),
                   "opening_low": str(position.opening_low),
                   "stop_price": None if position.stop_price is None else str(position.stop_price),
                   "initial_stop_price": (None if position.initial_stop_price is None
                                          else str(position.initial_stop_price)),
                   "favorable_extreme": (None if position.favorable_extreme is None
                                         else str(position.favorable_extreme)),
                   "trail_stage": int(position.trail_stage),
                   "target_price": (None if position.target_price is None
                                    else str(position.target_price)),
                   "risk_settings": dict(position.risk_settings or {}),
                   "entry_bar_index": position.entry_bar_index,
                   "entry_at": position.entry_at,
                   "last_processed_candle": position.last_processed_candle}
        with self.engine.begin() as conn:
            existing = conn.execute(text(
                "SELECT position_id FROM dhan_desk_v2.positions WHERE position_id=:position_id"),
                {"position_id": position.position_id}).first()
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.positions (position_id,session_date,symbol,payload) "
                "VALUES (:position_id,:day,:symbol,CAST(:payload AS jsonb)) "
                "ON CONFLICT (position_id) DO UPDATE SET payload=EXCLUDED.payload, "
                "updated_at=now()"),
                {"position_id": position.position_id, "day": position.session_date,
                 "symbol": position.symbol, "payload": json.dumps(payload)})
            self._insert_fill(
                conn, fill_id=f"{intent_id}:ENTRY", intent_id=intent_id,
                session_date=position.session_date, symbol=position.symbol,
                intent_type="ENTRY", position_id=position.position_id,
                side=position.direction, quantity=int(position.quantity),
                price=position.average_fill, realized_pnl=None,
                payload={"intent_id": intent_id, "position_id": position.position_id,
                         "symbol": position.symbol, "direction": position.direction,
                         "quantity": int(position.quantity),
                         "average_fill": str(position.average_fill)},
                overwrite=True)
            conn.execute(text(
                "UPDATE dhan_desk_v2.order_intents SET status='FILLED',updated_at=now() "
                "WHERE intent_id=:intent_id"), {"intent_id": intent_id})
            if existing is None:
                conn.execute(text(
                    "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                    "VALUES (:day,'POSITION_OPENED',CAST(:detail AS jsonb))"),
                    {"day": position.session_date, "detail": json.dumps({
                        "position_id": position.position_id, "symbol": position.symbol,
                        "direction": position.direction, "quantity": position.quantity,
                        "average_fill": str(position.average_fill),
                        "intent_id": intent_id})})
            self._refresh_equity_snapshot(conn, position.session_date)

    @staticmethod
    def _order_dict(row) -> dict[str, Any]:
        payload = dict(row["payload"] or {}) if isinstance(row["payload"], dict) else {}
        failed_gates = payload.get("failed_gates")
        return {
            "intent_id": row["intent_id"],
            "session_date": _iso(row["session_date"]),
            "symbol": row["symbol"],
            "direction": row["direction"],
            "intent_type": row["intent_type"],
            "quantity": int(row["quantity"]) if row["quantity"] is not None else None,
            "status": row["status"],
            "position_id": row["position_id"],
            "correlation_id": row["correlation_id"],
            "security_id": row["security_id"],
            "broker_order_id": row["broker_order_id"],
            "reason": payload.get("reason"),
            "failed_gates": list(failed_gates) if isinstance(failed_gates, list) else [],
            "reconciled": bool(payload.get("reconciled")) if "reconciled" in payload else None,
            "manual_action_required": (bool(payload.get("manual_action_required"))
                                       if "manual_action_required" in payload else None),
            "detail": payload,
            "created_at": _iso(row["created_at"]),
            "updated_at": _iso(row["updated_at"])}

    _ORDER_SELECT = (
        "SELECT intent_id, session_date, symbol, direction, intent_type, quantity, "
        "status, position_id, correlation_id, security_id, broker_order_id, "
        "payload, created_at, updated_at FROM dhan_desk_v2.order_intents")

    def recent_orders(self, day: date | None = None, limit: int = 100) -> list[dict[str, Any]]:
        limit = max(1, min(500, int(limit)))
        query = self._ORDER_SELECT
        params: dict[str, Any] = {"limit": limit}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        query += " ORDER BY updated_at DESC, created_at DESC LIMIT :limit"
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        return [self._order_dict(row) for row in rows]

    def position_exit_intent(self, position_id: str) -> dict[str, Any] | None:
        with self.engine.connect() as conn:
            row = conn.execute(text(
                self._ORDER_SELECT +
                " WHERE intent_type='EXIT' AND position_id=:position_id "
                "ORDER BY updated_at DESC, created_at DESC LIMIT 1"),
                {"position_id": position_id}).mappings().first()
        return self._order_dict(row) if row else None

    def recent_trades(self, day: date | None = None, limit: int = 100) -> list[dict[str, Any]]:
        limit = max(1, min(500, int(limit)))
        query = ("SELECT position_id, session_date, symbol, direction, quantity, entry_payload, "
                 "exit_price, exit_reason, exit_intent_id, realized_pnl, opened_at, closed_at "
                 "FROM dhan_desk_v2.closed_positions")
        params: dict[str, Any] = {"limit": limit}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        query += " ORDER BY closed_at DESC LIMIT :limit"
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        trades = []
        for row in rows:
            entry = dict(row["entry_payload"] or {})
            trades.append({
                "position_id": row["position_id"],
                "session_date": _iso(row["session_date"]),
                "symbol": row["symbol"],
                "direction": row["direction"],
                "quantity": int(row["quantity"] or 0),
                "entry_price": _number(entry.get("average_fill"), None),
                "entry_price_exact": _price_str(entry.get("average_fill")),
                "exit_price_exact": _price_str(row["exit_price"]),
                "stop_price_exact": _price_str(entry.get("stop_price")),
                "opening_high_exact": _price_str(entry.get("opening_high")),
                "opening_low_exact": _price_str(entry.get("opening_low")),
                "opening_high": _number(entry.get("opening_high"), None),
                "opening_low": _number(entry.get("opening_low"), None),
                "stop_price": (_number(entry.get("stop_price"), None)
                               if entry.get("stop_price") is not None else None),
                "exit_price": _number(row["exit_price"], None),
                "exit_reason": row["exit_reason"],
                "exit_intent_id": row["exit_intent_id"],
                "realized_pnl": _number(row["realized_pnl"], 2),
                "opened_at": _iso(row["opened_at"]),
                "closed_at": _iso(row["closed_at"])})
        return trades

    def recent_fills(self, day: date | None = None, limit: int = 200) -> list[dict[str, Any]]:
        limit = max(1, min(1000, int(limit)))
        query = ("SELECT fill_id, intent_id, session_date, symbol, intent_type, position_id, "
                 "side, quantity, price, realized_pnl, payload, created_at "
                 "FROM dhan_desk_v2.fills")
        params: dict[str, Any] = {"limit": limit}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        query += " ORDER BY created_at DESC, fill_id DESC LIMIT :limit"
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        fills = []
        for row in rows:
            fills.append({
                "fill_id": row["fill_id"],
                "intent_id": row["intent_id"],
                "session_date": _iso(row["session_date"]),
                "symbol": row["symbol"],
                "intent_type": row["intent_type"],
                "position_id": row["position_id"],
                "side": row["side"],
                "quantity": int(row["quantity"]) if row["quantity"] is not None else None,
                "price": _number(row["price"], None),
                "price_exact": _price_str(row["price"]),
                "realized_pnl": _number(row["realized_pnl"], 2),
                "detail": dict(row["payload"] or {}),
                "created_at": _iso(row["created_at"])})
        return fills

    def latest_ticks(self, day: date) -> dict[str, dict[str, Any]]:
        with self.engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT symbol, security_id, price, exchange_at, received_at, feed_generation "
                "FROM dhan_desk_v2.latest_ticks WHERE session_date=:day"),
                {"day": day}).mappings().all()
        return {row["symbol"]: {
            "security_id": row["security_id"],
            "price": _number(row["price"], None),
            "price_exact": _price_str(row["price"]),
            "exchange_at": _iso(row["exchange_at"]),
            "received_at": _iso(row["received_at"]),
            "feed_generation": row["feed_generation"]} for row in rows}

    def recent_events(self, day: date | None = None, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(200, int(limit)))
        query = ("SELECT id, session_date, event_type, detail, created_at "
                 "FROM dhan_desk_v2.events")
        params: dict[str, Any] = {"limit": limit}
        if day is not None:
            query += " WHERE session_date=:day"
            params["day"] = day
        query += " ORDER BY created_at DESC, id DESC LIMIT :limit"
        with self.engine.connect() as conn:
            rows = conn.execute(text(query), params).mappings().all()
        return [{"id": row["id"], "session_date": _iso(row["session_date"]),
                 "event_type": row["event_type"],
                 "detail": dict(row["detail"] or {}) if isinstance(row["detail"], dict)
                 else row["detail"],
                 "created_at": _iso(row["created_at"])} for row in rows]

    def record_event(self, day: date, event_type: str, detail: dict[str, Any]) -> None:
        with self.engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) "
                "VALUES (:day,:event_type,CAST(:detail AS jsonb))"),
                {"day": day, "event_type": event_type, "detail": json.dumps(detail)})

    def metrics_for_day(self, day: date) -> dict[str, Any]:
        with self.engine.connect() as conn:
            realized = conn.execute(text(
                "SELECT COALESCE(SUM(realized_pnl),0) FROM dhan_desk_v2.fills "
                "WHERE intent_type='EXIT' AND session_date=:day"), {"day": day}).scalar()
            cumulative = conn.execute(text(
                "SELECT COALESCE(SUM(realized_pnl),0) FROM dhan_desk_v2.fills "
                "WHERE intent_type='EXIT' AND session_date<=:day"), {"day": day}).scalar()
            unknown = conn.execute(text(
                "SELECT COUNT(*) FROM dhan_desk_v2.fills "
                "WHERE intent_type='EXIT' AND session_date=:day AND realized_pnl IS NULL"),
                {"day": day}).scalar()
            closed = conn.execute(text(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE realized_pnl > 0), "
                "COUNT(*) FILTER (WHERE realized_pnl < 0) "
                "FROM dhan_desk_v2.closed_positions WHERE session_date=:day"),
                {"day": day}).first()
        return {"realized_pnl": _number(realized, 2) or 0.0,
                "cumulative_realized_pnl": _number(cumulative, 2) or 0.0,
                "closed_trades": int(closed[0] or 0) if closed else 0,
                "winning_trades": int(closed[1] or 0) if closed else 0,
                "losing_trades": int(closed[2] or 0) if closed else 0,
                "unknown_pnl_exits": int(unknown or 0)}

    def _history_rows(self, limit: int) -> list[dict[str, Any]]:
        with self.engine.connect() as conn:
            raw = self._daily_summary_rows(conn)
        cumulative = Decimal("0")
        rows = []
        for row in raw:
            cumulative += row["realized"]
            rows.append({
                "session_date": row["day"].isoformat(),
                "realized_pnl": _number(row["realized"], 2) or 0.0,
                "cumulative_realized_pnl": _number(cumulative, 2) or 0.0,
                "exit_fills": row["exit_fills"],
                "closed_trades": row["closed_trades"],
                "winning_trades": row["wins"],
                "losing_trades": row["losses"]})
        limit = max(1, min(500, int(limit)))
        return rows[-limit:]

    def daily_history(self, limit: int = 30) -> list[dict[str, Any]]:
        return list(reversed(self._history_rows(limit)))

    def equity_curve(self, limit: int = 90) -> list[dict[str, Any]]:
        return self._history_rows(limit)

