"""New PostgreSQL ledger namespace for Dhan Desk V2."""
from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine, text

IST = ZoneInfo("Asia/Kolkata")
ACTIVE_ORDER_STATUSES = ("RESERVED", "SUBMITTING", "SUBMISSION_UNKNOWN",
                         "ACKNOWLEDGED", "PARTIAL", "EXIT_PARTIAL")



def realized_pnl_for_exit(*, direction: str, average_fill, exit_price,
                          quantity: int) -> Decimal | None:
    """Return realized P&L only when the broker supplied valid fill prices."""
    if direction not in {"LONG", "SHORT"}:
        return None
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        return None
    try:
        entry = Decimal(str(average_fill))
        exit_value = Decimal(str(exit_price))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if (not entry.is_finite() or not exit_value.is_finite()
            or entry <= 0 or exit_value <= 0):
        return None
    delta = exit_value - entry if direction == "LONG" else entry - exit_value
    return delta * quantity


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
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.order_intents (intent_id TEXT PRIMARY KEY, session_date DATE NOT NULL, symbol TEXT NOT NULL, direction TEXT NOT NULL, payload JSONB NOT NULL, status TEXT NOT NULL, intent_type TEXT NOT NULL DEFAULT 'ENTRY', position_id TEXT, correlation_id TEXT, security_id TEXT, quantity INTEGER, broker_order_id TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS intent_type TEXT NOT NULL DEFAULT 'ENTRY'",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS position_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS correlation_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS security_id TEXT",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS quantity INTEGER",
            "ALTER TABLE dhan_desk_v2.order_intents ADD COLUMN IF NOT EXISTS broker_order_id TEXT",
            "CREATE UNIQUE INDEX IF NOT EXISTS dhan_desk_v2_one_entry_per_symbol ON dhan_desk_v2.order_intents(session_date,symbol) WHERE intent_type='ENTRY'",
            "CREATE UNIQUE INDEX IF NOT EXISTS dhan_desk_v2_one_exit_per_position ON dhan_desk_v2.order_intents(position_id) WHERE intent_type='EXIT'",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.fills (fill_id TEXT PRIMARY KEY, intent_id TEXT NOT NULL, payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS dhan_desk_v2.positions (position_id TEXT PRIMARY KEY, session_date DATE NOT NULL, symbol TEXT NOT NULL, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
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
            live=conn.execute(text("SELECT live_switch FROM dhan_desk_v2.control WHERE id=1 FOR UPDATE")).scalar_one()
            if live:
                raise ValueError("Turn the Dhan live switch OFF before changing the stock list")
            conn.execute(text("SELECT session_date FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if self._has_order_activity(conn,day):
                raise ValueError("The stock list cannot change after order activity or a position exists")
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
            "SELECT EXISTS(SELECT 1 FROM dhan_desk_v2.order_intents WHERE session_date=:day) "
            "OR EXISTS(SELECT 1 FROM dhan_desk_v2.positions) "
            "OR EXISTS(SELECT 1 FROM dhan_desk_v2.order_intents "
            f"WHERE status IN ({placeholders}))"),
            {"day": day, **active_params}).scalar())

    @staticmethod
    def _assert_selection_change_allowed(conn,day:date) -> None:
        live=conn.execute(text("SELECT live_switch FROM dhan_desk_v2.control WHERE id=1 FOR UPDATE")).scalar_one()
        if live:
            raise ValueError("Turn the Dhan live switch OFF before changing the stock list")

    def unlock_selection(self,day:date) -> bool:
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn,day)
            row=conn.execute(text("SELECT locked FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if row is None or not row[0]:
                return False
            if self._has_order_activity(conn,day):
                raise ValueError("The stock list cannot change after order activity or a position exists")
            conn.execute(text("UPDATE dhan_desk_v2.sessions SET locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() WHERE session_date=:day"),{"day":day})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'SELECTION_UNLOCKED','{}'::jsonb)"),{"day":day})
            return True

    def reset_selection(self,day:date) -> bool:
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn,day)
            row=conn.execute(text("SELECT locked,selection FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),{"day":day}).first()
            if row is None or (not row[0] and row[1] is None):
                return False
            if self._has_order_activity(conn,day):
                raise ValueError("The stock list cannot change after order activity or a position exists")
            conn.execute(text("UPDATE dhan_desk_v2.sessions SET selection=NULL,selection_sha256=NULL,locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() WHERE session_date=:day"),{"day":day})
            conn.execute(text("INSERT INTO dhan_desk_v2.events (session_date,event_type,detail) VALUES (:day,'SELECTION_RESET','{}'::jsonb)"),{"day":day})
            return True

    def scheduled_reset_selection(self, day: date, reset_at: datetime) -> str:
        """Idempotently clear one session's active selection for maintenance."""
        with self.engine.begin() as conn:
            self._assert_selection_change_allowed(conn, day)
            marker = conn.execute(text(
                "SELECT outcome,reset_at,updated_at FROM dhan_desk_v2.session_resets "
                "WHERE session_date=:day FOR UPDATE"), {"day": day}).first()
            if marker is not None:
                marker_outcome, marker_reset_at, marker_updated_at = (
                    str(marker[0]), marker[1], marker[2])
                session = conn.execute(text(
                    "SELECT selection,locked,updated_at FROM dhan_desk_v2.sessions "
                    "WHERE session_date=:day"), {"day": day}).first()
                has_newer = bool(
                    session and (session[1] or session[0] is not None)
                    and session[2] and marker_updated_at
                    and session[2] > marker_updated_at)
                return existing_reset_outcome(marker_outcome, has_newer)
            # Check any pre-existing session row before inserting a
            # placeholder.  A placeholder created by this transaction has
            # updated_at=now(), which at the 07:00 fallback is later than
            # reset_at and must not be mistaken for a newer selection.
            session = conn.execute(text(
                "SELECT selection,locked,updated_at FROM dhan_desk_v2.sessions "
                "WHERE session_date=:day FOR UPDATE"), {"day": day}).first()
            has_newer = bool(
                session and (session[1] or session[0] is not None)
                and session[2] and session[2] > reset_at)
            if has_newer:
                outcome = "SKIPPED_NEWER_SELECTION"
            elif self._has_order_activity(conn, day):
                raise ValueError("Scheduled reset blocked by order activity or an open position")
            else:
                conn.execute(text(
                    "INSERT INTO dhan_desk_v2.sessions (session_date) VALUES (:day) "
                    "ON CONFLICT (session_date) DO NOTHING"), {"day": day})
                conn.execute(text(
                    "UPDATE dhan_desk_v2.sessions SET selection=NULL,selection_sha256=NULL,"
                    "locked=FALSE,mapping=NULL,mapping_sha256=NULL,mapped_at=NULL,updated_at=now() "
                    "WHERE session_date=:day"), {"day": day})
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

    def reserve_intent(self, record:dict) -> bool:
        with self.engine.begin() as conn:
            if record.get("intent_type","ENTRY")=="ENTRY":
                locked=conn.execute(text("SELECT locked FROM dhan_desk_v2.sessions WHERE session_date=:day FOR UPDATE"),
                                    {"day":date.fromisoformat(record["session_date"])}).scalar()
                if locked is not True:
                    return False
            result=conn.execute(text("INSERT INTO dhan_desk_v2.order_intents (intent_id,session_date,symbol,direction,payload,status,intent_type,position_id,correlation_id,security_id,quantity) VALUES (:intent_id,:session_date,:symbol,:direction,CAST(:payload AS jsonb),:status,:intent_type,:position_id,:correlation_id,:security_id,:quantity) ON CONFLICT (intent_id) DO UPDATE SET status='RESERVED',updated_at=now() WHERE dhan_desk_v2.order_intents.status='BLOCKED_BEFORE_SEND'"),
                {**record,"session_date":date.fromisoformat(record["session_date"]),
                 "payload":json.dumps(record)})
            return result.rowcount==1

    def update_intent(self, intent_id:str, status:str, detail:dict) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("UPDATE dhan_desk_v2.order_intents SET status=:status,payload=payload || CAST(:detail AS jsonb),broker_order_id=COALESCE(:broker_order_id,broker_order_id),updated_at=now() WHERE intent_id=:intent_id"),
                         {"intent_id":intent_id,"status":status,"detail":json.dumps(detail),
                          "broker_order_id":detail.get("broker_order_id")})

    def pending_intents(self, day:date) -> list[dict[str,Any]]:
        with self.engine.connect() as conn:
            rows=conn.execute(text("SELECT intent_id,session_date,symbol,direction,payload,status,intent_type,position_id,correlation_id,security_id,quantity,broker_order_id FROM dhan_desk_v2.order_intents WHERE session_date=:day AND status NOT IN ('FILLED','REJECTED','CANCELLED')"),{"day":day}).mappings().all()
        return [dict(row) for row in rows]

    def record_order_update(self, day: date, update: dict[str, Any]) -> None:
        data = update.get("Data") if isinstance(update, dict) else None
        if not isinstance(data, dict):
            return
        order_id = str(data.get("orderNo") or data.get("OrderNo") or
                       data.get("orderId") or data.get("OrderId") or "")
        status = str(data.get("status") or data.get("Status") or
                     data.get("orderStatus") or data.get("OrderStatus") or "").upper()
        if not order_id or not status:
            return
        with self.engine.begin() as conn:
            conn.execute(text("UPDATE dhan_desk_v2.order_intents SET status=CASE WHEN intent_type='EXIT' AND :status IN ('REJECTED','CANCELLED','EXPIRED') THEN 'EXIT_FAILED' ELSE :status END, broker_order_id=COALESCE(broker_order_id,:order_id), payload=payload || CAST(:detail AS jsonb), updated_at=now() WHERE session_date=:day AND (broker_order_id=:order_id OR correlation_id=:correlation_id)"),
                         {"day": day, "status": status, "order_id": order_id,
                          "correlation_id": str(data.get("correlationId") or
                                                data.get("CorrelationId") or ""),
                          "detail": json.dumps({"order_update": data})})

    def close_position(self, position_id:str) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("DELETE FROM dhan_desk_v2.positions WHERE position_id=:position_id"),{"position_id":position_id})

    def update_position_quantity(self, position_id: str, quantity: int) -> None:
        if quantity <= 0:
            self.close_position(position_id)
            return
        with self.engine.begin() as conn:
            conn.execute(text("UPDATE dhan_desk_v2.positions SET payload=jsonb_set(payload,'{quantity}',to_jsonb(:quantity::integer),true),updated_at=now() WHERE position_id=:position_id"),
                         {"position_id": position_id, "quantity": quantity})

    def open_positions(self, day:date):
        from dhan_desk_v2.runtime import Position
        with self.engine.connect() as conn:
            rows=conn.execute(text("SELECT position_id,payload FROM dhan_desk_v2.positions WHERE session_date=:day"),{"day":day}).all()
        positions=[]
        for position_id,payload in rows:
            p=payload
            positions.append(Position(position_id=position_id,session_date=day,symbol=p["symbol"],
                security_id=p["security_id"],direction=p["direction"],quantity=int(p["quantity"]),
                average_fill=__import__("decimal").Decimal(p["average_fill"]),
                opening_high=__import__("decimal").Decimal(p["opening_high"]),
                opening_low=__import__("decimal").Decimal(p["opening_low"]),
                stop_price=None if p.get("stop_price") is None else __import__("decimal").Decimal(p["stop_price"]),
                favorable_extreme=None if p.get("favorable_extreme") is None else __import__("decimal").Decimal(p["favorable_extreme"]),
                target_price=None if p.get("target_price") is None else __import__("decimal").Decimal(p["target_price"]),
                initial_stop_price=None if p.get("initial_stop_price", p.get("stop_price")) is None else
                    __import__("decimal").Decimal(p.get("initial_stop_price", p.get("stop_price")))))
        return positions

    def confirm_position(self, intent_id:str, position) -> None:
        payload={"intent_id":intent_id,"symbol":position.symbol,"security_id":position.security_id,
            "direction":position.direction,"quantity":position.quantity,"average_fill":str(position.average_fill),
            "opening_high":str(position.opening_high),"opening_low":str(position.opening_low),
            "stop_price":None if position.stop_price is None else str(position.stop_price),
            "initial_stop_price":None if position.initial_stop_price is None else str(position.initial_stop_price),
            "favorable_extreme":None if position.favorable_extreme is None else str(position.favorable_extreme),
            "target_price":None if position.target_price is None else str(position.target_price)}
        with self.engine.begin() as conn:
            conn.execute(text("INSERT INTO dhan_desk_v2.positions (position_id,session_date,symbol,payload) VALUES (:position_id,:day,:symbol,CAST(:payload AS jsonb)) ON CONFLICT (position_id) DO UPDATE SET payload=EXCLUDED.payload,updated_at=now()"),
                         {"position_id":position.position_id,"day":position.session_date,
                          "symbol":position.symbol,"payload":json.dumps(payload)})
            conn.execute(text("UPDATE dhan_desk_v2.order_intents SET status='FILLED',updated_at=now() WHERE intent_id=:intent_id"),
                         {"intent_id":intent_id})

    def update_position_state(self, position_id: str, stop_price, favorable_extreme) -> None:
        with self.engine.begin() as conn:
            conn.execute(text("UPDATE dhan_desk_v2.positions SET payload=jsonb_set(jsonb_set(payload,'{stop_price}',CAST(:stop AS jsonb),true),'{favorable_extreme}',CAST(:extreme AS jsonb),true),updated_at=now() WHERE position_id=:position_id"),
                         {"position_id": position_id,
                          "stop": json.dumps(None if stop_price is None else str(stop_price)),
                          "extreme": json.dumps(None if favorable_extreme is None else str(favorable_extreme))})

