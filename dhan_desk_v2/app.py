"""Standalone FastAPI entry point for the newly authored Dhan desk."""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, time as day_time, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

from dhan_desk_v2.auth import issue_session, valid_session
from dhan_desk_v2.dhan_api import DhanApi
from dhan_desk_v2.domain import DeskSettings, parse_selection_csv
from dhan_desk_v2.instrument_map import DhanInstrumentMaster
from dhan_desk_v2.ledger import PostgresLedger
from dhan_desk_v2.observability import log_event
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.order_update import OrderUpdateSupervisor
from dhan_desk_v2.nse_calendar import is_regular_session, previous_regular_session

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

IST = ZoneInfo("Asia/Kolkata")
STATIC = Path(__file__).parent / "static"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
logger = logging.getLogger(__name__)
ledger: PostgresLedger | None = None
dhan: DhanApi | None = None
instrument_master=DhanInstrumentMaster()
session_coordinator:DhanSessionCoordinator|None=None
execution_runtime:DhanExecutionRuntime|None=None
order_update_supervisor:OrderUpdateSupervisor|None=None
order_update_state = "NOT_CONFIGURED"
auth_state = {"state": "NOT_CONFIGURED", "last_success": None, "error": None}
auth_thread: threading.Thread | None = None
runtime_thread: threading.Thread | None = None
stop_auth = threading.Event()
stop_runtime = threading.Event()
stop_maintenance = threading.Event()
last_fallback_poll = 0.0
last_book_recovery_poll = 0.0
last_normal_reconcile_poll = 0.0
last_broker_books_monotonic = 0.0
last_broker_books_error: str | None = None
login_attempts: dict[str, list[float]] = {}
login_attempts_lock = threading.Lock()
maintenance_thread: threading.Thread | None = None
# Targets whose in-memory runtime/feed state has already been cleared by this
# process.  A 19:00 marker for the next session is stored as RESET in the
# ledger; the 07:00 fallback reports ALREADY_RESET, so this set makes the
# one-time in-memory cleanup idempotent without wiping a newer selection.
cleared_reset_targets: set[date] = set()
cleared_reset_targets_lock = threading.Lock()
LOGIN_MAX_FAILURES = 5
LOGIN_WINDOW_SECONDS = 900.0


def current_day() -> date:
    now = datetime.now(IST)
    day = (now - timedelta(days=1)).date() if now.time() < day_time(7, 0) else now.date()
    # Calendar days are not trading sessions.  In particular, Monday before
    # 07:00 must use Friday, and weekend dashboards must not create a new
    # Saturday/Sunday session that can accidentally receive selections.
    return previous_regular_session(day)


def _next_regular_session(day: date) -> date:
    candidate = day + timedelta(days=1)
    while not is_regular_session(candidate):
        candidate += timedelta(days=1)
    return candidate


def scheduled_reset_target(now: datetime):
    """Return the scheduled target, reset timestamp, and phase for an IST time."""
    now = now.astimezone(IST)
    if now.time() >= day_time(19, 0):
        target = _next_regular_session(now.date())
        return target, datetime.combine(target, day_time(7, 0), IST), "EVENING"
    # The morning fallback prepares today's trading session.  On weekends and
    # exchange holidays there is no new session to prepare; current_day() would
    # point back at the previous session, which must not be reset again.
    if (day_time(7, 0) <= now.time() < day_time(9, 15)
            and is_regular_session(now.date())):
        target = previous_regular_session(now.date())
        return target, datetime.combine(target, day_time(7, 0), IST), "MORNING_FALLBACK"
    return None


def _secure_text_equals(left: str, right: str) -> bool:
    """Constant-time text comparison that is safe for non-ASCII input."""
    if not isinstance(left, str) or not isinstance(right, str):
        return False
    return hmac.compare_digest(left.encode("utf-8", "surrogatepass"),
                               right.encode("utf-8", "surrogatepass"))


def _mapping_complete(selection, mapping) -> bool:
    selected = {str(row.get("symbol", "")).upper() for row in (selection or [])
                if isinstance(row, dict)}
    mapped = {str(symbol).upper() for symbol in (mapping or {})}
    if not selected or selected != mapped:
        return False
    rows = list((mapping or {}).values())
    security_ids = [str(row.get("security_id", "")) for row in rows
                    if isinstance(row, dict)]
    return len(rows) == len(security_ids) == len(set(security_ids)) and all(
        value.isdecimal() and int(value) > 0 for value in security_ids)


def load_universe() -> set[str]:
    path = Path(os.environ.get("DHAN_MIS_UNIVERSE_FILE", "") or
                PROJECT_ROOT / "data" / "dhan_mis_symbols.txt")
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return set()
    if path.suffix.lower() == ".json":
        try:
            payload = json.loads(raw)
            values = payload.get("tradable_symbols") or payload.get("search_symbols") or []
            return {str(value).strip().upper() for value in values if str(value).strip()}
        except (TypeError, ValueError):
            return set()
    values = raw.splitlines()
    return {line.strip().split(",", 1)[0].upper() for line in values
            if line.strip() and not line.lower().startswith("symbol")}


def _next_login_time(now: datetime) -> datetime:
    """Schedule the next daily refresh or refresh shortly before expiry."""
    candidates = [now.replace(hour=8, minute=0, second=0, microsecond=0)]
    if dhan is not None:
        token_expiry = getattr(dhan, "token_expiry", None)
        token_created_at = getattr(dhan, "token_created_at", None)
        if token_expiry:
            candidates.append(token_expiry.astimezone(IST) - timedelta(minutes=15))
        if token_created_at:
            candidates.append(token_created_at.astimezone(IST) + timedelta(hours=23))
    future = [candidate for candidate in candidates if candidate > now]
    if future:
        return min(future)
    return candidates[0] + timedelta(days=1)


def ensure_runtime_components() -> bool:
    global execution_runtime, session_coordinator, order_update_supervisor
    if dhan is None or ledger is None:
        return False
    if execution_runtime is None:
        execution_runtime = DhanExecutionRuntime(broker=dhan, store=ledger,
            readiness=runtime_readiness, settings=runtime_settings, async_orders=True)
    if session_coordinator is None:
        session_coordinator = DhanSessionCoordinator(api=dhan, ledger=ledger,
            on_tick_callback=_runtime_tick,
            on_opening_range_callback=_runtime_opening_range,
            settings_provider=runtime_settings)
    if order_update_supervisor is None:
        supervisor = OrderUpdateSupervisor(
            dhan.client_id, dhan.feed_token, _on_order_update, _on_order_update_state)
        supervisor.start()
        order_update_supervisor = supervisor
    try:
        saved = ledger.session(current_day())
    except Exception as exc:
        log_event(logger, logging.ERROR, "dhan.startup", stage="session_restore_read",
                  error=exc, retry_count=0, final_outcome="RESTORE_READ_FAILED")
        return True
    if saved.get("locked") and saved.get("mapping"):
        try:
            day = current_day()
            selection = saved.get("selection") or []
            mapping = saved["mapping"]
            execution_runtime.load_session(day, selection, mapping,
                                           ledger.opening_ranges(day))
            session_coordinator.configure(day, selection, mapping)
        except Exception as exc:
            # The service remains available; the next mapping refresh can retry.
            log_event(logger, logging.ERROR, "dhan.startup", stage="session_restore",
                      error=exc, retry_count=0, final_outcome="RESTORE_FAILED")
    return True


def _on_order_update_state(state: str) -> None:
    global order_update_state
    order_update_state = state
    log_event(logger, logging.INFO, "dhan.order_update.state", stage="order_update_state",
              retry_count=0, final_outcome=state)
    # Reconcile once after connection/reconnection to recover updates that may
    # have arrived while the socket was unavailable. Normal order changes are
    # handled directly by the Order Update callback below.
    if state == "CONNECTED":
        try:
            reconcile_broker_books()
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.order_update.state",
                      stage="order_update_reconcile", error=exc, retry_count=0,
                      final_outcome="RECONCILE_FAILED")


def _on_order_update(payload: dict) -> None:
    """Persist live order status; REST reconciliation remains recovery-only."""
    if ledger is None:
        return
    data = payload.get("Data") if isinstance(payload, dict) else None
    status = str(data.get("status") or data.get("Status") or
                 data.get("orderStatus") or data.get("OrderStatus") or "").upper() if isinstance(data, dict) else ""
    symbol_hint = None
    if isinstance(data, dict):
        symbol_hint = (data.get("tradingSymbol") or data.get("TradingSymbol")
                       or data.get("symbol") or data.get("securityId")
                       or data.get("SecurityId") or data.get("orderNo")
                       or data.get("OrderNo"))
    recorder = getattr(ledger, "record_order_update", None)
    if recorder:
        try:
            recorder(current_day(), payload)
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.order_update", symbol=symbol_hint,
                      stage="order_update_persist", error=exc, retry_count=0,
                      final_outcome="PERSIST_FAILED", order_status=status or "UNKNOWN")
    log_event(logger, logging.INFO, "dhan.order_update", symbol=symbol_hint,
              stage="order_update_received", retry_count=0,
              final_outcome=status or "EMPTY_STATUS")
    # A TRADED event is the trigger to fetch the authoritative position book.
    # Dhan can also emit an order_alert with incomplete Data around exit and
    # trigger transitions; never discard that signal because it may be the
    # only indication that the local state needs a REST reconciliation.
    if status == "TRADED":
        try:
            reconcile_broker_books()
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.order_update", symbol=symbol_hint,
                      stage="order_update_reconcile", error=exc, retry_count=0,
                      final_outcome="RECONCILE_FAILED")


def auto_login_worker() -> None:
    """Renew Dhan authentication on startup, daily, and before token expiry."""
    global dhan
    next_run = time.monotonic()
    needs_components = False
    while not stop_auth.is_set():
        delay = max(0.0, next_run - time.monotonic())
        if stop_auth.wait(delay):
            return
        if dhan is None:
            try:
                dhan = DhanApi.from_environment()
            except ValueError:
                auth_state.update(state="NEEDS_SETUP", error="Dhan credentials are not configured")
                next_run = time.monotonic() + 60
                continue
            except Exception as exc:
                auth_state.update(state="FAILED", error=type(exc).__name__)
                log_event(logger, logging.ERROR, "dhan.auth", stage="auth_setup",
                          error=exc, retry_count=0, final_outcome="SETUP_FAILED")
                next_run = time.monotonic() + 60
                continue
            needs_components = True
        if needs_components:
            try:
                ensure_runtime_components()
                needs_components = False
            except Exception as exc:
                # A transient component/database failure must not kill the
                # login worker; retry on a bounded schedule.
                log_event(logger, logging.ERROR, "dhan.runtime", stage="runtime_components",
                          error=exc, retry_count=0, final_outcome="SETUP_FAILED")
                next_run = time.monotonic() + 30
                continue
        auth_state.update(state="AUTHENTICATING", error=None)
        try:
            dhan.login()
            auth_state.update(state="AUTHENTICATED", last_success=datetime.now(IST).isoformat(), error=None)
            target = _next_login_time(datetime.now(IST))
            next_run = time.monotonic() + max(60.0, (target - datetime.now(IST)).total_seconds())
            log_event(logger, logging.INFO, "dhan.auth", stage="auth_login",
                      retry_count=0, final_outcome="AUTHENTICATED")
        except Exception as exc:
            # Keep provider response bodies and credential material out of logs/UI.
            auth_state.update(state="FAILED", error=type(exc).__name__)
            log_event(logger, logging.WARNING, "dhan.auth", stage="auth_login",
                      error=exc, retry_count=0, final_outcome="FAILED")
            next_run = time.monotonic() + 300


def runtime_settings() -> DeskSettings:
    if ledger is None:
        return DeskSettings()
    saved = ledger.settings()
    return DeskSettings(size_mode=str(saved.get("size_mode", "QUANTITY")),
        quantity=int(saved.get("quantity", 2)),
        capital_per_stock=Decimal(str(saved.get("capital_per_stock", "100000"))),
        trigger_mode=str(saved.get("trigger_mode", "SIGNAL_DIRECTION")),
        stop_mode=str(saved.get("stop_mode", "OFF")),
        stop_percent=Decimal(str(saved.get("stop_percent", "1"))),
        eod_time=str(saved.get("eod_time", "15:00")),
        **{k: saved[k] for k in ("orb_minutes","orb_custom_minutes","entry_start","entry_end","entry_end_inclusive","trail_enabled","trail_reference","trail_minutes","trail_custom_minutes","trail_activation","trail_with_orb","target_enabled","break_even_enabled","timed_exit","same_candle_rule") if k in saved},
        **{k: Decimal(str(saved[k])) for k in ("long_stop_percent","short_stop_percent","long_trail_percent","short_trail_percent","trail_activation_percent","target_percent","break_even_percent") if k in saved})


def runtime_readiness() -> dict[str, bool | float | None]:
    day = current_day()
    try:
        current = ledger.session(day) if ledger else {}
    except Exception:
        current = {}
    selection = current.get("selection") or []
    mapping = current.get("mapping") or {}
    mapping_complete = _mapping_complete(selection, mapping)
    try:
        ledger_ok = bool(ledger and ledger.read_control() is not None)
    except Exception:
        ledger_ok = False
    try:
        live_switch = bool(ledger and ledger.read_control())
    except Exception:
        live_switch = False
    opening_ranges = getattr(ledger, "opening_ranges", None)
    try:
        # Load whatever ranges exist. A missing range for one symbol must not
        # hide valid ranges for the other symbols.
        ranges = opening_ranges(day) if ledger and opening_ranges else {}
    except Exception:
        ranges = {}
    try:
        feed_snapshot = session_coordinator.snapshot() if session_coordinator else {}
    except Exception:
        feed_snapshot = {}
    feed_age = feed_snapshot.get("last_tick_age_seconds")
    try:
        settings = runtime_settings()
    except Exception:
        settings = DeskSettings()
    now = datetime.now(IST).time()
    entry_start = datetime.strptime(settings.entry_start, "%H:%M").time()
    entry_end = datetime.strptime(settings.entry_end, "%H:%M").time()
    in_entry_window = (entry_start <= now <= entry_end if settings.entry_end_inclusive
                       else entry_start <= now < entry_end)
    feed_ok = bool(session_coordinator and session_coordinator.feed_state == "CONNECTED" and
                   (not in_entry_window or (feed_age is not None and feed_age <= 90)))
    order_message_age = None
    if order_update_supervisor is not None:
        last_message = order_update_supervisor.last_message_monotonic
        if last_message:
            order_message_age = max(0.0, time.monotonic() - last_message)
    dhan_ok = bool(dhan and dhan.authenticated)
    selected_symbols = {str(row.get("symbol", "")).upper()
                       for row in (selection or []) if isinstance(row, dict)}
    id_counts: dict[str, int] = {}
    for row in (mapping or {}).values():
        if isinstance(row, dict):
            security_id = str(row.get("security_id", ""))
            id_counts[security_id] = id_counts.get(security_id, 0) + 1
    symbol_readiness: dict[str, dict[str, bool]] = {}
    for symbol in selected_symbols:
        row = mapping.get(symbol) if isinstance(mapping, dict) else None
        security_id = str(row.get("security_id", "")) if isinstance(row, dict) else ""
        mapping_ok = (bool(current.get("locked")) and security_id.isdecimal()
                      and int(security_id) > 0 and id_counts.get(security_id) == 1)
        symbol_readiness[symbol] = {
            "dhan_authenticated": dhan_ok,
            "ledger_healthy": ledger_ok,
            "mapping_fresh": mapping_ok,
            "opening_candle_complete": bool(mapping_ok and symbol in ranges),
            "market_feed_fresh": feed_ok,
            "market_window": in_entry_window,
            "live_switch": live_switch,
        "entry_ready": bool(dhan_ok and ledger_ok and current.get("locked") and mapping_complete and live_switch and in_entry_window),
        "exit_ready": dhan_ok,
        }
    return {
        "dhan_authenticated": dhan_ok,
        "ledger_healthy": ledger_ok,
        "mapping_fresh": bool(current.get("locked") and mapping_complete),
        "opening_candle_complete": bool(mapping_complete and
                                         all(symbol in ranges for symbol in mapping)),
        "market_feed_fresh": feed_ok,
        "market_window": in_entry_window,
        "order_update_connected": order_update_state == "CONNECTED",
        "order_update_message_age_seconds": order_message_age,
        "broker_books_fresh": bool(last_broker_books_monotonic and
                                    time.monotonic() - last_broker_books_monotonic <= 45.0 and
                                    not last_broker_books_error),
        "live_switch": live_switch,
        # Entry dispatch consumes this per-symbol map. The aggregate fields
        # remain useful for dashboard/health reporting and may be false when
        # only a subset of selected symbols is ready.
        "symbol_readiness": symbol_readiness,
    }


def _runtime_tick(tick) -> None:
    if execution_runtime is not None:
        try:
            execution_runtime.on_tick(tick)
        except Exception as exc:
            # A bad tick must not kill the websocket callback thread.
            log_event(logger, logging.ERROR, "dhan.tick",
                      symbol=getattr(tick, "security_id", "-"),
                      stage="runtime_tick", error=exc, retry_count=0,
                      final_outcome="ISOLATED")


def _runtime_opening_range(symbol: str, candle: dict) -> None:
    if execution_runtime is not None:
        try:
            execution_runtime.set_opening_range(symbol, candle)
        except Exception as exc:
            log_event(logger, logging.ERROR, "dhan.opening_candle", symbol=symbol,
                      stage="opening_range_apply", error=exc, retry_count=0,
                      final_outcome="ISOLATED")


def _book_rows(value):
    if isinstance(value, list):
        return [row for row in value if isinstance(row, dict)]
    if isinstance(value, dict):
        data=value.get("data")
        if isinstance(data, list):
            return [row for row in data if isinstance(row, dict)]
        if isinstance(data, dict):
            for key in ("orders", "positions", "trades", "items"):
                rows=data.get(key)
                if isinstance(rows, list):
                    return [row for row in rows if isinstance(row, dict)]
            return None
        # A single broker row is valid; an envelope with no row-like fields is
        # malformed and must not be interpreted as one position/order.
        if any(key in value for key in ("orderId", "order_id", "securityId", "security_id",
                                        "netQty", "status", "orderStatus")):
            return [value]
        return None
    return None


def _book_value(row: dict, *keys, default=None):
    for key in keys:
        if key in row and row[key] is not None:
            return row[key]
    return default


def reconcile_broker_books() -> None:
    """Resolve acknowledged/unknown intents from Dhan's durable books."""
    global last_broker_books_monotonic, last_broker_books_error
    if execution_runtime is None or ledger is None or dhan is None or not dhan.authenticated:
        return
    day=current_day()
    try:
        books=dhan.account_books()
    except Exception as exc:
        last_broker_books_error = type(exc).__name__
        log_event(logger, logging.WARNING, "dhan.reconcile", stage="broker_books_fetch",
                  error=exc, retry_count=0, final_outcome="FETCH_FAILED")
        raise
    if not isinstance(books, dict):
        last_broker_books_error = "MalformedBooks"
        log_event(logger, logging.WARNING, "dhan.reconcile", stage="broker_books_validate",
                  error="MalformedBooks", retry_count=0, final_outcome="MALFORMED_BOOKS")
        return
    try:
        ledger.save_broker_books(day,books)
    except Exception as exc:
        last_broker_books_error = type(exc).__name__
        log_event(logger, logging.WARNING, "dhan.reconcile", stage="broker_books_persist",
                  error=exc, retry_count=0, final_outcome="PERSIST_FAILED")
        raise
    refresh_positions = getattr(execution_runtime, "refresh_positions", None)
    if refresh_positions:
        refresh_positions()
    orders=_book_rows(books.get("orders"))
    positions=_book_rows(books.get("positions"))
    if orders is None or positions is None:
        last_broker_books_error = "MalformedBooks"
        log_event(logger, logging.WARNING, "dhan.reconcile", stage="broker_books_validate",
                  error="MalformedBooks", retry_count=0, final_outcome="MALFORMED_BOOKS")
        return
    last_broker_books_monotonic = time.monotonic()
    last_broker_books_error = None
    position_by_security={}
    for row in positions:
        try:
            security_id = _book_value(row, "securityId", "SecurityId", "security_id")
            net_qty = int(_book_value(row, "netQty", "NetQty", "net_qty", default=0) or 0)
            if security_id is not None and net_qty != 0:
                position_by_security[str(security_id)] = row
        except (TypeError, ValueError):
            continue
    open_positions = getattr(ledger, "open_positions", None)
    local_positions = ({position.position_id: position for position in open_positions(day)}
                       if open_positions else {})
    ranges=ledger.opening_ranges(day)
    for intent in ledger.pending_intents(day):
        try:
            correlation=str(intent.get("correlation_id") or "")
            broker_order=str(intent.get("broker_order_id") or "")
            order=next((row for row in orders if str(_book_value(row, "orderId", "OrderId", "orderNo", "OrderNo", "order_id", default="")) == broker_order
                        or str(_book_value(row, "correlationId", "CorrelationId", "correlation_id", default="")) == correlation),None)
            status=str(_book_value(order or {}, "orderStatus", "OrderStatus", "status", "Status", default="").upper())
            if intent.get("intent_type")=="EXIT":
                position_id=intent.get("position_id")
                broker_position=position_by_security.get(str(intent.get("security_id")))
                remaining = 0
                if broker_position:
                    remaining = abs(int(_book_value(broker_position, "netQty", "NetQty", "net_qty", default=0) or 0))
                local = local_positions.get(position_id)
                # Absence from a snapshot is not proof of an executed exit.
                # Require an explicit terminal broker status before deleting
                # the local position; otherwise a transient/partial book read
                # could make the system forget a live position.
                if status in {"REJECTED", "CANCELLED", "EXPIRED"}:
                    ledger.update_intent(intent["intent_id"], "EXIT_FAILED",
                                         {"broker_status": status, "manual_action_required": True})
                elif status in {"TRADED", "FILLED"} and remaining == 0:
                    if position_id:
                        ledger.close_position(position_id)
                    ledger.update_intent(intent["intent_id"],"FILLED",{"reconciled":True})
                elif status in {"TRADED", "FILLED", "PART_TRADED", "PARTIALLY_FILLED"} and local and remaining < local.quantity:
                    updater = getattr(ledger, "update_position_quantity", None)
                    if updater:
                        updater(position_id, remaining)
                    ledger.update_intent(intent["intent_id"], "EXIT_PARTIAL",
                                         {"remaining_quantity": remaining,
                                          "manual_action_required": remaining > 0})
                continue
            if status in {"REJECTED","CANCELLED","EXPIRED"}:
                ledger.update_intent(intent["intent_id"],status,{"broker_status":status})
                continue
            broker_position=position_by_security.get(str(intent.get("security_id")))
            if not broker_position:
                continue
            net=int(_book_value(broker_position, "netQty", "NetQty", "net_qty", default=0) or 0)
            direction="LONG" if net > 0 else "SHORT"
            average=(_book_value(broker_position, "buyAvg", "BuyAvg") if direction=="LONG" else
                     _book_value(broker_position, "sellAvg", "SellAvg"))
            average=average or _book_value(broker_position, "costPrice", "CostPrice", "averagePrice", "AveragePrice")
            opening=ranges.get(intent["symbol"])
            if not net or average is None or not opening:
                continue
            position_id=str(_book_value(broker_position, "positionId", "PositionId", default=None) or
                            f"{day.isoformat()}-{intent['symbol']}-{intent['intent_id'][:12]}")
            target_quantity=int(intent.get("quantity") or 0)
            fill_status="FILLED" if target_quantity and abs(net) >= target_quantity else "PARTIAL"
            execution_runtime.confirm_fill(intent_id=intent["intent_id"],position_id=position_id,
                session_date=day,symbol=intent["symbol"],security_id=str(intent["security_id"]),
                direction=direction,quantity=abs(net),average_fill=Decimal(str(average)),
                opening_high=Decimal(str(opening["high"])),opening_low=Decimal(str(opening["low"])),
                intent_status=fill_status,
                intent_detail={"target_quantity": target_quantity})
        except Exception as exc:
            # One malformed/rejected symbol must not block other symbols.
            log_event(logger, logging.WARNING, "dhan.reconcile",
                      symbol=intent.get("symbol") if isinstance(intent, dict) else None,
                      stage="reconcile_intent", error=exc, retry_count=0,
                      final_outcome="INTENT_ISOLATED")
            continue
    # Refresh after fills and closes so the in-memory hot position state does
    # not retain a position that the broker books already removed.
    refresh_positions = getattr(execution_runtime, "refresh_positions", None)
    if refresh_positions:
        refresh_positions()


def _clear_runtime_for_reset(target: date, phase: str) -> bool:
    """Clear feed/runtime state once for a reset target; never raises."""
    cleared = True
    if session_coordinator:
        try:
            session_coordinator.clear_selection()
        except Exception as exc:
            cleared = False
            log_event(logger, logging.ERROR, "dhan.maintenance",
                      stage="scheduled_reset_clear_feed", error=exc, retry_count=0,
                      final_outcome="CLEAR_FAILED", target=target.isoformat(), phase=phase)
    if execution_runtime:
        try:
            execution_runtime.reset_session(target)
        except Exception as exc:
            cleared = False
            log_event(logger, logging.ERROR, "dhan.maintenance",
                      stage="scheduled_reset_clear_runtime", error=exc, retry_count=0,
                      final_outcome="CLEAR_FAILED", target=target.isoformat(), phase=phase)
    return cleared


def _process_scheduled_reset(now: datetime | None = None,
                             today: date | None = None) -> str | None:
    """Process one scheduled-reset tick; idempotent and safe to call directly."""
    if ledger is None:
        return None
    moment = (now or datetime.now(IST)).astimezone(IST)
    target_info = scheduled_reset_target(moment)
    if target_info is None:
        return None
    target, reset_at, phase = target_info
    try:
        outcome = ledger.scheduled_reset_selection(target, reset_at)
    except Exception as exc:
        # The maintenance loop keeps running; a transient database or live
        # switch problem is retried on the next throttled tick.
        log_event(logger, logging.WARNING, "dhan.maintenance",
                  stage="scheduled_reset", error=exc, retry_count=0,
                  final_outcome="RESET_FAILED_RETRY", target=target.isoformat(),
                  phase=phase)
        return None
    current = today or current_day()
    final_outcome = outcome
    if target == current and outcome in {"RESET", "ALREADY_RESET"}:
        with cleared_reset_targets_lock:
            already_cleared = target in cleared_reset_targets
        if already_cleared:
            final_outcome = "ALREADY_CLEARED_IN_MEMORY"
        elif _clear_runtime_for_reset(target, phase):
            with cleared_reset_targets_lock:
                cleared_reset_targets.add(target)
                cutoff = target - timedelta(days=7)
                cleared_reset_targets.difference_update(
                    {day for day in cleared_reset_targets if day < cutoff})
            final_outcome = "RESET_AND_CLEARED"
        else:
            final_outcome = "RESET_CLEAR_FAILED_RETRY"
    log_event(logger, logging.INFO if outcome in
              {"RESET", "ALREADY_RESET", "SKIPPED_NEWER_SELECTION"} else logging.WARNING,
              "dhan.maintenance", stage="scheduled_reset", retry_count=0,
              final_outcome=final_outcome, ledger_outcome=outcome,
              target=target.isoformat(), phase=phase)
    return outcome


def scheduled_session_maintenance() -> None:
    """Reset active session state at 19:00, with a 07:00 fallback."""
    last_attempt_at = 0.0
    last_key = None
    while not stop_maintenance.wait(1.0):
        if ledger is None:
            continue
        now = datetime.now(IST)
        target_info = scheduled_reset_target(now)
        if target_info is None:
            continue
        target, reset_at, phase = target_info
        key = (target, phase)
        if key == last_key and time.monotonic() - last_attempt_at < 60.0:
            continue
        last_key = key
        last_attempt_at = time.monotonic()
        _process_scheduled_reset(now)


def runtime_worker() -> None:
    """Run EOD exits and the REST stop fallback without blocking the feed."""
    global last_fallback_poll, last_book_recovery_poll, last_normal_reconcile_poll
    while not stop_runtime.wait(1.0):
        if execution_runtime is None or ledger is None or dhan is None:
            continue
        try:
            execution_runtime.on_timer()
        except Exception as exc:
            log_event(logger, logging.ERROR, "dhan.timer", stage="eod_timer",
                      error=exc, retry_count=0, final_outcome="ISOLATED")
        # The order WebSocket is authoritative during normal operation.  If
        # it is disconnected, periodically recover missed order/fill/position
        # transitions from the broker books.  This is deliberately not a
        # competing normal-mode poll and is paced by Dhan's non-trading bucket.
        if order_update_state != "CONNECTED" and time.monotonic() - last_book_recovery_poll >= 5.0:
            try:
                last_book_recovery_poll = time.monotonic()
                reconcile_broker_books()
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.reconcile",
                          stage="book_recovery", error=exc, retry_count=0,
                          final_outcome="RECONCILE_FAILED")
        # A connected socket can still miss an individual alert. Reconcile on
        # a bounded cadence while connected so broker books remain authoritative
        # even when no WebSocket callback is observed.
        if (order_update_state == "CONNECTED"
                and time.monotonic() - last_normal_reconcile_poll >= 30.0):
            try:
                last_normal_reconcile_poll = time.monotonic()
                reconcile_broker_books()
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.reconcile",
                          stage="periodic_connected_reconcile", error=exc,
                          retry_count=0, final_outcome="RECONCILE_FAILED")
        # If the WebSocket is unavailable, protect existing positions with a
        # throttled batched REST LTP snapshot. This is an exit/stop fallback;
        # it is never used to authorize a new entry.
        now = datetime.now(IST)
        if is_regular_session(now.date()) and day_time(9, 15) <= now.time() < day_time(15, 5):
            feed_state = session_coordinator.feed_state if session_coordinator else "NOT_CONFIGURED"
            if feed_state != "CONNECTED" and time.monotonic() - last_fallback_poll >= 1.05:
                try:
                    positions = ledger.open_positions(current_day())
                    ids = [position.security_id for position in positions if position.quantity]
                    if ids:
                        last_fallback_poll = time.monotonic()
                        stamp = datetime.now(ZoneInfo("UTC"))
                        for security_id, price in dhan.ltp(ids).items():
                            _runtime_tick(Tick(security_id, price, stamp, 0, stamp))
                except Exception as exc:
                    log_event(logger, logging.WARNING, "dhan.market_feed",
                              stage="rest_ltp_fallback", error=exc, retry_count=0,
                              final_outcome="FALLBACK_FAILED")


def startup() -> None:
    global ledger, dhan, auth_thread, runtime_thread, maintenance_thread, session_coordinator, execution_runtime, order_update_supervisor, order_update_state, last_broker_books_monotonic, last_broker_books_error, last_normal_reconcile_poll
    session_coordinator = None
    execution_runtime = None
    order_update_supervisor = None
    order_update_state = "NOT_CONFIGURED"
    last_broker_books_monotonic = 0.0
    last_broker_books_error = None
    last_normal_reconcile_poll = 0.0
    dhan = None
    database_url = os.environ.get("LIVE_DATABASE_URL", "")
    if not database_url:
        raise RuntimeError("LIVE_DATABASE_URL is required; in-memory trading state is disabled")
    ledger = PostgresLedger(database_url)
    ledger.initialize()
    with cleared_reset_targets_lock:
        cleared_reset_targets.clear()
    with login_attempts_lock:
        login_attempts.clear()
    stop_auth.clear()
    stop_maintenance.clear()
    try:
        dhan = DhanApi.from_environment()
    except ValueError:
        dhan = None
    ensure_runtime_components()
    auth_thread = threading.Thread(target=auto_login_worker, name="dhan-daily-login", daemon=True)
    auth_thread.start()
    stop_runtime.clear()
    runtime_thread = threading.Thread(target=runtime_worker, name="dhan-v2-runtime", daemon=True)
    runtime_thread.start()
    maintenance_thread = threading.Thread(target=scheduled_session_maintenance,
                                          name="dhan-v2-session-maintenance", daemon=True)
    maintenance_thread.start()


def shutdown() -> None:
    stop_runtime.set()
    stop_auth.set()
    stop_maintenance.set()
    if auth_thread:
        auth_thread.join(timeout=2)
    if order_update_supervisor:
        order_update_supervisor.stop()
    if runtime_thread:
        runtime_thread.join(timeout=2)
    if maintenance_thread:
        maintenance_thread.join(timeout=2)
    if execution_runtime:
        execution_runtime.stop()
    if session_coordinator:
        session_coordinator.stop()
    if dhan:
        dhan.logout_local()
    if ledger and hasattr(ledger, "engine"):
        ledger.engine.dispose()


@asynccontextmanager
async def lifespan(_app):
    startup()
    try:
        yield
    finally:
        shutdown()


app = FastAPI(title="Dhan Live Desk", docs_url=None, redoc_url=None,lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


def _ledger() -> PostgresLedger:
    if ledger is None:
        raise HTTPException(503, "Dhan ledger is not initialized")
    return ledger


def _secret() -> str:
    value = os.environ.get("DASHBOARD_SESSION_SECRET", "")
    if len(value) < 32:
        raise HTTPException(503, "Dashboard session is not configured")
    return value


def require_login(request: Request) -> None:
    token = request.cookies.get("dhan_desk_session", "")
    if not valid_session(token, _secret()):
        raise HTTPException(401, "Dashboard sign-in required")


def require_origin(origin: str | None = Header(default=None)) -> None:
    allowed = os.environ.get("DASHBOARD_PUBLIC_ORIGIN", "").rstrip("/")
    if (not allowed or not origin
            or not _secure_text_equals(origin.rstrip("/"), allowed)):
        raise HTTPException(403, "Request origin is not allowed")


class LoginBody(BaseModel):
    password: str


class SwitchBody(BaseModel):
    model_config = ConfigDict(strict=True)
    enabled: bool


class SettingsBody(BaseModel):
    size_mode: str = "QUANTITY"
    quantity: int = 2
    capital_per_stock: Decimal = Decimal("100000")
    trigger_mode: str = "SIGNAL_DIRECTION"
    stop_mode: str = "OFF"
    stop_percent: Decimal = Decimal("1")
    eod_time: str = "15:00"
    orb_minutes: int = 1
    orb_custom_minutes: int = 1
    entry_start: str = "09:16"
    entry_end: str = "09:30"
    entry_end_inclusive: bool = False
    long_stop_percent: Decimal | None = None
    short_stop_percent: Decimal | None = None
    trail_enabled: bool = False
    long_trail_percent: Decimal = Decimal("1")
    short_trail_percent: Decimal = Decimal("1")
    trail_reference: str = "CLOSE"
    trail_minutes: int = 1
    trail_custom_minutes: int = 1
    trail_activation: str = "IMMEDIATE"
    trail_activation_percent: Decimal = Decimal("0.5")
    trail_with_orb: bool = False
    target_enabled: bool = False
    target_percent: Decimal = Decimal("1")
    break_even_enabled: bool = False
    break_even_percent: Decimal = Decimal("0.5")
    timed_exit: str = ""
    same_candle_rule: str = "STOP_FIRST"


@app.get("/health")
def health():
    return {"status": "up", "service": "dhan-desk-v2",
            "execution_runtime": "CONNECTED" if execution_runtime else "NOT_CONFIGURED",
            "order_update": {"state": order_update_state,
                             "connect_trigger": "AUTHENTICATED",
                             "reconciliation": "ON_CONNECT_AND_TRADED"},
            "market_feed": "NOT_CONFIGURED" if session_coordinator is None else session_coordinator.feed_state,
            "broker_books": {"fresh": bool(last_broker_books_monotonic and
                                              time.monotonic() - last_broker_books_monotonic <= 45.0),
                             "error": last_broker_books_error}}


@app.get("/ready")
def ready():
    runtime_checks = runtime_readiness() if ledger is not None else {}
    checks = {"ledger": ledger is not None, "universe_loaded": bool(load_universe()),
              "execution_runtime": execution_runtime is not None,
              **runtime_checks}
    try:
        live_switch = False if ledger is None else ledger.read_control()
    except Exception:
        live_switch = False
    return {"ready": all(checks.values()), "checks": checks,
            "live_switch": live_switch}


@app.get("/login")
def login_page():
    return FileResponse(STATIC / "login.html")


@app.get("/")
def dashboard():
    return FileResponse(STATIC / "index.html")


@app.post("/api/auth/login")
def login(body: LoginBody, request: Request, response: Response,
          origin: str | None = Header(default=None)):
    require_origin(origin)
    client_key = request.client.host if request.client else "unknown"
    now = time.monotonic()
    attempts_count = 0
    with login_attempts_lock:
        if len(login_attempts) > 10000:
            for key in list(login_attempts):
                if not [at for at in login_attempts.get(key, [])
                        if now - at < LOGIN_WINDOW_SECONDS]:
                    login_attempts.pop(key, None)
        recent = [at for at in login_attempts.get(client_key, [])
                  if now - at < LOGIN_WINDOW_SECONDS]
        if recent:
            login_attempts[client_key] = recent
        else:
            login_attempts.pop(client_key, None)
        rate_limited = len(recent) >= LOGIN_MAX_FAILURES
        authenticated = False
        if not rate_limited:
            expected = os.environ.get("DASHBOARD_PASSWORD", "")
            authenticated = bool(expected) and _secure_text_equals(body.password, expected)
            if authenticated:
                login_attempts.pop(client_key, None)
            else:
                recent.append(now)
                login_attempts[client_key] = recent
                attempts_count = len(recent)
    if rate_limited:
        # Enforce the limit before password verification so a throttled
        # client cannot keep testing passwords.
        log_event(logger, logging.WARNING, "dhan.auth", symbol=client_key,
                  stage="dashboard_login", error="RateLimited",
                  retry_count=len(recent), final_outcome="RATE_LIMITED")
        raise HTTPException(429, "Too many sign-in attempts")
    if not authenticated:
        log_event(logger, logging.WARNING, "dhan.auth", symbol=client_key,
                  stage="dashboard_login", error="InvalidCredentials",
                  retry_count=attempts_count, final_outcome="DENIED")
        if attempts_count >= LOGIN_MAX_FAILURES:
            raise HTTPException(429, "Too many sign-in attempts")
        raise HTTPException(401, "Sign in failed")
    try:
        secret = _secret()
    except HTTPException:
        log_event(logger, logging.ERROR, "dhan.auth", symbol=client_key,
                  stage="dashboard_login", error="SessionSecretMissing",
                  retry_count=0, final_outcome="NOT_CONFIGURED")
        raise
    log_event(logger, logging.INFO, "dhan.auth", symbol=client_key,
              stage="dashboard_login", retry_count=0, final_outcome="AUTHENTICATED")
    response.set_cookie("dhan_desk_session", issue_session(secret), httponly=True,
                        secure=os.environ.get("DASHBOARD_COOKIE_SECURE", "true").lower() == "true",
                        samesite="strict", max_age=12 * 60 * 60, path="/")
    return {"authenticated": True}


@app.post("/api/auth/logout", dependencies=[Depends(require_login), Depends(require_origin)])
def logout(response: Response):
    response.delete_cookie("dhan_desk_session", path="/")
    return {"authenticated": False}


@app.get("/api/state", dependencies=[Depends(require_login)])
def state():
    db = _ledger()
    day = current_day()
    current = db.session(day)
    readiness = runtime_readiness() if ledger else {}
    open_positions = getattr(db, "open_positions", None)
    positions = open_positions(day) if open_positions else []
    position_rows = [{"symbol": p.symbol, "direction": p.direction,
        "quantity": p.quantity, "average_fill": str(p.average_fill),
        "initial_stop_price": None if getattr(p, "initial_stop_price", p.stop_price) is None else
            str(getattr(p, "initial_stop_price", p.stop_price)),
        "stop_price": None if p.stop_price is None else str(p.stop_price),
        "favorable_extreme": None if p.favorable_extreme is None else str(p.favorable_extreme),
        "target_price": None if p.target_price is None else str(p.target_price)}
        for p in positions]
    return {"session_date": day.isoformat(), "server_time": datetime.now(IST).isoformat(),
            "selection": current, "settings": db.settings(),
            "live_switch": db.read_control(), "dhan_auth": dict(auth_state),
            "universe_count": len(load_universe()),
            "mapping_ready": _mapping_complete(current.get("selection"), current.get("mapping")),
            "market_feed": {**({"state":"NOT_CONFIGURED"} if session_coordinator is None else session_coordinator.snapshot()),
                            "connect_trigger":"EXACT_MAPPING_READY","tick_window":"09:15–15:00 IST",
                            "opening_range_after":"09:16 IST"},
            "execution_runtime": "CONNECTED" if execution_runtime else "NOT_CONFIGURED",
            "positions": position_rows,
            "readiness": readiness,
            "entry_ready": bool(execution_runtime and readiness.get("dhan_authenticated") and
                                readiness.get("mapping_fresh") and
                                readiness.get("opening_candle_complete") and
                                readiness.get("market_feed_fresh") and
                                readiness.get("market_window") and readiness.get("live_switch")),
            "exit_ready": bool(readiness.get("dhan_authenticated") and
                               readiness.get("ledger_healthy")),
            "ready": bool(execution_runtime and readiness.get("dhan_authenticated") and
                          readiness.get("mapping_fresh"))}


@app.post("/api/csv/lock", dependencies=[Depends(require_login), Depends(require_origin)])
async def lock_csv(request: Request):
    db = _ledger()
    try:
        raw = (await request.body()).decode("utf-8")
        selection = parse_selection_csv(raw, load_universe())
    except (UnicodeDecodeError, ValueError) as exc:
        raise HTTPException(422, str(exc)) from None
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    current=db.session(current_day())
    if current["locked"]:
        if current.get("sha256")==digest:
            return {"locked":True,"sha256":digest,"selection":current.get("selection"),
                    "mapping_ready":bool(current.get("mapping")),"duplicate":True}
        raise HTTPException(409, "Unlock the current session list before replacing it")
    db.save_selection(current_day(), selection, digest)
    mapped=False
    mapping_error=None
    mapping_errors={}
    try:
        mapping, mapping_errors = instrument_master.resolve_partial(
            {x["symbol"] for x in selection}, load_universe())
        payload={symbol:{"symbol":row.symbol,"security_id":row.security_id,
                         "exchange_segment":row.exchange_segment,"instrument":row.instrument,
                         "tick_size":row.tick_size}
                 for symbol,row in mapping.items()}
        mapping_digest=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(",",":")).encode()).hexdigest()
        db.save_mapping(current_day(),payload,mapping_digest)
        if execution_runtime:
            execution_runtime.load_session(current_day(),selection,payload,
                db.opening_ranges(current_day()))
        if session_coordinator and payload:
            session_coordinator.configure(current_day(),selection,payload)
        mapped=_mapping_complete(selection, payload)
    except Exception as exc:
        mapping_error=type(exc).__name__
        log_event(logger, logging.WARNING, "dhan.mapping", stage="csv_lock_mapping",
                  error=exc, retry_count=0, final_outcome="MAPPING_FAILED")
    if mapping_errors:
        log_event(logger, logging.WARNING, "dhan.mapping", stage="csv_lock_mapping",
                  error="PartialMapping", retry_count=0, final_outcome="PARTIAL_MAPPING",
                  failed_symbols=len(mapping_errors))
    return {"locked": True, "sha256": digest, "selection": selection,
            "mapping_ready":mapped,"mapping_error":mapping_error,
            "mapping_errors": mapping_errors}


@app.post("/api/csv/unlock", dependencies=[Depends(require_login), Depends(require_origin)])
def unlock_csv():
    db=_ledger()
    try:
        changed=db.unlock_selection(current_day())
        if changed and session_coordinator:
            session_coordinator.clear_selection()
    except ValueError as exc:
        log_event(logger, logging.WARNING, "dhan.session", stage="csv_unlock",
                  error=exc, retry_count=0, final_outcome="BLOCKED")
        raise HTTPException(409,str(exc)) from None
    except Exception as exc:
        log_event(logger, logging.ERROR, "dhan.session", stage="csv_unlock",
                  error=exc, retry_count=0, final_outcome="FAILED")
        raise HTTPException(503,"Could not safely stop the Dhan feed: "+type(exc).__name__) from None
    log_event(logger, logging.INFO, "dhan.session", stage="csv_unlock",
              retry_count=0, final_outcome="UNLOCKED" if changed else "NO_CHANGE")
    return {"unlocked":True,"changed":changed,
            "feed_state":"NOT_CONFIGURED" if session_coordinator is None else session_coordinator.feed_state}


@app.post("/api/csv/reset", dependencies=[Depends(require_login), Depends(require_origin)])
def reset_csv():
    db=_ledger()
    try:
        changed=db.reset_selection(current_day())
        if changed and session_coordinator:
            session_coordinator.clear_selection()
    except ValueError as exc:
        log_event(logger, logging.WARNING, "dhan.session", stage="csv_reset",
                  error=exc, retry_count=0, final_outcome="BLOCKED")
        raise HTTPException(409,str(exc)) from None
    except Exception as exc:
        log_event(logger, logging.ERROR, "dhan.session", stage="csv_reset",
                  error=exc, retry_count=0, final_outcome="FAILED")
        raise HTTPException(503,"Could not safely stop the Dhan feed: "+type(exc).__name__) from None
    log_event(logger, logging.INFO, "dhan.session", stage="csv_reset",
              retry_count=0, final_outcome="RESET" if changed else "NO_CHANGE")
    return {"reset":True,"changed":changed,
            "feed_state":"NOT_CONFIGURED" if session_coordinator is None else session_coordinator.feed_state}


@app.post("/api/mapping/refresh",dependencies=[Depends(require_login),Depends(require_origin)])
def refresh_mapping():
    db=_ledger()
    current=db.session(current_day())
    if not current.get("locked") or not current.get("selection"):
        raise HTTPException(409,"Lock the current session CSV before mapping")
    try:
        mapping, mapping_errors = instrument_master.resolve_partial(
            {x["symbol"] for x in current["selection"]}, load_universe())
        payload={symbol:{"symbol":row.symbol,"security_id":row.security_id,
                         "exchange_segment":row.exchange_segment,"instrument":row.instrument}
                 for symbol,row in mapping.items()}
        digest=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(",",":")).encode()).hexdigest()
        db.save_mapping(current_day(),payload,digest)
        if execution_runtime:
            execution_runtime.load_session(current_day(),current["selection"],payload,
                db.opening_ranges(current_day()))
        if session_coordinator and payload:
            session_coordinator.configure(current_day(),current["selection"],payload)
    except Exception as exc:
        log_event(logger, logging.ERROR, "dhan.mapping", stage="mapping_refresh",
                  error=exc, retry_count=0, final_outcome="FAILED")
        raise HTTPException(503,"Dhan mapping refresh failed: "+type(exc).__name__) from None
    if mapping_errors:
        log_event(logger, logging.WARNING, "dhan.mapping", stage="mapping_refresh",
                  error="PartialMapping", retry_count=0, final_outcome="PARTIAL_MAPPING",
                  failed_symbols=len(mapping_errors))
    return {"mapping_ready":_mapping_complete(current["selection"], payload),
            "mapping":payload,"mapping_errors":mapping_errors,
            "mapping_sha256":digest,
            "feed_state":"NOT_CONFIGURED" if session_coordinator is None else session_coordinator.feed_state}


@app.get("/api/settings", dependencies=[Depends(require_login)])
def get_settings():
    return _ledger().settings()


@app.put("/api/settings", dependencies=[Depends(require_login), Depends(require_origin)])
def put_settings(body: SettingsBody):
    db = _ledger()
    if db.read_control():
        raise HTTPException(409, "Turn the live switch OFF before changing settings")
    previous = db.settings()
    try:
        policy = DeskSettings(size_mode=body.size_mode, quantity=body.quantity,
            capital_per_stock=body.capital_per_stock, trigger_mode=body.trigger_mode,
            stop_mode=body.stop_mode, stop_percent=body.stop_percent,
            eod_time=body.eod_time, **body.model_dump(exclude={"size_mode","quantity","capital_per_stock","trigger_mode","stop_mode","stop_percent","eod_time"})).validate()
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    saved = {"size_mode": policy.size_mode, "quantity": policy.quantity,
             "capital_per_stock": str(policy.capital_per_stock), "trigger_mode": policy.trigger_mode,
             "stop_mode": policy.stop_mode, "stop_percent": str(policy.stop_percent),
             "eod_time": policy.eod_time,
             **{k: (str(v) if isinstance(v, Decimal) else v)
                for k,v in body.model_dump(include=body.model_fields_set - {
                    "size_mode","quantity","capital_per_stock","trigger_mode",
                    "stop_mode","stop_percent","eod_time"}).items()}}
    db.update_settings(saved)
    if execution_runtime:
        execution_runtime.invalidate_settings_cache()
    orb_changed=(str(previous.get("orb_minutes",1))!=str(policy.orb_minutes) or
                 str(previous.get("orb_custom_minutes",1))!=str(policy.orb_custom_minutes))
    if orb_changed and session_coordinator:
        current=db.session(current_day())
        if current.get("locked") and current.get("selection") and current.get("mapping"):
            try:
                session_coordinator.configure(current_day(),current["selection"],current["mapping"])
            except Exception as exc:
                log_event(logger,logging.ERROR,"dhan.settings",stage="orb_refresh",
                          error=exc,retry_count=0,final_outcome="REFRESH_FAILED")
                raise HTTPException(503,"ORB timeframe saved, but opening-candle refresh failed") from None
    return {"saved": True, "settings": saved}


@app.put("/api/live/control", dependencies=[Depends(require_login), Depends(require_origin)])
def put_live_control(body: SwitchBody):
    # The switch stores operator intent. Entry readiness is checked per order
    # by the runtime, so the desk can be armed before session preparation.
    _ledger().set_control(body.enabled)
    outcome = "ENABLED" if body.enabled else "DISABLED"
    log_event(logger, logging.INFO, "dhan.control", stage="live_switch",
              retry_count=0, final_outcome=outcome)
    if body.enabled:
        return {"live_switch": True, "readiness": runtime_readiness()}
    return {"live_switch": False}
