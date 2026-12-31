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
from datetime import date, datetime, time as day_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

from dhan_desk_v2.auth import issue_session, valid_session
from dhan_desk_v2.dhan_api import DhanApi, DhanLoginError
from dhan_desk_v2.domain import DeskSettings, compatible_exit_time, parse_selection_csv
from dhan_desk_v2.instrument_map import DhanInstrumentMaster
from dhan_desk_v2.ledger import PostgresLedger
from dhan_desk_v2.observability import log_event
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator, QUOTE_CUTOFF, QUOTE_WINDOW
from dhan_desk_v2.runtime import DhanExecutionRuntime, REQUIRED_ENTRY_GATES
from dhan_desk_v2.eod_recovery import EodExitRecovery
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
eod_exit_recovery:EodExitRecovery|None=None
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
        target = now.date()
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


def _coerce_session_day(value, default: date) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if value:
        try:
            return date.fromisoformat(str(value)[:10])
        except ValueError:
            pass
    return default


def _augment_feed_mapping(db, mapping) -> tuple[dict, list[dict]]:
    """Include carried open-position symbols in the runtime/feed mapping.

    Open positions from earlier sessions remain live risk even when the new
    session's CSV selected different symbols, so their security ids must stay
    subscribed and mapped until broker reconciliation closes them.
    """
    augmented = {str(symbol): dict(row) for symbol, row in (mapping or {}).items()
                 if isinstance(row, dict)}
    used_ids = {str(row.get("security_id") or "") for row in augmented.values()}
    extras: list[dict] = []
    rows = _state_call(db, "list_positions", default=[])
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol") or "")
            security_id = str(row.get("security_id") or "").strip()
            if (not symbol or symbol in augmented
                    or not security_id.isdecimal() or int(security_id) <= 0
                    or security_id in used_ids):
                continue
            augmented[symbol] = {"symbol": symbol, "security_id": security_id}
            used_ids.add(security_id)
            direction = str(row.get("direction") or "LONG").upper()
            extras.append({"symbol": symbol,
                           "direction": direction if direction in {"LONG", "SHORT"} else "LONG"})
    return augmented, extras


def _apply_session_configuration(db, day: date, selection, mapping, ranges) -> None:
    augmented_mapping, extras = _augment_feed_mapping(db, mapping)
    if execution_runtime:
        execution_runtime.load_session(day, selection, augmented_mapping, ranges)
    if session_coordinator and augmented_mapping:
        feed_selection = [dict(row) for row in (selection or [])
                          if isinstance(row, dict)]
        selected = {str(row.get("symbol") or "") for row in feed_selection}
        for row in extras:
            if row["symbol"] not in selected:
                feed_selection.append(dict(row))
                selected.add(row["symbol"])
        session_coordinator.configure(day, feed_selection, augmented_mapping)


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
    daily = now.replace(hour=8, minute=0, second=0, microsecond=0)
    if daily <= now:
        daily += timedelta(days=1)
    candidates = [daily]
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
    global execution_runtime, session_coordinator, order_update_supervisor, eod_exit_recovery
    if dhan is None or ledger is None:
        return False
    if execution_runtime is None:
        execution_runtime = DhanExecutionRuntime(broker=dhan, store=ledger,
            readiness=runtime_readiness, settings=runtime_settings, async_orders=True,
            candle_fetcher=dhan.intraday_candles)
    if eod_exit_recovery is None:
        eod_exit_recovery = EodExitRecovery(broker=dhan, ledger=ledger, runtime=execution_runtime)
        eod_exit_recovery.start()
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
            _apply_session_configuration(ledger, day, selection, mapping,
                                         ledger.opening_ranges(day))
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
    if status in {"TRADED", "FILLED", "PART_TRADED", "PARTIALLY_FILLED"}:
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
    login_failures = 0
    while not stop_auth.is_set():
        delay = max(0.0, next_run - time.monotonic())
        # A read can invalidate the token between scheduled daily logins.
        # Poll state, not the broker: healthy sessions retain their schedule,
        # and a failed login still observes the existing 35s/300s backoff.
        if stop_auth.wait(min(delay, 1.0)):
            return
        if time.monotonic() < next_run:
            rejected_session = (login_failures == 0 and not needs_components
                                and dhan is not None
                                and getattr(dhan, "authenticated", True) is False)
            if not rejected_session:
                continue
            log_event(logger, logging.WARNING, "dhan.auth", stage="session_invalidated",
                      error="SESSION_UNAVAILABLE", retry_count=0,
                      final_outcome="LOGIN_RESCHEDULED")
            next_run = time.monotonic()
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
            login_failures = 0
            auth_state.update(state="AUTHENTICATED", last_success=datetime.now(IST).isoformat(), error=None)
            target = _next_login_time(datetime.now(IST))
            next_run = time.monotonic() + max(60.0, (target - datetime.now(IST)).total_seconds())
            log_event(logger, logging.INFO, "dhan.auth", stage="auth_login",
                      retry_count=0, final_outcome="AUTHENTICATED")
        except Exception as exc:
            # Keep provider response bodies and credential material out of logs/UI.
            login_failures += 1
            error = str(exc) if isinstance(exc, DhanLoginError) else type(exc).__name__
            auth_state.update(state="FAILED", error=error)
            log_event(logger, logging.WARNING, "dhan.auth", stage="auth_login",
                      error=error, retry_count=login_failures, final_outcome="FAILED")
            next_run = time.monotonic() + (35 if login_failures <= 2 else 300)


def runtime_settings() -> DeskSettings:
    read_settings = getattr(ledger, "settings", None)
    if not callable(read_settings):
        return DeskSettings()
    saved = read_settings()
    optional_decimal = lambda key: (None if saved.get(key) in (None, "")
                                    else Decimal(str(saved[key])))
    return DeskSettings(size_mode=str(saved.get("size_mode", "QUANTITY")),
        quantity=int(saved.get("quantity", 2)),
        capital_per_stock=Decimal(str(saved.get("capital_per_stock", "100000"))),
        trigger_mode=str(saved.get("trigger_mode", "SIGNAL_DIRECTION")),
        stop_mode=str(saved.get("stop_mode", "OFF")),
        stop_percent=Decimal(str(saved.get("stop_percent", "1"))),
        eod_time=compatible_exit_time(str(saved.get("eod_time", "15:00"))),
        orb_minutes=int(saved.get("orb_minutes", 1)),
        trailing_candle_minutes=int(saved.get("trailing_candle_minutes", 0) or 0),
        fixed_stop_enabled=saved.get("fixed_stop_enabled"),
        opposite_orb_stop_enabled=saved.get("opposite_orb_stop_enabled"),
        long_stop_percent=optional_decimal("long_stop_percent"),
        short_stop_percent=optional_decimal("short_stop_percent"),
        trailing_stop_enabled=bool(saved.get("trailing_stop_enabled", False)),
        long_trail_percent=Decimal(str(saved.get("long_trail_percent", "1"))),
        short_trail_percent=Decimal(str(saved.get("short_trail_percent", "1"))),
        trail_stage_enabled=bool(saved.get("trail_stage_enabled", True)),
        long_trail_stage2_percent=Decimal(str(saved.get("long_trail_stage2_percent", "0.5"))),
        short_trail_stage2_percent=Decimal(str(saved.get("short_trail_stage2_percent", "0.5"))),
        trail_activation_percent=Decimal(str(saved.get("trail_activation_percent", "0"))),
        trail_stage2_activation_percent=Decimal(str(saved.get("trail_stage2_activation_percent", "1"))),
        trail_reference=str(saved.get("trail_reference", "CLOSE")),
        break_even_enabled=bool(saved.get("break_even_enabled", False)),
        break_even_percent=Decimal(str(saved.get("break_even_percent", "1"))),
        target_enabled=bool(saved.get("target_enabled", False)),
        target_percent=Decimal(str(saved.get("target_percent", "1"))),
        same_candle_rule=str(saved.get("same_candle_rule", "STOP_FIRST")))


def runtime_readiness() -> dict:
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
    now_minutes = datetime.now(IST).hour * 60 + datetime.now(IST).minute
    try:
        policy = runtime_settings().validate()
        orb_minutes = policy.orb_minutes
        exit_hour, exit_minute = map(int, policy.eod_time.split(":"))
        entry_cutoff = min(9 * 60 + 30, exit_hour * 60 + exit_minute)
    except Exception as exc:
        log_event(logger, logging.WARNING, "dhan.settings", stage="runtime_settings_read",
                  error=exc, retry_count=0, final_outcome="ENTRIES_UNREADY")
        orb_minutes = None
        entry_cutoff = 0
    in_entry_window = (orb_minutes is not None
                       and 9 * 60 + 15 + orb_minutes <= now_minutes < entry_cutoff)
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
    mapping_by_symbol = {str(symbol).upper(): row
                         for symbol, row in (mapping or {}).items()}
    id_counts: dict[str, int] = {}
    for row in mapping_by_symbol.values():
        if isinstance(row, dict):
            security_id = str(row.get("security_id", ""))
            id_counts[security_id] = id_counts.get(security_id, 0) + 1
    ranges_by_symbol = {str(symbol).upper(): row
                        for symbol, row in (ranges or {}).items()}
    def range_matches(value) -> bool:
        try:
            return int((value or {}).get("minutes", 1)) == orb_minutes
        except (AttributeError, TypeError, ValueError):
            return False
    symbol_readiness: dict[str, dict[str, bool]] = {}
    for symbol in selected_symbols:
        row = mapping_by_symbol.get(symbol)
        security_id = str(row.get("security_id", "")) if isinstance(row, dict) else ""
        mapping_ok = (bool(current.get("locked")) and security_id.isdecimal()
                      and int(security_id) > 0 and id_counts.get(security_id) == 1)
        symbol_readiness[symbol] = {
            "dhan_authenticated": dhan_ok,
            "ledger_healthy": ledger_ok,
            "mapping_fresh": mapping_ok,
            "opening_candle_complete": bool(mapping_ok and symbol in ranges_by_symbol
                                             and range_matches(ranges_by_symbol[symbol])),
            "market_feed_fresh": feed_ok,
            "market_window": in_entry_window,
            "live_switch": live_switch,
        }
    return {
        "dhan_authenticated": dhan_ok,
        "ledger_healthy": ledger_ok,
        "mapping_fresh": bool(current.get("locked") and mapping_complete),
        "opening_candle_complete": bool(mapping_complete and all(
            symbol in ranges and range_matches(ranges[symbol]) for symbol in mapping)),
        "market_feed_fresh": feed_ok,
        "market_window": in_entry_window,
        "order_update_connected": order_update_state == "CONNECTED",
        "order_update_message_age_seconds": order_message_age,
        "broker_books_fresh": bool(last_broker_books_monotonic and
                                    time.monotonic() - last_broker_books_monotonic <= 45.0 and
                                    not last_broker_books_error),
        "live_switch": live_switch,
        # Entry dispatch consumes this per-symbol map. Aggregate fields remain
        # useful for dashboard/health reporting and may be false when only a
        # subset of selected symbols is ready.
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


def _book_decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _positive_book_decimal(value) -> Decimal | None:
    parsed = _book_decimal(value)
    return parsed if parsed is not None and parsed > 0 else None


def _book_order_key(row: dict | None) -> str:
    if not isinstance(row, dict):
        return ""
    return str(_book_value(row, "orderId", "OrderId", "orderNo", "OrderNo",
                           "order_id", default="") or "")


def _intent_payload(intent: dict) -> dict:
    payload = intent.get("payload")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            payload = None
    return payload if isinstance(payload, dict) else {}


def _intent_reason(intent: dict) -> str | None:
    payload = _intent_payload(intent)
    if payload.get("reason") is not None:
        return str(payload["reason"])
    reason = intent.get("reason")
    return str(reason) if reason is not None else None


def _book_exit_price(intent: dict, order: dict | None, trades: list[dict]) -> Decimal | None:
    """Extract a fill price only from explicit broker trade/order fields."""
    keys = {k for k in (
        str(intent.get("broker_order_id") or ""), _book_order_key(order)) if k}
    correlation = str(intent.get("correlation_id") or "")
    matched: list[dict] = []
    for trade in trades:
        if not isinstance(trade, dict):
            continue
        trade_order = _book_order_key(trade)
        trade_correlation = str(_book_value(
            trade, "correlationId", "CorrelationId", "correlation_id", default="") or "")
        if (trade_order and trade_order in keys) or (
                correlation and trade_correlation == correlation):
            matched.append(trade)
    weighted_quantity = Decimal("0")
    weighted_value = Decimal("0")
    last_price = None
    for trade in matched:
        price = None
        for key in ("tradedPrice", "TradedPrice", "averagePrice", "AveragePrice",
                    "avgPrice", "AvgPrice", "tradePrice", "fillPrice", "price"):
            price = _positive_book_decimal(_book_value(trade, key, default=None))
            if price is not None:
                break
        if price is None:
            continue
        last_price = price
        quantity = _positive_book_decimal(_book_value(
            trade, "tradedQuantity", "TradedQuantity", "tradedQty", "quantity",
            "qty", default=None))
        if quantity is not None:
            weighted_quantity += quantity
            weighted_value += price * quantity
    if weighted_quantity > 0:
        return weighted_value / weighted_quantity
    if last_price is not None:
        return last_price
    for key in ("averagePrice", "AveragePrice", "avgPrice", "AvgPrice",
                "tradedPrice", "TradedPrice", "fillPrice", "FillPrice"):
        price = _positive_book_decimal(_book_value(order or {}, key, default=None))
        if price is not None:
            return price
    return None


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
    trades=_book_rows(books.get("trades")) or []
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
    local_positions = ({position.position_id: position
                        for position in open_positions(None)}
                       if open_positions else {})
    ranges_by_day = {day: ledger.opening_ranges(day)}

    def _ranges_for(intent_day: date):
        if intent_day not in ranges_by_day:
            ranges_by_day[intent_day] = ledger.opening_ranges(intent_day) or {}
        return ranges_by_day[intent_day]

    settle_exit = getattr(ledger, "settle_position_exit", None)
    for intent in ledger.pending_intents(None):
        try:
            intent_day = _coerce_session_day(intent.get("session_date"), day)
            intent_status = str(intent.get("status") or "").upper()
            correlation=str(intent.get("correlation_id") or "")
            broker_order=str(intent.get("broker_order_id") or "")
            order=next((row for row in orders if
                        (broker_order and str(_book_value(row, "orderId", "OrderId", "orderNo", "OrderNo", "order_id", default="")) == broker_order)
                        or (correlation and str(_book_value(row, "correlationId", "CorrelationId", "correlation_id", default="")) == correlation)),None)
            status=str(_book_value(order or {}, "orderStatus", "OrderStatus", "status", "Status", default="").upper())
            if intent.get("intent_type")=="EXIT":
                if (eod_exit_recovery is not None and eod_exit_recovery.ledger is ledger
                        and _intent_reason(intent) == "EOD"
                        and (broker_order or _intent_payload(intent).get("eod_recovery"))):
                    # EOD recovery owns cancellation, partial accounting and
                    # replacement for this order. Other symbols reconcile here.
                    continue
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
                    if str(intent.get("status") or "").upper() != "EXIT_FAILED":
                        ledger.update_intent(intent["intent_id"], "EXIT_FAILED",
                                             {"broker_status": status,
                                              "manual_action_required": True})
                elif status in {"TRADED", "FILLED"} and remaining == 0:
                    exit_price = _book_exit_price(intent, order, trades)
                    if position_id:
                        if callable(settle_exit):
                            settle_exit(position_id=position_id,
                                        intent_id=intent["intent_id"],
                                        exit_price=exit_price,
                                        exit_reason=_intent_reason(intent),
                                        terminal=True)
                        else:
                            closer = getattr(ledger, "close_position", None)
                            if closer:
                                closer(position_id)
                    ledger.update_intent(intent["intent_id"],"FILLED",{"reconciled":True})
                elif (status in {"TRADED", "FILLED", "PART_TRADED", "PARTIALLY_FILLED"}
                      and local and broker_position
                      and 0 < remaining < local.quantity):
                    # A partial exit needs an explicit non-zero broker position.
                    # Absence from the position snapshot is not proof of a fill,
                    # and remaining<=0 must never leave a zero-quantity open row.
                    exit_price = _book_exit_price(intent, order, trades)
                    if callable(settle_exit):
                        settle_exit(position_id=position_id,
                                    intent_id=intent["intent_id"],
                                    exit_price=exit_price,
                                    exit_reason=_intent_reason(intent),
                                    terminal=False, remaining_quantity=remaining)
                    else:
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
            if intent_status in {"BLOCKED_BEFORE_SEND", "RESERVED"}:
                # Never-sent intents must never bind an unrelated broker position.
                continue
            broker_position=position_by_security.get(str(intent.get("security_id")))
            if not broker_position:
                continue
            net=int(_book_value(broker_position, "netQty", "NetQty", "net_qty", default=0) or 0)
            direction="LONG" if net > 0 else "SHORT"
            average=(_book_value(broker_position, "buyAvg", "BuyAvg") if direction=="LONG" else
                     _book_value(broker_position, "sellAvg", "SellAvg"))
            average=average or _book_value(broker_position, "costPrice", "CostPrice", "averagePrice", "AveragePrice")
            entry_context = _intent_payload(intent).get("entry_context")
            fill_context = {}
            if isinstance(entry_context, dict):
                opening = {"high": entry_context.get("opening_high"),
                           "low": entry_context.get("opening_low")}
                fill_context["entry_context"] = entry_context
            else:
                opening = _ranges_for(intent_day).get(intent["symbol"])
            if not net or average is None or not opening:
                continue
            position_id=str(_book_value(broker_position, "positionId", "PositionId", default=None) or
                            f"{intent_day.isoformat()}-{intent['symbol']}-{intent['intent_id'][:12]}")
            target_quantity=int(intent.get("quantity") or 0)
            fill_status="FILLED" if target_quantity and abs(net) >= target_quantity else "PARTIAL"
            execution_runtime.confirm_fill(intent_id=intent["intent_id"],position_id=position_id,
                session_date=intent_day,symbol=intent["symbol"],security_id=str(intent["security_id"]),
                direction=direction,quantity=abs(net),average_fill=Decimal(str(average)),
                opening_high=Decimal(str(opening["high"])),opening_low=Decimal(str(opening["low"])),
                intent_status=fill_status,
                intent_detail={"target_quantity": target_quantity}, **fill_context)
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
        if is_regular_session(now.date()) and day_time(9, 15) <= now.time() < QUOTE_CUTOFF:
            feed_state = session_coordinator.feed_state if session_coordinator else "NOT_CONFIGURED"
            if feed_state != "CONNECTED" and time.monotonic() - last_fallback_poll >= 1.05:
                try:
                    positions = ledger.open_positions(None)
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
    global eod_exit_recovery
    eod_exit_recovery = None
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
    if eod_exit_recovery:
        eod_exit_recovery.stop()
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
    orb_minutes: int | None = None
    trailing_candle_minutes: int | None = None
    fixed_stop_enabled: bool | None = None
    opposite_orb_stop_enabled: bool | None = None
    long_stop_percent: Decimal | None = None
    short_stop_percent: Decimal | None = None
    trailing_stop_enabled: bool | None = None
    long_trail_percent: Decimal | None = None
    short_trail_percent: Decimal | None = None
    trail_stage_enabled: bool | None = None
    long_trail_stage2_percent: Decimal | None = None
    short_trail_stage2_percent: Decimal | None = None
    trail_activation_percent: Decimal | None = None
    trail_stage2_activation_percent: Decimal | None = None
    trail_reference: str | None = None
    break_even_enabled: bool | None = None
    break_even_percent: Decimal | None = None
    target_enabled: bool | None = None
    target_percent: Decimal | None = None
    same_candle_rule: str = "STOP_FIRST"


def _configured_tick_stale_seconds() -> float:
    try:
        configured = float(os.environ.get("DHAN_STALE_TICK_SECONDS", "90"))
    except ValueError:
        configured = 90.0
    return max(1.0, min(3600.0, configured))


def _safe_float(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return float(parsed) if parsed.is_finite() else None


def _age_seconds(value, now: datetime | None = None) -> float | None:
    if value is None:
        return None
    try:
        stamp = value if isinstance(value, datetime) else datetime.fromisoformat(
            str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=IST)
    moment = now or datetime.now(IST)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=IST)
    return round(max(0.0, (moment - stamp).total_seconds()), 2)


def _state_call(db, name: str, *args, default=None, **kwargs):
    method = getattr(db, name, None)
    if not callable(method):
        return default
    try:
        return method(*args, **kwargs)
    except Exception as exc:
        log_event(logger, logging.WARNING, "dhan.dashboard", stage="state_" + name,
                  error=exc, retry_count=0, final_outcome="QUERY_FAILED")
        return default


def _entry_ready(readiness: dict) -> bool:
    return all(readiness.get(key) is True for key in REQUIRED_ENTRY_GATES)


def _ticks_payload(db, day: date, now: datetime) -> dict[str, dict]:
    normalized: dict[str, dict] = {}
    ledger_ticks = _state_call(db, "latest_ticks", day, default={})
    if isinstance(ledger_ticks, dict):
        for symbol, row in ledger_ticks.items():
            if not isinstance(row, dict):
                continue
            price = _safe_float(row.get("price"))
            normalized[str(symbol)] = {
                "price": price,
                "price_exact": row.get("price_exact") or (str(row["price"]) if row.get("price") is not None else None),
                "security_id": row.get("security_id"),
                "exchange_at": row.get("exchange_at"),
                "received_at": row.get("received_at"),
                "age_seconds": _age_seconds(row.get("received_at"), now),
                "generation": row.get("feed_generation"),
                "source": "LEDGER",
            }
    runtime_ticks = None
    if execution_runtime is not None:
        getter = getattr(execution_runtime, "latest_ticks", None)
        if callable(getter):
            try:
                runtime_ticks = getter()
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.dashboard",
                          stage="state_runtime_ticks", error=exc, retry_count=0,
                          final_outcome="QUERY_FAILED")
    if isinstance(runtime_ticks, dict):
        for symbol, row in runtime_ticks.items():
            if not isinstance(row, dict):
                continue
            price = _safe_float(row.get("price"))
            if price is None:
                continue
            existing = normalized.get(str(symbol), {})
            received_at = row.get("received_at") or existing.get("received_at")
            normalized[str(symbol)] = {
                **existing,
                "price": price,
                "price_exact": row.get("price_exact") or str(row["price"]),
                "received_at": received_at,
                "age_seconds": _age_seconds(received_at, now),
                "generation": (row.get("generation") if row.get("generation") is not None
                               else existing.get("generation")),
                "source": "RUNTIME",
            }
    return normalized


def _positions_payload(db, day: date, ticks: dict[str, dict], now: datetime) -> list[dict]:
    # Every row in the positions table is live open risk, including positions
    # carried from an earlier session; the dashboard must never hide them.
    rows = _state_call(db, "list_positions", default=[])
    if not isinstance(rows, list):
        return []
    stale_limit = _configured_tick_stale_seconds()
    exit_getter = getattr(db, "position_exit_intent", None)
    output: list[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        item = dict(row)
        symbol = str(item.get("symbol") or "")
        tick = ticks.get(symbol) if isinstance(ticks.get(symbol), dict) else {}
        mark = _safe_float(tick.get("price"))
        entry = _safe_float(item.get("average_fill"))
        quantity = int(item.get("quantity") or 0)
        direction = str(item.get("direction") or "").upper()
        pnl = None
        pnl_percent = None
        if (mark is not None and entry is not None and entry > 0
                and quantity > 0 and direction in {"LONG", "SHORT"}):
            mark_d = Decimal(str(mark))
            entry_d = Decimal(str(entry))
            sign = Decimal("1") if direction == "LONG" else Decimal("-1")
            pnl = float(((mark_d - entry_d) * sign * Decimal(quantity)).quantize(Decimal("0.01")))
            pnl_percent = float((((mark_d - entry_d) / entry_d) * Decimal("100") * sign)
                                .quantize(Decimal("0.01")))
        age = tick.get("age_seconds")
        risk_settings = item.get("risk_settings")
        if not isinstance(risk_settings, dict):
            risk_settings = {}
        modes = []
        if risk_settings.get("fixed_stop_enabled"):
            modes.append("FIXED SL")
        if risk_settings.get("opposite_orb_stop_enabled"):
            modes.append("OPPOSITE ORB")
        if risk_settings.get("trailing_stop_enabled"):
            modes.append("TRAILING")
        if risk_settings.get("break_even_enabled"):
            modes.append("BREAKEVEN")
        stop_mode = " + ".join(modes) if modes else "OFF"
        item.update({
            "mark_price": mark,
            "mark_price_exact": tick.get("price_exact"),
            "unrealized_pnl": pnl,
            "unrealized_pnl_percent": pnl_percent,
            "tick_received_at": tick.get("received_at"),
            "tick_age_seconds": age,
            "mark_stale": bool(mark is not None and
                               (age is None or age > stale_limit)),
            "active_stop_mode": stop_mode,
        })
        exit_intent = None
        if callable(exit_getter):
            try:
                exit_intent = exit_getter(item.get("position_id"))
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.dashboard",
                          stage="state_position_exit_intent", error=exc,
                          retry_count=0, final_outcome="QUERY_FAILED")
        if isinstance(exit_intent, dict):
            item["exit_intent"] = {
                key: exit_intent.get(key) for key in (
                    "intent_id", "status", "reason", "manual_action_required",
                    "updated_at")}
        else:
            item["exit_intent"] = None
        output.append(item)
    return output


def _safe_record_event(db, day: date, event_type: str, detail: dict) -> None:
    recorder = getattr(db, "record_event", None)
    if not callable(recorder):
        return
    try:
        recorder(day, event_type, detail)
    except Exception as exc:
        log_event(logger, logging.WARNING, "dhan.dashboard",
                  stage="record_event", error=exc, retry_count=0,
                  final_outcome="EVENT_PERSIST_FAILED")


def _runtime_telemetry() -> dict:
    if execution_runtime is None:
        return {}
    getter = getattr(execution_runtime, "telemetry", None)
    if not callable(getter):
        return {}
    try:
        telemetry = getter()
    except Exception as exc:
        log_event(logger, logging.WARNING, "dhan.dashboard",
                  stage="state_runtime_telemetry", error=exc, retry_count=0,
                  final_outcome="QUERY_FAILED")
        return {}
    return telemetry if isinstance(telemetry, dict) else {}


def _metrics_payload(db, day: date, positions: list[dict]) -> dict:
    base = _state_call(db, "metrics_for_day", day, default={})
    if not isinstance(base, dict):
        base = {}
    marked = 0
    unpriced = 0
    open_pnl = Decimal("0")
    for row in positions:
        value = row.get("unrealized_pnl")
        if value is None:
            unpriced += 1
        else:
            marked += 1
            open_pnl += Decimal(str(value))
    if positions and marked == 0:
        open_value = None
    else:
        open_value = float(open_pnl.quantize(Decimal("0.01")))
    def integer(key: str) -> int:
        try:
            return int(base.get(key) or 0)
        except (TypeError, ValueError):
            return 0
    def number(key: str) -> float:
        parsed = _safe_float(base.get(key))
        return parsed if parsed is not None else 0.0
    return {
        "realized_pnl": number("realized_pnl"),
        "cumulative_realized_pnl": number("cumulative_realized_pnl"),
        "open_pnl": open_value,
        "open_pnl_complete": unpriced == 0,
        "unpriced_positions": unpriced,
        "positions_marked": marked,
        "open_positions": len(positions),
        "closed_trades": integer("closed_trades"),
        "winning_trades": integer("winning_trades"),
        "losing_trades": integer("losing_trades"),
        "unknown_pnl_exits": integer("unknown_pnl_exits"),
    }


def _monitor_payloads(current: dict, readiness: dict, ticks: dict[str, dict],
                      positions: list[dict], ranges: dict, now: datetime,
                      orb_minutes: int = 1, eod_time: str = "15:00"):
    raw_selection = current.get("selection")
    selection = [row for row in raw_selection if isinstance(row, dict)] \
        if isinstance(raw_selection, list) else []
    raw_mapping = current.get("mapping")
    mapping = raw_mapping if isinstance(raw_mapping, dict) else {}
    in_window = readiness.get("market_window") is True
    positions_by_symbol: dict[str, dict] = {}
    for row in positions:
        positions_by_symbol.setdefault(row.get("symbol"), row)
    mapping_rows = []
    orb_rows = []
    mapped_count = 0
    ranges_ready = 0
    for row in selection:
        symbol = str(row.get("symbol") or "")
        direction = str(row.get("direction") or "").upper()
        raw_map = mapping.get(symbol)
        map_row = raw_map if isinstance(raw_map, dict) else {}
        security_id = str(map_row.get("security_id") or "")
        mapped = bool(security_id.isdecimal() and int(security_id) > 0)
        if mapped:
            mapped_count += 1
        raw_range = ranges.get(symbol) if isinstance(ranges, dict) else None
        range_row = raw_range if isinstance(raw_range, dict) else None
        high = _safe_float(range_row.get("high")) if range_row else None
        low = _safe_float(range_row.get("low")) if range_row else None
        try:
            duration_matches = int(range_row.get("minutes", 1)) == orb_minutes
        except (AttributeError, TypeError, ValueError):
            duration_matches = False
        range_valid = bool(mapped and range_row is not None and high is not None
                           and low is not None and duration_matches)
        if range_valid:
            ranges_ready += 1
        tick = ticks.get(symbol) if isinstance(ticks.get(symbol), dict) else {}
        last_price = _safe_float(tick.get("price"))
        tick_age = tick.get("age_seconds")
        open_position = positions_by_symbol.get(symbol)
        if not mapped:
            candle_state = "UNAVAILABLE"
        elif range_row is None:
            candle_state = "PENDING"
        elif not range_valid:
            candle_state = "INVALID"
        else:
            candle_state = "READY"
        mapping_rows.append({
            "symbol": symbol, "direction": direction,
            "security_id": security_id or None, "mapped": mapped,
            "exchange_segment": map_row.get("exchange_segment"),
            "instrument": map_row.get("instrument"),
            "opening_high": high, "opening_low": low,
            "opening_high_exact": str(range_row["high"]) if range_row and range_row.get("high") is not None else None,
            "opening_low_exact": str(range_row["low"]) if range_row and range_row.get("low") is not None else None,
            "orb_minutes": orb_minutes if range_valid else None,
            "opening_candle_ready": range_valid,
            "opening_candle_state": candle_state,
        })
        if not mapped:
            orb_state = "UNMAPPED"
        elif open_position is not None:
            orb_state = "IN_POSITION"
        elif candle_state == "INVALID":
            orb_state = "INVALID_OPENING_RANGE"
        elif not range_valid:
            orb_state = "AWAITING_OPENING_CANDLE"
        elif last_price is None:
            orb_state = "AWAITING_TICK"
        elif not in_window:
            orb_state = "OUTSIDE_ENTRY_WINDOW"
        else:
            orb_state = "MONITORING_ENTRY_WINDOW"
        orb_rows.append({
            "symbol": symbol, "direction": direction,
            "security_id": security_id or None,
            "opening_high": high, "opening_low": low,
            "opening_high_exact": str(range_row["high"]) if range_row and range_row.get("high") is not None else None,
            "opening_low_exact": str(range_row["low"]) if range_row and range_row.get("low") is not None else None,
            "orb_minutes": orb_minutes if range_valid else None,
            "opening_candle_ready": range_valid,
            "last_price": last_price, "tick_age_seconds": tick_age,
            "last_price_exact": tick.get("price_exact"),
            "position_id": open_position.get("position_id") if open_position else None,
            "state": orb_state,
        })
    mapping_monitor = {
        "mapping_complete": bool(selection) and _mapping_complete(selection, mapping),
        "selected_count": len(selection),
        "mapped_count": mapped_count,
        "opening_ranges_ready": ranges_ready,
        "mapping_sha256": current.get("mapping_sha256"),
        "mapped_at": current.get("mapped_at"),
        "symbols": mapping_rows,
    }
    orb_monitor = {
        "entry_window": in_window,
        "entry_window_start": (datetime.combine(now.date(), day_time(9, 15), IST)
                                + timedelta(minutes=orb_minutes)).strftime("%H:%M"),
        "entry_window_end": min("09:30", eod_time),
        "opening_candle_ready_after": (datetime.combine(now.date(), day_time(9, 15), IST)
                                        + timedelta(minutes=orb_minutes)).strftime("%H:%M"),
        "orb_minutes": orb_minutes,
        "symbols": orb_rows,
    }
    return mapping_monitor, orb_monitor


@app.get("/health")
def health():
    return {"status": "up", "service": "dhan-desk-v2",
            "execution_runtime": "CONNECTED" if execution_runtime else "NOT_CONFIGURED",
            "eod_exit_recovery": (eod_exit_recovery.snapshot() if eod_exit_recovery
                                  else {"state":"NOT_CONFIGURED"}),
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
    aggregate_checks = {key: value for key, value in checks.items()
                       if key not in {"symbol_readiness", "order_update_message_age_seconds"}}
    return {"ready": all(value is True for value in aggregate_checks.values()),
            "checks": checks, "live_switch": live_switch}


@app.get("/login")
def login_page():
    return FileResponse(STATIC / "login.html", headers={"Cache-Control": "no-store"})


@app.get("/")
def dashboard():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})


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
    now = datetime.now(IST)
    current = db.session(day)
    readiness = runtime_readiness() if ledger else {}
    ticks = _ticks_payload(db, day, now)
    positions = _positions_payload(db, day, ticks, now)
    raw_ranges = _state_call(db, "opening_ranges", day, default={})
    ranges = raw_ranges if isinstance(raw_ranges, dict) else {}
    saved_settings = dict(db.settings())
    if "eod_time" in saved_settings:
        saved_settings["eod_time"] = compatible_exit_time(saved_settings["eod_time"])
    orb_minutes = int(saved_settings.get("orb_minutes", 1))
    mapping_monitor, orb_monitor = _monitor_payloads(
        current, readiness, ticks, positions, ranges, now,
        orb_minutes=orb_minutes, eod_time=saved_settings.get("eod_time", "15:00"))
    orders = _state_call(db, "recent_orders", day, default=[])
    trades = _state_call(db, "recent_trades", day, default=[])
    fills = _state_call(db, "recent_fills", day, default=[])
    events = _state_call(db, "recent_events", day, default=[])
    history = _state_call(db, "daily_history", default=[])
    equity = _state_call(db, "equity_curve", default=[])
    metrics = _metrics_payload(db, day, positions)
    telemetry = _runtime_telemetry()
    return {"session_date": day.isoformat(), "server_time": now.isoformat(),
            "selection": current, "settings": saved_settings,
            "live_switch": db.read_control(), "dhan_auth": dict(auth_state),
            "universe_count": len(load_universe()),
            "mapping_ready": _mapping_complete(current.get("selection"), current.get("mapping")),
            "market_feed": {**({"state":"NOT_CONFIGURED"} if session_coordinator is None else session_coordinator.snapshot()),
                            "connect_trigger":"EXACT_MAPPING_READY","tick_window":QUOTE_WINDOW,
                            "opening_range_after":f"09:{15 + orb_minutes:02d} IST"},
            "execution_runtime": "CONNECTED" if execution_runtime else "NOT_CONFIGURED",
            "readiness": readiness,
            "entry_ready": _entry_ready(readiness),
            "exit_ready": all(readiness.get(key) is True
                              for key in ("dhan_authenticated", "ledger_healthy")),
            "ready": bool(execution_runtime and readiness.get("dhan_authenticated") and
                          readiness.get("mapping_fresh")),
            "order_update_state": order_update_state,
            "telemetry": telemetry,
            "metrics": metrics,
            "positions": positions,
            "orders": orders if isinstance(orders, list) else [],
            "trades": trades if isinstance(trades, list) else [],
            "fills": fills if isinstance(fills, list) else [],
            "events": events if isinstance(events, list) else [],
            "daily_history": history if isinstance(history, list) else [],
            "equity_curve": equity if isinstance(equity, list) else [],
            "ticks": ticks,
            "mapping_monitor": mapping_monitor,
            "orb_monitor": orb_monitor}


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
    try:
        db.save_selection(current_day(), selection, digest)
    except ValueError as exc:
        log_event(logger, logging.WARNING, "dhan.session", stage="csv_lock",
                  error=exc, retry_count=0, final_outcome="BLOCKED")
        raise HTTPException(409, str(exc)) from None
    mapped=False
    mapping_error=None
    mapping_errors={}
    try:
        mapping, mapping_errors = instrument_master.resolve_partial(
            {x["symbol"] for x in selection}, load_universe())
        payload={symbol:{"symbol":row.symbol,"security_id":row.security_id,
                         "exchange_segment":row.exchange_segment,"instrument":row.instrument,
                         "tick_size":str(row.tick_size)}
                 for symbol,row in mapping.items()}
        mapping_digest=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(",",":")).encode()).hexdigest()
        db.save_mapping(current_day(),payload,mapping_digest)
        if execution_runtime or session_coordinator:
            _apply_session_configuration(db, current_day(), selection, payload,
                                         db.opening_ranges(current_day()))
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
                         "exchange_segment":row.exchange_segment,"instrument":row.instrument,
                         "tick_size":str(row.tick_size)}
                 for symbol,row in mapping.items()}
        digest=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(",",":")).encode()).hexdigest()
        db.save_mapping(current_day(),payload,digest)
        if execution_runtime or session_coordinator:
            _apply_session_configuration(db, current_day(), current["selection"],
                                         payload, db.opening_ranges(current_day()))
    except ValueError as exc:
        log_event(logger, logging.WARNING, "dhan.mapping", stage="mapping_refresh",
                  error=exc, retry_count=0, final_outcome="BLOCKED")
        raise HTTPException(409,str(exc)) from None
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
    previous_settings = db.settings()
    supplied = body.model_fields_set
    base_fields = ("size_mode", "quantity", "capital_per_stock", "trigger_mode",
                   "stop_mode", "stop_percent", "eod_time", "same_candle_rule")
    saved_base = {key: previous_settings[key] for key in base_fields if key in previous_settings}
    if "eod_time" in saved_base:
        saved_base["eod_time"] = compatible_exit_time(saved_base["eod_time"])
    body = SettingsBody.model_validate({
        **saved_base,
        **body.model_dump(exclude_unset=True),
    })
    prior = lambda key, default: previous_settings.get(key, default)
    orb_minutes = int(body.orb_minutes if body.orb_minutes is not None
                      else prior("orb_minutes", 1))
    trailing_minutes = (body.trailing_candle_minutes if body.trailing_candle_minutes is not None
                        else prior("trailing_candle_minutes", 0))
    fixed_enabled = (body.fixed_stop_enabled if body.fixed_stop_enabled is not None
                     else prior("fixed_stop_enabled", body.stop_mode == "PERCENT")
                     if "stop_mode" not in supplied else body.stop_mode == "PERCENT")
    orb_enabled = (body.opposite_orb_stop_enabled if body.opposite_orb_stop_enabled is not None
                   else prior("opposite_orb_stop_enabled", body.stop_mode == "ORB_HIGH_LOW")
                   if "stop_mode" not in supplied else body.stop_mode == "ORB_HIGH_LOW")
    def directional_stop(field, value):
        if value is not None:
            return value
        saved_value = previous_settings.get(field)
        if "stop_percent" in supplied or saved_value is None:
            return body.stop_percent
        return Decimal(str(saved_value))
    long_stop = directional_stop("long_stop_percent", body.long_stop_percent)
    short_stop = directional_stop("short_stop_percent", body.short_stop_percent)
    trailing_enabled = (body.trailing_stop_enabled if body.trailing_stop_enabled is not None
                        else bool(prior("trailing_stop_enabled", False)))
    trail_stage_enabled = (body.trail_stage_enabled if body.trail_stage_enabled is not None
                           else bool(prior("trail_stage_enabled", True)))
    break_even_enabled = (body.break_even_enabled if body.break_even_enabled is not None
                          else bool(prior("break_even_enabled", False)))
    target_enabled = (body.target_enabled if body.target_enabled is not None
                      else bool(prior("target_enabled", False)))
    trail_reference = str(body.trail_reference if body.trail_reference is not None
                          else prior("trail_reference", "CLOSE"))
    long_trail = body.long_trail_percent if body.long_trail_percent is not None else Decimal(str(prior("long_trail_percent", "1")))
    short_trail = body.short_trail_percent if body.short_trail_percent is not None else Decimal(str(prior("short_trail_percent", "1")))
    long_stage2 = body.long_trail_stage2_percent if body.long_trail_stage2_percent is not None else Decimal(str(prior("long_trail_stage2_percent", "0.5")))
    short_stage2 = body.short_trail_stage2_percent if body.short_trail_stage2_percent is not None else Decimal(str(prior("short_trail_stage2_percent", "0.5")))
    trail_activation = body.trail_activation_percent if body.trail_activation_percent is not None else Decimal(str(prior("trail_activation_percent", "0")))
    stage2_activation = body.trail_stage2_activation_percent if body.trail_stage2_activation_percent is not None else Decimal(str(prior("trail_stage2_activation_percent", "1")))
    break_even_percent = body.break_even_percent if body.break_even_percent is not None else Decimal(str(prior("break_even_percent", "1")))
    target_percent = body.target_percent if body.target_percent is not None else Decimal(str(prior("target_percent", "1")))
    try:
        policy = DeskSettings(size_mode=body.size_mode, quantity=body.quantity,
            capital_per_stock=body.capital_per_stock, trigger_mode=body.trigger_mode,
            stop_mode=body.stop_mode, stop_percent=body.stop_percent,
            eod_time=body.eod_time, orb_minutes=orb_minutes,
            trailing_candle_minutes=trailing_minutes,
            fixed_stop_enabled=fixed_enabled, opposite_orb_stop_enabled=orb_enabled,
            long_stop_percent=long_stop, short_stop_percent=short_stop,
            trailing_stop_enabled=trailing_enabled,
            long_trail_percent=long_trail,
            short_trail_percent=short_trail,
            trail_stage_enabled=trail_stage_enabled,
            long_trail_stage2_percent=long_stage2,
            short_trail_stage2_percent=short_stage2,
            trail_activation_percent=trail_activation,
            trail_stage2_activation_percent=stage2_activation,
            trail_reference=trail_reference,
            break_even_enabled=break_even_enabled,
            break_even_percent=break_even_percent,
            target_enabled=target_enabled, target_percent=target_percent,
            same_candle_rule=body.same_candle_rule).validate()
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    legacy_stop_mode = ("PERCENT" if fixed_enabled else
                        "ORB_HIGH_LOW" if orb_enabled else "OFF")
    saved = {"size_mode": policy.size_mode, "quantity": policy.quantity,
             "capital_per_stock": str(policy.capital_per_stock), "trigger_mode": policy.trigger_mode,
             "stop_mode": legacy_stop_mode, "stop_percent": str(policy.stop_percent),
             "eod_time": policy.eod_time, "orb_minutes": policy.orb_minutes,
             "trailing_candle_minutes": policy.trailing_candle_minutes,
             "fixed_stop_enabled": fixed_enabled,
             "opposite_orb_stop_enabled": orb_enabled,
             "long_stop_percent": str(long_stop), "short_stop_percent": str(short_stop),
             "trailing_stop_enabled": policy.trailing_stop_enabled,
             "long_trail_percent": str(policy.long_trail_percent),
             "short_trail_percent": str(policy.short_trail_percent),
             "trail_stage_enabled": policy.trail_stage_enabled,
             "long_trail_stage2_percent": str(policy.long_trail_stage2_percent),
             "short_trail_stage2_percent": str(policy.short_trail_stage2_percent),
             "trail_activation_percent": str(policy.trail_activation_percent),
             "trail_stage2_activation_percent": str(policy.trail_stage2_activation_percent),
             "trail_reference": policy.trail_reference,
             "break_even_enabled": policy.break_even_enabled,
             "break_even_percent": str(policy.break_even_percent),
             "target_enabled": policy.target_enabled,
             "target_percent": str(policy.target_percent),
             "same_candle_rule": policy.same_candle_rule}
    try:
        db.update_settings(saved)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None
    if execution_runtime:
        execution_runtime.invalidate_settings_cache()
    previous_orb = int(previous_settings.get("orb_minutes", 1))
    if session_coordinator is not None and previous_orb != policy.orb_minutes:
        current = db.session(current_day())
        if current.get("locked") and current.get("mapping"):
            try:
                session_coordinator.refresh_opening_ranges()
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.settings", stage="orb_refresh",
                          error=exc, retry_count=0, final_outcome="REFRESH_RETRY_REQUIRED")
    return {"saved": True, "settings": saved}


@app.post("/api/positions/{position_id}/close", dependencies=[Depends(require_login), Depends(require_origin)])
def close_open_position(position_id: str):
    db = _ledger()
    day = current_day()
    rows = _state_call(db, "list_positions", default=[])
    target = next((dict(row) for row in rows
                   if isinstance(row, dict) and str(row.get("position_id")) == position_id), None)
    if target is None:
        raise HTTPException(404, "Open position not found")
    if execution_runtime is None:
        raise HTTPException(503, "Execution runtime is not connected")
    if dhan is None or not getattr(dhan, "authenticated", False):
        raise HTTPException(503, "Dhan is not authenticated")
    existing = _state_call(db, "position_exit_intent", position_id, default=None)
    if isinstance(existing, dict):
        existing_status = str(existing.get("status") or "").upper()
        if existing_status not in {"REJECTED", "EXIT_FAILED", "BLOCKED_BEFORE_SEND"}:
            raise HTTPException(
                409, f"An exit for this position is already {existing_status or 'in progress'}")
    closer = getattr(execution_runtime, "manual_close", None)
    if not callable(closer):
        raise HTTPException(503, "Manual close is unavailable")
    readiness = runtime_readiness()
    failed = [key for key in ("dhan_authenticated", "ledger_healthy")
              if readiness.get(key) is not True]
    if failed:
        _safe_record_event(db, day, "MANUAL_CLOSE_BLOCKED", {
            "position_id": position_id, "symbol": target.get("symbol"),
            "intent_id": None, "failed_gates": failed})
        raise HTTPException(409, "Exit blocked by readiness gates: " + ", ".join(failed))
    _safe_record_event(db, day, "MANUAL_CLOSE_REQUESTED", {
        "position_id": position_id, "symbol": target.get("symbol"),
        "direction": target.get("direction"), "quantity": target.get("quantity")})
    try:
        result = closer(position_id, target)
    except Exception as exc:
        log_event(logger, logging.ERROR, "dhan.order", symbol=target.get("symbol"),
                  stage="manual_close", error=exc, retry_count=0,
                  final_outcome="FAILED")
        raise HTTPException(503, "Manual close dispatch failed: " + type(exc).__name__) from None
    if not isinstance(result, dict):
        raise HTTPException(503, "Manual close returned an invalid response")
    status = str(result.get("status") or "UNKNOWN").upper()
    if status == "NOT_FOUND":
        raise HTTPException(404, "Open position not found")
    if status == "INVALID_POSITION":
        raise HTTPException(422, "Position is missing required broker fields")
    if status == "DUPLICATE_OR_ALREADY_RESERVED":
        raise HTTPException(409, "An exit is already reserved for this position")
    if status == "BACKPRESSURE":
        raise HTTPException(429, "Order queue is full; retry shortly")
    if status == "ERROR":
        raise HTTPException(503, "Manual close dispatch failed")
    if status == "BLOCKED":
        failed = result.get("failed_gates") or []
        failed = [str(gate) for gate in failed] if isinstance(failed, list) else []
        _safe_record_event(db, day, "MANUAL_CLOSE_BLOCKED", {
            "position_id": position_id, "symbol": target.get("symbol"),
            "intent_id": result.get("intent_id"), "failed_gates": failed})
        detail = ", ".join(failed) if failed else "readiness checks"
        raise HTTPException(409, "Exit blocked by readiness gates: " + detail)
    payload = {
        "submitted": status in {"QUEUED", "ACKNOWLEDGED"},
        "queued": status == "QUEUED",
        "broker_acknowledged": status == "ACKNOWLEDGED",
        "reconciled": False,
        "terminal": False,
        "position_id": position_id,
        "symbol": target.get("symbol"),
        "status": status,
        "intent_id": result.get("intent_id"),
        "broker_order_id": result.get("broker_order_id"),
        "attempts": result.get("attempts"),
        "requires_reconciliation": status == "SUBMISSION_UNKNOWN",
        "message": ("Exit order acknowledged by Dhan; position remains open until broker "
                    "reconciliation confirms the terminal fill."),
    }
    if status == "QUEUED":
        payload["message"] = ("Exit order queued for Dhan submission; the position remains "
                              "open until broker reconciliation confirms the terminal fill.")
    if status == "REJECTED":
        _safe_record_event(db, day, "MANUAL_CLOSE_REJECTED", {
            "position_id": position_id, "symbol": target.get("symbol"),
            "intent_id": result.get("intent_id"), "attempts": result.get("attempts")})
        raise HTTPException(502, "Broker rejected the exit order; the position remains open")
    if status == "SUBMISSION_UNKNOWN":
        payload["message"] = ("Exit submission outcome is unknown; the position remains open "
                              "until broker books reconcile it.")
        _safe_record_event(db, day, "MANUAL_CLOSE_UNKNOWN", {
            "position_id": position_id, "symbol": target.get("symbol"),
            "intent_id": result.get("intent_id")})
        return JSONResponse(status_code=202, content=payload)
    _safe_record_event(db, day, "MANUAL_CLOSE_DISPATCHED", {
        "position_id": position_id, "symbol": target.get("symbol"),
        "intent_id": result.get("intent_id"), "status": status})
    return payload


@app.put("/api/live/control", dependencies=[Depends(require_login), Depends(require_origin)])
def put_live_control(body: SwitchBody):
    # The switch records operator intent; readiness gates are enforced on every
    # entry submission by the execution runtime. Allow arming before the session
    # list and market feed are ready so preparation can complete after locking.
    _ledger().set_control(body.enabled)
    outcome = "ENABLED" if body.enabled else "DISABLED"
    log_event(logger, logging.INFO, "dhan.control", stage="live_switch",
              retry_count=0, final_outcome=outcome)
    if body.enabled:
        return {"live_switch": True, "readiness": runtime_readiness()}
    return {"live_switch": False}
