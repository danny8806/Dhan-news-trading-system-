"""Fail-closed Dhan entry/exit coordinator; broker I/O is injected."""
from __future__ import annotations

import hashlib
import logging
import os
import threading
from time import monotonic
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, fields, replace
from datetime import date, datetime, time, timezone, timedelta
from decimal import Decimal, InvalidOperation
from typing import Callable
from zoneinfo import ZoneInfo

from dhan_desk_v2.domain import DeskSettings, compatible_exit_time, orb_cross, quantity_for
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.opening_range import extract_closed_candles
from dhan_desk_v2.dhan_api import DhanOrderRejectedError
from dhan_desk_v2.observability import log_event
from dhan_desk_v2.risk import (exit_reason, initial_protective_stop,
                               percentage_target, update_from_completed_candle)

IST=ZoneInfo("Asia/Kolkata")
logger=logging.getLogger(__name__)
ENTRY_WINDOW_START=time(9,16)
ENTRY_WINDOW_END=time(9,30)
CANDLE_CLOSE_FETCH_DELAY_SECONDS=1
# These are deliberately limited to gates this service can verify locally.
# Network/IP allow-list and research/account-book freshness checks were never
# implemented by the application and therefore must not be advertised as gates.
# Only authentication and the operator live switch are global entry gates.
# Mapping and opening range are overlaid per symbol at dispatch time. Feed
# freshness, market-window reporting, and ledger health must not let one
# symbol—or a non-entry infrastructure check—block another symbol's entry.
REQUIRED_ENTRY_GATES=("dhan_authenticated","mapping_fresh",
    "opening_candle_complete","live_switch")
REQUIRED_EXIT_GATES=("dhan_authenticated","ledger_healthy")
REQUIRED_EOD_EXIT_GATES=("dhan_authenticated","ledger_healthy")
ENTRY_MAX_ATTEMPTS=2
EXIT_MAX_ATTEMPTS=2

def _order_worker_count() -> int:
    try:
        configured = int(os.environ.get("DHAN_ORDER_WORKERS", "25"))
    except ValueError:
        configured = 25
    return max(1, min(25, configured))

def _order_queue_limit() -> int:
    try:
        configured = int(os.environ.get("DHAN_ORDER_QUEUE_SIZE", "1024"))
    except ValueError:
        configured = 1024
    return max(1, min(10000, configured))

def _stale_tick_seconds() -> float:
    try:
        configured = float(os.environ.get("DHAN_STALE_TICK_SECONDS", "90"))
    except ValueError:
        configured = 90.0
    return max(1.0, min(3600.0, configured))

MAX_FUTURE_TICK_SKEW_SECONDS = 5.0


@dataclass(frozen=True)
class Position:
    position_id: str
    session_date: date
    symbol: str
    security_id: str
    direction: str
    quantity: int
    average_fill: Decimal
    opening_high: Decimal
    opening_low: Decimal
    stop_price: Decimal | None
    favorable_extreme: Decimal | None = None
    trail_stage: int = 0
    target_price: Decimal | None = None
    initial_stop_price: Decimal | None = None
    risk_settings: dict = field(default_factory=dict)
    entry_bar_index: int | None = None
    entry_at: str | None = None
    last_processed_candle: str | None = None


class DhanExecutionRuntime:
    """Serialize decisions per symbol and atomically reserve every intent.

    `store` must persist intent reservations before the single broker call.
    An exception after dispatch is always SUBMISSION_UNKNOWN; this class never
    retries a write. Broker books must resolve it before another entry/exit.
    """
    def __init__(self, *, broker, store, readiness: Callable[[],dict],
                 settings: Callable[[],DeskSettings], clock=lambda:datetime.now(IST),
                 async_orders: bool = False, candle_fetcher=None):
        self.broker=broker
        self.store=store
        self.readiness=readiness
        self.settings_provider=settings
        self.clock=clock
        self.candle_fetcher=candle_fetcher
        self._trail_fetch_pool = (ThreadPoolExecutor(max_workers=5,
            thread_name_prefix="dhan-v2-trail-fetch") if callable(candle_fetcher) else None)
        self._guard=threading.RLock()
        self._previous:dict[str,Decimal]={}
        self._last_tick_meta:dict[str,tuple[int,datetime]]={}
        self._ranges:dict[str,dict]={}
        self._mappings:dict[str,dict]={}
        self._mapping_by_id:dict[str,str]={}
        self._signals:dict[str,dict]={}
        self._positions:dict[str,Position]={}
        self._candle_retry: dict[str, tuple[float, int]] = {}
        self._candle_pool = (ThreadPoolExecutor(max_workers=1, thread_name_prefix="dhan-v2-trail")
                             if async_orders and callable(candle_fetcher) else None)
        self._candle_future = None
        self._candle_fetch_cursor=0
        self._settings_cache:DeskSettings|None=None
        self._closed=threading.Event()
        self._worker_errors:list[str]=[]
        self._inflight:set[str]=set()
        self._stale_ticks=0
        self._invalid_ticks=0
        self._backpressure_events=0
        self._order_workers = _order_worker_count()
        self._order_queue_limit = _order_queue_limit()
        self._order_pool=(ThreadPoolExecutor(max_workers=self._order_workers,
            thread_name_prefix="dhan-v2-order") if async_orders else None)
        if self._order_pool is not None:
            warmers=[self._order_pool.submit(lambda: None) for _ in range(self._order_workers)]
            for future in warmers:
                future.result(timeout=2)

    @staticmethod
    def _validated_mapping_by_id(mappings: dict) -> tuple[dict[str,dict], dict[str,str]]:
        cleaned: dict[str,dict] = {}
        by_id: dict[str,str] = {}
        for symbol, row in (mappings or {}).items():
            if not isinstance(row, dict):
                raise ValueError(f"Dhan mapping for {symbol} is malformed")
            security_id = str(row.get("security_id", "")).strip()
            if not security_id.isdecimal() or int(security_id) <= 0:
                raise ValueError(f"Dhan mapping for {symbol} has an invalid security_id")
            if security_id in by_id and by_id[security_id] != symbol:
                raise ValueError(
                    f"Duplicate Dhan security_id mapping for {by_id[security_id]} and {symbol}")
            cleaned[str(symbol)] = dict(row)
            by_id[security_id] = str(symbol)
        return cleaned, by_id

    def _include_position_mappings(self, positions) -> None:
        """Keep carried positions addressable by ticks even off-selection.

        Open positions are live risk carried across sessions; their symbol and
        security id must remain mapped for stop/EOD evaluation and manual
        close even after the new session configured a different CSV list.
        Caller must hold ``self._guard``.
        """
        for position in positions:
            symbol = str(getattr(position, "symbol", "") or "")
            security_id = str(getattr(position, "security_id", "") or "").strip()
            if not symbol or not security_id:
                continue
            if security_id not in self._mapping_by_id:
                self._mapping_by_id[security_id] = symbol
            if symbol not in self._mappings:
                self._mappings[symbol] = {"symbol": symbol, "security_id": security_id}

    def load_session(self, session_date:date, signals:list[dict], mappings:dict,
                     opening_ranges:dict[str,dict]|None=None) -> None:
        cleaned_mappings, mapping_by_id = self._validated_mapping_by_id(mappings)
        with self._guard:
            self._signals={x["symbol"]:dict(x) for x in signals}
            self._mappings=cleaned_mappings
            self._mapping_by_id=mapping_by_id
            self._ranges=dict(opening_ranges or {})
            # ``None`` asks the ledger for every open position, including one
            # carried overnight from an earlier session that has not been
            # reconciled away yet.
            positions=list(self.store.open_positions(None))
            self._include_position_mappings(positions)
            self._positions={p.symbol:p for p in positions}
            self._settings_cache=None
            self._previous.clear()
            self._last_tick_meta.clear()
            self._candle_retry.clear()
            self._candle_fetch_cursor=0
            self._session_date=session_date
        log_event(logger, logging.INFO, "dhan.session.loaded", stage="session_load",
                  retry_count=0, final_outcome="LOADED", signals=len(self._signals),
                  mappings=len(self._mappings), session_date=session_date.isoformat())

    def reset_session(self, session_date: date) -> None:
        """Drop active selection state for a reset target without losing risk state.

        Open positions are never deleted from memory by a scheduled/selection
        reset. Mappings for symbols with live positions are retained so stop
        and EOD exits can still be evaluated, while new-entry state is cleared.
        A newer in-memory session is protected from an older delayed reset.
        """
        with self._guard:
            active = getattr(self, "_session_date", None)
            if active is not None and active > session_date:
                log_event(logger, logging.INFO, "dhan.session.reset", stage="session_reset",
                          retry_count=0, final_outcome="SKIPPED_NEWER_SESSION",
                          session_date=session_date.isoformat())
                return
            protected = {p.symbol for p in self._positions.values() if p.quantity}
            keep_mappings = {symbol: dict(self._mappings[symbol])
                             for symbol in protected if symbol in self._mappings}
            self._signals.clear()
            self._ranges.clear()
            self._previous.clear()
            self._last_tick_meta.clear()
            self._mappings = keep_mappings
            self._mapping_by_id = {str(row["security_id"]): symbol
                                   for symbol, row in keep_mappings.items()}
            # Deliberately preserve self._positions: open broker-confirmed
            # positions are live risk and are owned by broker reconciliation.
            # Keep their originating session date too so a later refresh reads
            # the same ledger rows instead of dropping live risk.
            self._settings_cache = None
            self._session_date = (active if protected and active is not None
                                  else session_date)
        log_event(logger, logging.INFO, "dhan.session.reset", stage="session_reset",
                  retry_count=0,
                  final_outcome="RESET_WITH_PROTECTED_POSITIONS" if protected else "RESET",
                  protected_positions=len(protected), session_date=session_date.isoformat())

    def set_opening_range(self, symbol:str, opening_range:dict) -> None:
        """Publish one validated opening range without resetting tick state."""
        with self._guard:
            self._ranges[symbol]=dict(opening_range)

    def invalidate_settings_cache(self) -> None:
        """Make the next decision reload settings after a dashboard update."""
        with self._guard:
            self._settings_cache=None

    def latest_ticks(self) -> dict[str, dict]:
        """Return the latest accepted in-memory price per mapped symbol."""
        with self._guard:
            output: dict[str, dict] = {}
            for symbol, price in self._previous.items():
                meta = self._last_tick_meta.get(symbol)
                output[symbol] = {
                    "price": float(price),
                    "received_at": meta[1].isoformat() if meta else None,
                    "generation": meta[0] if meta else None,
                }
            return output

    def refresh_positions(self) -> None:
        """Refresh the hot position cache after broker-book reconciliation."""
        with self._guard:
            positions=list(self.store.open_positions(None))
            self._include_position_mappings(positions)
            self._positions={p.symbol:p for p in positions}

    def _settings(self) -> DeskSettings:
        if self._settings_cache is None:
            self._settings_cache=self.settings_provider().validate()
        return self._settings_cache

    @staticmethod
    def _all_passed(checks:dict, required:tuple[str,...]) -> bool:
        return all(checks.get(key) is True for key in required)

    def _intent_id(self, kind:str, session:date, key:str) -> str:
        return hashlib.sha256(f"dhan-desk-v2:{session}:{kind}:{key}".encode()).hexdigest()

    @staticmethod
    def _in_entry_window(at: datetime, session: date, settings: DeskSettings) -> bool:
        opening = datetime.combine(session, time(9, 15), IST)
        start = opening + timedelta(minutes=settings.orb_minutes)
        cutoff = min(ENTRY_WINDOW_END, time.fromisoformat(settings.eod_time))
        return at.date() == session and start.time() <= at.time() < cutoff

    @staticmethod
    def _settings_snapshot(settings: DeskSettings) -> dict:
        snapshot = {}
        for item in fields(DeskSettings):
            value = getattr(settings, item.name)
            snapshot[item.name] = str(value) if isinstance(value, Decimal) else value
        return snapshot

    def _dispatch(self, *, kind:str, session:date, symbol:str, security_id:str,
                  direction:str, quantity:int, position_id:str|None=None,
                  reason:str|None=None, entry_context:dict|None=None) -> dict:
        if self._order_pool is None:
            return self._submit(kind=kind, session=session, symbol=symbol,
                security_id=security_id, direction=direction, quantity=quantity,
                position_id=position_id, reason=reason, entry_context=entry_context)
        intent_id=self._intent_id(kind,session,position_id or symbol)
        if self._closed.is_set():
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="order_queue", error="RuntimeStopping", retry_count=0,
                      final_outcome="BLOCKED_RUNTIME_STOPPING", intent_type=kind)
            return {"status":"BLOCKED","reason":"runtime_stopping","intent_id":intent_id}
        with self._guard:
            if intent_id in self._inflight:
                log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                          stage="order_queue", retry_count=0,
                          final_outcome="DUPLICATE_OR_ALREADY_RESERVED", intent_type=kind)
                return {"status":"DUPLICATE_OR_ALREADY_RESERVED","intent_id":intent_id}
            if len(self._inflight) >= self._order_queue_limit:
                self._backpressure_events += 1
                log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                          stage="order_queue", error="OrderQueueFull", retry_count=0,
                          final_outcome="BACKPRESSURE", intent_type=kind,
                          queue_limit=self._order_queue_limit)
                return {"status":"BACKPRESSURE","reason":"order_queue_full",
                        "intent_id":intent_id}
            self._inflight.add(intent_id)
        try:
            future=self._order_pool.submit(self._submit, kind=kind, session=session,
                symbol=symbol, security_id=security_id, direction=direction,
                quantity=quantity, position_id=position_id, reason=reason,
                entry_context=entry_context)
        except Exception as exc:
            with self._guard:
                self._inflight.discard(intent_id)
            log_event(logger, logging.ERROR, "dhan.order", symbol=symbol,
                      stage="order_queue", error=exc, retry_count=0,
                      final_outcome="QUEUE_SUBMIT_FAILED", intent_type=kind)
            return {"status":"ERROR","reason":"order_queue_submit_failed",
                    "intent_id":intent_id}
        future.add_done_callback(
            lambda done, _intent=intent_id, _symbol=symbol, _kind=kind:
            self._on_order_done(done, _intent, _symbol, _kind))
        return {"status":"QUEUED","intent_id":intent_id}

    def _on_order_done(self, future, intent_id: str, symbol: str, kind: str) -> None:
        with self._guard:
            self._inflight.discard(intent_id)
        try:
            error=future.exception()
        except CancelledError as exc:
            error=exc
        except Exception as exc:
            error=exc
        if error is not None:
            detail=type(error).__name__
            with self._guard:
                self._worker_errors.append(detail)
                self._worker_errors=self._worker_errors[-20:]
            log_event(logger, logging.ERROR, "dhan.order", symbol=symbol,
                      stage="order_worker", error=error, retry_count=0,
                      final_outcome="CANCELLED" if isinstance(error, CancelledError)
                      else "WORKER_ERROR", intent_type=kind)
            return
        try:
            result=future.result()
        except Exception as exc:
            result={"status":"ERROR","error":type(exc).__name__}
        status=str(result.get("status","UNKNOWN")) if isinstance(result,dict) else "UNKNOWN"
        attempts=int(result.get("attempts",0) or 0) if isinstance(result,dict) else 0
        success=status in {"ACKNOWLEDGED","FILLED","QUEUED"}
        log_event(logger, logging.INFO if success else logging.WARNING, "dhan.order",
                  symbol=symbol, stage="order_worker", retry_count=attempts,
                  final_outcome=status, intent_type=kind)

    def worker_errors(self) -> list[str]:
        with self._guard:
            return list(self._worker_errors)

    def telemetry(self) -> dict:
        with self._guard:
            return {"inflight_orders": len(self._inflight),
                    "order_queue_limit": self._order_queue_limit,
                    "order_workers": self._order_workers,
                    "backpressure_events": self._backpressure_events,
                    "stale_ticks": self._stale_ticks,
                    "invalid_ticks": self._invalid_ticks,
                    "worker_errors": list(self._worker_errors)}

    def _submit(self, *, kind:str, session:date, symbol:str, security_id:str,
                direction:str, quantity:int, position_id:str|None=None,
                reason:str|None=None, entry_context:dict|None=None,
                reserved_exit:dict|None=None) -> dict:
        arguments = dict(kind=kind, session=session, symbol=symbol,
            security_id=security_id, direction=direction, quantity=quantity,
            position_id=position_id, reason=reason, entry_context=entry_context,
            reserved_exit=reserved_exit)
        locker = getattr(self.store, "eod_exit_lock", None)
        if kind == "EXIT" and reason == "EOD" and reserved_exit is None and locker:
            # A slow original POST must finish before recovery can replace it.
            # The same database lock also protects separate app processes.
            intent_id = self._intent_id(kind, session, position_id or symbol)
            with locker(intent_id) as owned:
                if not owned:
                    return {"status":"DUPLICATE_OR_ALREADY_RESERVED", "intent_id":intent_id}
                return self._submit_order(**arguments)
        return self._submit_order(**arguments)

    def _submit_order(self, *, kind:str, session:date, symbol:str, security_id:str,
                direction:str, quantity:int, position_id:str|None=None,
                reason:str|None=None, entry_context:dict|None=None,
                reserved_exit:dict|None=None) -> dict:
        intent_id=self._intent_id(kind,session,position_id or symbol)
        correlation_id="dd2"+intent_id[:27]
        if reserved_exit is not None:
            if kind != "EXIT" or reason != "EOD" or reserved_exit["intent_id"] != intent_id:
                raise ValueError("Invalid reserved EOD replacement")
            correlation_id = reserved_exit["correlation_id"]
        record={"intent_id":intent_id,"correlation_id":correlation_id,
            "intent_type":kind,"session_date":session.isoformat(),"symbol":symbol,
            "security_id":security_id,"direction":direction,"quantity":quantity,
            "position_id":position_id,"status":"RESERVED","reason":reason}
        if entry_context is not None:
            record["entry_context"] = entry_context
        if kind == "EXIT" and reason == "EOD":
            record["eod_recovery"] = True
        if reserved_exit is None and not self.store.reserve_intent(record):
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="order_reserve", retry_count=0,
                      final_outcome="DUPLICATE_OR_ALREADY_RESERVED", intent_type=kind)
            return {"status":"DUPLICATE_OR_ALREADY_RESERVED","intent_id":intent_id}
        checks=self.readiness()
        # Mapping and opening-range readiness are per-symbol. A failed symbol
        # must not inherit the aggregate false state and block healthy symbols.
        # Global gates remain shared and are enforced for every entry.
        if kind == "ENTRY":
            per_symbol = checks.get("symbol_readiness", {}).get(symbol)
            if isinstance(per_symbol, dict):
                checks = {**checks, **per_symbol}
        required=(REQUIRED_ENTRY_GATES if kind=="ENTRY" else
                  REQUIRED_EOD_EXIT_GATES if reason=="EOD" else REQUIRED_EXIT_GATES)
        if not self._all_passed(checks,required):
            failed=[k for k in required if checks.get(k) is not True]
            state = "EXIT_RECOVERY" if reserved_exit is not None else "BLOCKED_BEFORE_SEND"
            self.store.update_intent(intent_id,state,{"failed_gates":failed,
                **({"known_unsent": True} if reserved_exit is not None else {})})
            log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                      stage="order_gates", error="ReadinessGateFailed", retry_count=0,
                      final_outcome="BLOCKED_BEFORE_SEND", intent_type=kind,
                      failed_gates=",".join(failed))
            return {"status":"BLOCKED","intent_id":intent_id,"failed_gates":failed}
        if kind=="ENTRY" and self._closed.is_set():
            self.store.update_intent(intent_id,"BLOCKED_BEFORE_SEND",{"reason":"runtime_stopping"})
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="order_gates", error="RuntimeStopping", retry_count=0,
                      final_outcome="BLOCKED_BEFORE_SEND", intent_type=kind)
            return {"status":"BLOCKED","intent_id":intent_id}
        attempts=ENTRY_MAX_ATTEMPTS if kind=="ENTRY" else EXIT_MAX_ATTEMPTS
        for attempt in range(1, attempts + 1):
            if entry_context is not None:
                try:
                    with self._guard:
                        settings = self._settings()
                        mapping = self._mappings.get(symbol) or {}
                        orb = self._ranges.get(symbol) or {}
                        allowed = (not self._closed.is_set()
                            and getattr(self, "_session_date", None) == session
                            and self._in_entry_window(self.clock().astimezone(IST), session, settings)
                            and str(mapping.get("security_id")).strip() == security_id
                            and self._signals.get(symbol, {}).get("direction") == entry_context["signal"]
                            and str(orb.get("high")) == entry_context["opening_high"]
                            and str(orb.get("low")) == entry_context["opening_low"]
                            and self._settings_snapshot(settings) == entry_context["settings"])
                    if allowed and attempt > 1:
                        latest = self.readiness()
                        symbol_checks = latest.get("symbol_readiness", {}).get(symbol, {})
                        allowed = self._all_passed({**latest, **symbol_checks}, REQUIRED_ENTRY_GATES)
                except Exception as exc:
                    log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                        stage="entry_policy_recheck", error=exc, retry_count=attempt - 1,
                        final_outcome="BLOCKED_BEFORE_SEND")
                    allowed = False
                if not allowed:
                    self.store.update_intent(intent_id, "BLOCKED_BEFORE_SEND",
                        {"reason": "entry_window_or_settings_changed"})
                    return {"status": "BLOCKED", "intent_id": intent_id,
                            "reason": "entry_window_or_settings_changed"}
            self.store.update_intent(intent_id,"SUBMITTING",{
                "attempt":attempt, "submitted_at": self.clock().astimezone(IST).isoformat(),
                **({"known_unsent":False} if reserved_exit is not None else {})})
            try:
                result=self.broker.market_order(security_id=security_id,direction=direction,
                    quantity=quantity,correlation_id=correlation_id)
            except DhanOrderRejectedError as exc:
                if attempt < attempts:
                    self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"retrying":True})
                    log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                              stage="broker_order", error=exc, retry_count=attempt,
                              final_outcome="REJECTED_RETRY", intent_type=kind)
                    continue
                self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"reconcile_required":False})
                log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                          stage="broker_order", error=exc, retry_count=attempt,
                          final_outcome="REJECTED", intent_type=kind)
                return {"status":"REJECTED","intent_id":intent_id,"attempts":attempt}
            except Exception as exc:
                self.store.update_intent(intent_id,"SUBMISSION_UNKNOWN",{"attempt":attempt,"reconcile_required":True})
                log_event(logger, logging.ERROR, "dhan.order", symbol=symbol,
                          stage="broker_order", error=exc, retry_count=attempt,
                          final_outcome="SUBMISSION_UNKNOWN", intent_type=kind)
                return {"status":"SUBMISSION_UNKNOWN","intent_id":intent_id,"attempts":attempt}
            order_id = ""
            status = ""
            if isinstance(result, dict):
                raw_order_id = result.get("orderId") or result.get("order_id") or ""
                if (isinstance(raw_order_id, (str, int))
                        and not isinstance(raw_order_id, bool)):
                    order_id = str(raw_order_id).strip()
                status = str(result.get("orderStatus") or result.get("status") or "").upper()
            if status in {"REJECTED", "FAILED"}:
                if attempt < attempts:
                    self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"retrying":True})
                    log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                              stage="broker_order", error="BrokerRejected", retry_count=attempt,
                              final_outcome="REJECTED_RETRY", intent_type=kind)
                    continue
                self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"reconcile_required":False})
                log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                          stage="broker_order", error="BrokerRejected", retry_count=attempt,
                          final_outcome="REJECTED", intent_type=kind)
                return {"status":"REJECTED","intent_id":intent_id,"attempts":attempt}
            if not order_id:
                self.store.update_intent(intent_id,"SUBMISSION_UNKNOWN",{"attempt":attempt,"reconcile_required":True})
                log_event(logger, logging.ERROR, "dhan.order", symbol=symbol,
                          stage="broker_order", error="MalformedOrderResponse",
                          retry_count=attempt, final_outcome="SUBMISSION_UNKNOWN",
                          intent_type=kind)
                return {"status":"SUBMISSION_UNKNOWN","intent_id":intent_id,"attempts":attempt}
            self.store.update_intent(intent_id,"ACKNOWLEDGED",{"broker_order_id":order_id,"attempt":attempt})
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="broker_order", retry_count=attempt,
                      final_outcome="ACKNOWLEDGED", intent_type=kind)
            return {"status":"ACKNOWLEDGED","intent_id":intent_id,"broker_order_id":order_id,"attempts":attempt}
        raise AssertionError("order attempt loop did not return")

    def _symbol_hint(self, security_id) -> str:
        raw = "-" if security_id in (None, "") else str(security_id)
        if raw == "-":
            return raw
        with self._guard:
            return self._mapping_by_id.get(raw, raw)

    def _position_settings(self, position: Position) -> DeskSettings:
        """Use the fill-time settings snapshot; legacy positions use current settings."""
        if position.risk_settings:
            return self._snapshot_settings(position.risk_settings, DeskSettings())
        return self._settings()

    @staticmethod
    def _snapshot_settings(snapshot: dict, current: DeskSettings) -> DeskSettings:
        if not snapshot:
            return current
        values = {}
        for item in fields(DeskSettings):
            if item.name in snapshot:
                raw = snapshot[item.name]
                if item.name in {"capital_per_stock", "stop_percent", "long_stop_percent",
                        "short_stop_percent", "long_trail_percent", "short_trail_percent",
                        "long_trail_stage2_percent", "short_trail_stage2_percent",
                        "trail_activation_percent", "trail_stage2_activation_percent",
                        "break_even_percent", "target_percent"} and raw is not None:
                    raw = Decimal(str(raw))
                values[item.name] = raw
            else:
                values[item.name] = getattr(current, item.name)
        values["eod_time"] = compatible_exit_time(values["eod_time"])
        return DeskSettings(**values).validate()

    @staticmethod
    def _tick_size(mapping: dict | None) -> Decimal:
        try:
            value = Decimal(str((mapping or {}).get("tick_size", "0.05")))
        except (InvalidOperation, TypeError, ValueError):
            return Decimal("0.05")
        return value if value.is_finite() and value > 0 else Decimal("0.05")

    @staticmethod
    def _parse_candle_stamp(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value))
        except (TypeError, ValueError):
            return None
        return parsed.astimezone(IST) if parsed.tzinfo else parsed.replace(tzinfo=IST)

    def _process_closed_candles(self, now: datetime) -> list[dict]:
        """Process each complete Dhan candle once; failures never advance state."""
        if not callable(self.candle_fetcher):
            return []
        with self._guard:
            active = []
            for position in self._positions.values():
                if not position.quantity:
                    continue
                try:
                    config = self._position_settings(position)
                except Exception as exc:
                    log_event(logger, logging.ERROR, "dhan.trailing", symbol=position.symbol,
                              stage="position_settings", error=exc, retry_count=0,
                              final_outcome="ISOLATED")
                    continue
                if (position.session_date == now.date() and position.entry_at
                        and now.time() < time.fromisoformat(config.eod_time)
                        and (config.trailing_stop_enabled or config.break_even_enabled)):
                    active.append((position, config))
            if not active:
                return []
            cursor = self._candle_fetch_cursor % len(active)
            ordered = active[cursor:] + active[:cursor]
            selected = []
            for offset, (position, config) in enumerate(ordered):
                interval = config.trailing_candle_minutes or config.orb_minutes
                step = timedelta(minutes=interval)
                opening = datetime.combine(position.session_date, time(9, 15), IST)
                entry = self._parse_candle_stamp(position.entry_at)
                if entry is None:
                    continue
                # Include the bucket containing a real partial-minute fill.
                # Its completed close is known after entry; rounding up skips
                # that first close and loses the correct favourable reference.
                first_start = opening + max(0, (entry - opening) // step) * step
                last = self._parse_candle_stamp(position.last_processed_candle)
                expected = last + step if last else first_start
                if now < expected + step + timedelta(seconds=CANDLE_CLOSE_FETCH_DELAY_SECONDS):
                    continue
                retry_at, failures = self._candle_retry.get(position.position_id, (0, 0))
                if monotonic() < retry_at:
                    continue
                selected.append((position, config, expected, failures))
                self._candle_fetch_cursor = (cursor + offset + 1) % len(active)
        results = []
        requests = {}
        for position, config, expected, failures in selected:
            if self._closed.is_set():
                break
            future = self._trail_fetch_pool.submit(self.candle_fetcher,
                position.security_id, position.session_date.isoformat(), interval=1)
            requests[future] = (position, config, expected, failures)
        for future in as_completed(requests):
            position, config, expected, failures = requests[future]
            interval = config.trailing_candle_minutes or config.orb_minutes
            try:
                payload = future.result()
                if self._closed.is_set():
                    break
                candles = extract_closed_candles(payload, position.session_date,
                    now, interval, grace_seconds=CANDLE_CLOSE_FETCH_DELAY_SECONDS)
                step = timedelta(minutes=interval)
                by_start = {self._parse_candle_stamp(bar["start"]): bar for bar in candles}
                while expected + step + timedelta(seconds=CANDLE_CLOSE_FETCH_DELAY_SECONDS) <= now:
                    candle = by_start.get(expected)
                    if candle is None:
                        raise ValueError("Expected completed candle is missing or stale")
                    with self._guard:
                        live = self._positions.get(position.symbol)
                        if live != position:
                            break
                        stored_tick = ({"tick_size": live.risk_settings["tick_size"]}
                            if "tick_size" in live.risk_settings else self._mappings.get(position.symbol))
                        state = update_from_completed_candle(
                            direction=live.direction, fill=live.average_fill,
                            current_stop=live.stop_price,
                            favorable_extreme=live.favorable_extreme,
                            trail_stage=live.trail_stage,
                            high=candle["high"], low=candle["low"], close=candle["close"],
                            settings=config,
                            tick_size=self._tick_size(stored_tick))
                        updated = replace(live, stop_price=state.stop_price,
                            favorable_extreme=state.favorable_extreme,
                            trail_stage=state.trail_stage,
                            last_processed_candle=candle["start"])
                        persist = getattr(self.store, "update_position_state", None)
                        if callable(persist):
                            persist(updated.position_id, updated.stop_price,
                                updated.favorable_extreme, updated.trail_stage,
                                updated.entry_bar_index, updated.last_processed_candle,
                                updated.entry_at)
                        self._positions[position.symbol] = updated
                        position = updated
                        expected += step
                    log_event(logger, logging.INFO, "dhan.trailing", symbol=position.symbol,
                        stage="closed_candle_processed", retry_count=0,
                        final_outcome="STOP_UPDATED", stop_price=str(state.stop_price),
                        stop_mode=" + ".join(name for name, enabled in (
                            ("FIXED_SL", config.fixed_stop_enabled),
                            ("OPPOSITE_ORB", config.opposite_orb_stop_enabled),
                            ("TRAILING", config.trailing_stop_enabled),
                            ("BREAKEVEN", config.break_even_enabled)) if enabled) or "OFF",
                        trail_stage=state.trail_stage,
                        candle_start=candle["start"], candle_close=str(candle["close"]))
                    results.append({"symbol": position.symbol, "status": "UPDATED",
                        "stop_price": state.stop_price, "trail_stage": state.trail_stage,
                        "last_processed_candle": candle["start"]})
                self._candle_retry.pop(position.position_id, None)
            except Exception as exc:
                failures += 1
                self._candle_retry[position.position_id] = (
                    monotonic() + min(15, 2 ** min(failures - 1, 4)), failures)
                log_event(logger, logging.WARNING, "dhan.trailing", symbol=position.symbol,
                          stage="candle_fetch_or_process", error=exc, retry_count=failures,
                          final_outcome="RETRY_NEXT_TIMER",
                          last_processed_candle=position.last_processed_candle)
                results.append({"symbol": position.symbol, "status": "RETRY",
                                "last_processed_candle": position.last_processed_candle,
                                "error": type(exc).__name__})
        return results

    def on_tick(self, tick:Tick) -> list[dict]:
        results=[]
        entry_candidate=None
        exit_candidates=[]
        now=self.clock().astimezone(IST)
        raw_security_id=getattr(tick,"security_id",None)
        try:
            current=Decimal(str(tick.price))
        except Exception as exc:
            with self._guard:
                self._invalid_ticks += 1
            log_event(logger, logging.WARNING, "dhan.tick",
                      symbol=self._symbol_hint(raw_security_id), stage="tick_validate",
                      error=exc, retry_count=0, final_outcome="IGNORED_INVALID_PRICE")
            return results
        if not current.is_finite() or current <= 0:
            with self._guard:
                self._invalid_ticks += 1
            log_event(logger, logging.WARNING, "dhan.tick",
                      symbol=self._symbol_hint(raw_security_id), stage="tick_validate",
                      error="NonFiniteOrNonPositivePrice", retry_count=0,
                      final_outcome="IGNORED_INVALID_PRICE")
            return results
        now_utc=now.astimezone(timezone.utc)
        try:
            received=getattr(tick,"received_at",None)
            if received is not None and not isinstance(received, datetime):
                raise TypeError("Tick received_at must be a datetime")
            if received is not None:
                received_utc=(received.astimezone(timezone.utc) if received.tzinfo
                              else received.replace(tzinfo=timezone.utc))
                age=(now_utc-received_utc).total_seconds()
                if age>_stale_tick_seconds() or age < -MAX_FUTURE_TICK_SKEW_SECONDS:
                    with self._guard:
                        self._stale_ticks += 1
                    log_event(logger, logging.WARNING, "dhan.tick",
                              symbol=self._symbol_hint(raw_security_id),
                              stage="tick_stale", error="StaleTick", retry_count=0,
                              final_outcome="IGNORED_STALE", age_seconds=round(age, 3))
                    return results
        except Exception as exc:
            with self._guard:
                self._invalid_ticks += 1
            log_event(logger, logging.WARNING, "dhan.tick",
                      symbol=self._symbol_hint(raw_security_id), stage="tick_validate",
                      error=exc, retry_count=0, final_outcome="IGNORED_INVALID_TIMESTAMP")
            return results
        symbol=None
        try:
            security_id=str(raw_security_id) if raw_security_id is not None else ""
            generation=getattr(tick,"generation",0)
            with self._guard:
                symbol=self._mapping_by_id.get(security_id)
                if not symbol:
                    return results
                received_dt=(received.astimezone(timezone.utc) if received is not None
                             and received.tzinfo else
                             received.replace(tzinfo=timezone.utc) if received is not None
                             else now_utc)
                prior_meta=self._last_tick_meta.get(symbol)
                previous=self._previous.get(symbol)
                if (prior_meta is None or prior_meta[0]!=generation
                        or (received_dt-prior_meta[1]).total_seconds()>5):
                    previous=None
                self._previous[symbol]=current
                self._last_tick_meta[symbol]=(generation,received_dt)
                signal=self._signals.get(symbol)
                orb=self._ranges.get(symbol)
                position=self._positions.get(symbol)
                market_at = getattr(tick, "exchange_time", None)
                if not isinstance(market_at, datetime):
                    market_at = now
                market_at = market_at.astimezone(IST) if market_at.tzinfo else market_at.replace(tzinfo=timezone.utc).astimezone(IST)
                has_open_position=bool(position and position.quantity)
                if signal and orb and not has_open_position and previous is not None:
                    settings = self._settings()
                else:
                    settings = None
                if (settings is not None and int(orb.get("minutes", 1)) == settings.orb_minutes
                        and self._in_entry_window(market_at, self._session_date, settings)
                        and self._in_entry_window(now, self._session_date, settings)):
                    direction=orb_cross(previous=previous,current=current,
                        high=Decimal(str(orb["high"])),low=Decimal(str(orb["low"])),
                        signal_direction=signal["direction"],trigger_mode=settings.trigger_mode)
                    if direction:
                        quantity=quantity_for(current,settings)
                        if quantity>0:
                            entry_candidate={"session":self._session_date,"symbol":symbol,
                                "security_id":str(tick.security_id),"direction":direction,
                                "quantity":quantity,
                                "entry_context":{"settings": self._settings_snapshot(settings),
                                    "opening_high": str(orb["high"]), "opening_low": str(orb["low"]),
                                    "signal": signal["direction"],
                                    "tick_size": str(self._tick_size(self._mappings.get(symbol)))}}
                for pos in self._positions.values():
                    if pos.symbol!=symbol or not pos.quantity:
                        continue
                    should_exit=False
                    reason=""
                    position_settings = self._position_settings(pos)
                    pos = self._positions.get(symbol, pos)
                    triggered = exit_reason(direction=pos.direction, price=current,
                        stop=pos.stop_price, target=pos.target_price)
                    if triggered:
                        should_exit=True
                        reason=triggered
                    if market_at.time()>=time.fromisoformat(position_settings.eod_time):
                        should_exit=True
                        reason="EOD"
                    if should_exit:
                        exit_candidates.append((pos,reason))
        except Exception as exc:
            # A malformed range/stop or transient settings failure for one
            # symbol must not abort other symbols or kill the feed callback.
            log_event(logger, logging.ERROR, "dhan.tick",
                      symbol=symbol or self._symbol_hint(raw_security_id), stage="tick_signal",
                      error=exc, retry_count=0, final_outcome="ISOLATED")
            return results
        # Never hold the shared quote-state lock across broker network I/O.
        if entry_candidate:
            try:
                results.append(self._dispatch(kind="ENTRY",**entry_candidate))
            except Exception as exc:
                log_event(logger, logging.ERROR, "dhan.order",
                          symbol=entry_candidate.get("symbol"), stage="entry_dispatch",
                          error=exc, retry_count=0, final_outcome="ISOLATED")
                results.append({"status":"ERROR","symbol":entry_candidate.get("symbol"),
                                "error":type(exc).__name__})
        for pos,reason in exit_candidates:
            try:
                result=self._dispatch(kind="EXIT",session=pos.session_date,symbol=pos.symbol,
                    security_id=pos.security_id,direction="SHORT" if pos.direction=="LONG" else "LONG",
                    quantity=pos.quantity,position_id=pos.position_id,reason=reason)
                result["reason"]=reason
                results.append(result)
            except Exception as exc:
                log_event(logger, logging.ERROR, "dhan.order", symbol=pos.symbol,
                          stage="exit_dispatch", error=exc, retry_count=0,
                          final_outcome="ISOLATED", reason=reason)
                results.append({"status":"ERROR","symbol":pos.symbol,"reason":reason,
                                "error":type(exc).__name__})
        return results

    def on_timer(self) -> list[dict]:
        """Run completed-candle risk updates and scheduled exits without tick dependency."""
        now=self.clock().astimezone(IST)
        try:
            with self._guard:
                positions=list(self._positions.values())
                if positions and all(not pos.risk_settings for pos in positions):
                    self._settings()
        except Exception as exc:
            log_event(logger, logging.ERROR, "dhan.timer", stage="eod_timer",
                      error=exc, retry_count=0, final_outcome="ISOLATED")
            return []
        results=[]
        for pos in positions:
            if not pos.quantity:
                continue
            try:
                with self._guard:
                    position_settings = self._position_settings(pos)
                if now.time() < time.fromisoformat(position_settings.eod_time):
                    continue
                result=self._dispatch(kind="EXIT",session=pos.session_date,symbol=pos.symbol,
                    security_id=pos.security_id,direction="SHORT" if pos.direction=="LONG" else "LONG",
                    quantity=pos.quantity,position_id=pos.position_id,reason="EOD")
                result["reason"]="EOD"
                results.append(result)
            except Exception as exc:
                log_event(logger, logging.ERROR, "dhan.order", symbol=pos.symbol,
                          stage="eod_exit_dispatch", error=exc, retry_count=0,
                          final_outcome="ISOLATED", reason="EOD")
                results.append({"status":"ERROR","symbol":pos.symbol,"reason":"EOD",
                                "error":type(exc).__name__})
        if self._candle_pool is None:
            results.extend(self._process_closed_candles(now))
        else:
            with self._guard:
                if not self._closed.is_set() and (
                        self._candle_future is None or self._candle_future.done()):
                    self._candle_future = self._candle_pool.submit(self._process_closed_candles, now)
        return results

    def manual_close(self, position_id: str, fallback: dict | None = None) -> dict:
        """Dispatch a broker-routed exit for an operator-selected live position.

        This only creates/reserves the durable exit intent and submits the
        broker order.  The position is never deleted here; reconciliation must
        observe a terminal broker fill before the ledger archives it.
        """
        with self._guard:
            live = next((p for p in self._positions.values()
                         if p.position_id == position_id), None)
        if live is not None:
            if live.quantity <= 0:
                return {"status": "NOT_FOUND", "position_id": position_id}
            return self._dispatch(kind="EXIT", session=live.session_date,
                symbol=live.symbol, security_id=live.security_id,
                direction="SHORT" if live.direction == "LONG" else "LONG",
                quantity=live.quantity, position_id=live.position_id,
                reason="MANUAL")
        if not fallback:
            return {"status": "NOT_FOUND", "position_id": position_id}
        try:
            session = date.fromisoformat(str(fallback["session_date"]))
            symbol = str(fallback["symbol"])
            security_id = str(fallback["security_id"])
            direction = str(fallback["direction"]).upper()
            quantity = int(fallback["quantity"])
        except (KeyError, TypeError, ValueError):
            return {"status": "INVALID_POSITION", "position_id": position_id}
        if (not symbol or not security_id or direction not in {"LONG", "SHORT"}
                or quantity <= 0):
            return {"status": "INVALID_POSITION", "position_id": position_id}
        return self._dispatch(kind="EXIT", session=session, symbol=symbol,
            security_id=security_id,
            direction="SHORT" if direction == "LONG" else "LONG",
            quantity=quantity, position_id=position_id, reason="MANUAL")

    def confirm_fill(self, *, intent_id:str, position_id:str, session_date:date,
                     symbol:str, security_id:str, direction:str, quantity:int,
                     average_fill:Decimal, opening_high:Decimal, opening_low:Decimal,
                     intent_status:str = "FILLED", intent_detail:dict | None = None,
                     entry_context:dict | None = None) -> Position:
        with self._guard:
            return self._confirm_fill(intent_id=intent_id, position_id=position_id,
                session_date=session_date, symbol=symbol, security_id=security_id,
                direction=direction, quantity=quantity, average_fill=average_fill,
                opening_high=opening_high, opening_low=opening_low,
                intent_status=intent_status, intent_detail=intent_detail,
                entry_context=entry_context)

    def _confirm_fill(self, *, intent_id, position_id, session_date, symbol,
                      security_id, direction, quantity, average_fill, opening_high,
                      opening_low, intent_status, intent_detail, entry_context) -> Position:
        def positive_finite(value) -> Decimal | None:
            try:
                parsed = (value if isinstance(value, Decimal)
                          else Decimal(str(value)))
            except (InvalidOperation, TypeError, ValueError):
                return None
            return parsed if parsed.is_finite() and parsed > 0 else None

        fill = positive_finite(average_fill)
        high = positive_finite(opening_high)
        low = positive_finite(opening_low)
        if (not isinstance(quantity, int) or isinstance(quantity, bool)
                or quantity <= 0 or direction not in {"LONG", "SHORT"}
                or fill is None or high is None or low is None or high <= low):
            raise ValueError("Only broker-confirmed positive fills can create a position")
        previous = self._positions.get(symbol)
        if previous is not None and previous.position_id != position_id:
            previous = None
        entry_context = entry_context or {}
        saved_policy = (previous.risk_settings if previous is not None
                        else entry_context.get("settings")) or {}
        defaults = DeskSettings() if saved_policy else self._settings()
        settings = self._snapshot_settings(saved_policy, defaults)
        tick = saved_policy.get("tick_size") or entry_context.get("tick_size")
        mapping = {"tick_size": tick} if tick is not None else self._mappings.get(symbol, {})
        tick_size = self._tick_size(mapping)
        fixed_enabled = (settings.fixed_stop_enabled if settings.fixed_stop_enabled is not None
                         else settings.stop_mode == "PERCENT")
        orb_enabled = (settings.opposite_orb_stop_enabled if settings.opposite_orb_stop_enabled is not None
                       else settings.stop_mode == "ORB_HIGH_LOW")
        stop = initial_protective_stop(direction=direction, fill=fill,
            opening_high=high, opening_low=low, settings=settings, tick_size=tick_size)
        target = (percentage_target(direction=direction, fill=fill,
                   percent=settings.target_percent, tick_size=tick_size)
                  if settings.target_enabled else None)
        snapshot = self._settings_snapshot(settings)
        snapshot["tick_size"] = str(tick_size)
        snapshot["fixed_stop_enabled"] = fixed_enabled
        snapshot["opposite_orb_stop_enabled"] = orb_enabled
        now = self.clock().astimezone(IST)
        entry_index = max(0, int((now.hour * 60 + now.minute - 9 * 60 - 15)))
        position=Position(position_id,session_date,symbol,security_id,direction,quantity,
            fill,high,low,stop,fill if settings.trailing_stop_enabled else None,
            0,  # Trailing stage advances only after a completed candle.
            target,stop,snapshot,entry_index,
            now.isoformat(),None)
        if previous is not None:
            stops = [price for price in (stop, previous.stop_price) if price is not None]
            tighter = max if direction == "LONG" else min
            position = replace(position, stop_price=tighter(stops) if stops else None,
                favorable_extreme=previous.favorable_extreme,
                trail_stage=previous.trail_stage, entry_at=previous.entry_at,
                entry_bar_index=previous.entry_bar_index,
                last_processed_candle=previous.last_processed_candle,
                initial_stop_price=previous.initial_stop_price)
        self.store.confirm_position(intent_id,position)
        if intent_status != "FILLED":
            self.store.update_intent(intent_id, intent_status,
                {"filled_quantity": quantity, **(intent_detail or {})})
        self._positions[symbol]=position
        log_event(logger, logging.INFO, "dhan.position", symbol=symbol,
                  stage="fill_confirm", retry_count=0,
                  final_outcome=intent_status, quantity=quantity)
        return position

    def stop(self) -> None:
        with self._guard:
            self._closed.set()
        if self._candle_pool is not None:
            self._candle_pool.shutdown(wait=True, cancel_futures=True)
        if self._trail_fetch_pool is not None:
            self._trail_fetch_pool.shutdown(wait=True, cancel_futures=True)
        if self._order_pool is not None:
            self._order_pool.shutdown(wait=True, cancel_futures=False)
