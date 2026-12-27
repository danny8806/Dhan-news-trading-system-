"""Fail-closed Dhan entry/exit coordinator; broker I/O is injected."""
from __future__ import annotations

import hashlib
import logging
import os
import threading
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from typing import Callable
from zoneinfo import ZoneInfo

from dhan_desk_v2.domain import DeskSettings, orb_cross, quantity_for, stop_price
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.dhan_api import DhanOrderRejectedError
from dhan_desk_v2.observability import log_event

IST=ZoneInfo("Asia/Kolkata")
logger=logging.getLogger(__name__)
ENTRY_WINDOW_START=time(9,16)
ENTRY_WINDOW_END=time(9,30)
# These are deliberately limited to gates this service can verify locally.
# Network/IP allow-list and research/account-book freshness checks were never
# implemented by the application and therefore must not be advertised as gates.
# Only authentication and the operator live switch are global entry gates.
# Mapping and opening range are overlaid per symbol at dispatch time. Feed
# freshness, market-window reporting, and ledger health must not let one
# symbol—or a non-entry infrastructure check—block another symbol's entry.
REQUIRED_ENTRY_GATES=("dhan_authenticated","mapping_fresh",
    "opening_candle_complete","live_switch")
# Exit and scheduled EOD dispatch are independent per position.  A ledger
# health/readiness failure must not prevent another symbol from being closed;
# the broker call and reconciliation path handle that symbol's failure.
REQUIRED_EXIT_GATES=("dhan_authenticated",)
REQUIRED_EOD_EXIT_GATES=("dhan_authenticated",)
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
    target_price: Decimal | None = None
    initial_stop_price: Decimal | None = None


class DhanExecutionRuntime:
    """Serialize decisions per symbol and atomically reserve every intent.

    `store` must persist intent reservations before the single broker call.
    An exception after dispatch is always SUBMISSION_UNKNOWN; this class never
    retries a write. Broker books must resolve it before another entry/exit.
    """
    def __init__(self, *, broker, store, readiness: Callable[[],dict],
                 settings: Callable[[],DeskSettings], clock=lambda:datetime.now(IST),
                 async_orders: bool = False):
        self.broker=broker
        self.store=store
        self.readiness=readiness
        self.settings_provider=settings
        self.clock=clock
        self._guard=threading.RLock()
        self._previous:dict[str,Decimal]={}
        self._last_tick_meta:dict[str,tuple[int,datetime]]={}
        self._last_market_time:dict[str,datetime]={}
        self._ranges:dict[str,dict]={}
        self._mappings:dict[str,dict]={}
        self._mapping_by_id:dict[str,str]={}
        self._signals:dict[str,dict]={}
        self._positions:dict[str,Position]={}
        self._trail_candles:dict[str,tuple[int,Decimal,Decimal,Decimal]]={}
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
            if "tick_size" in row:
                try:
                    tick_size = Decimal(str(row["tick_size"]))
                except (InvalidOperation, ValueError):
                    raise ValueError(f"Dhan mapping for {symbol} has an invalid tick_size") from None
                if not tick_size.is_finite() or tick_size <= 0:
                    raise ValueError(f"Dhan mapping for {symbol} has an invalid tick_size")
            if security_id in by_id and by_id[security_id] != symbol:
                raise ValueError(
                    f"Duplicate Dhan security_id mapping for {by_id[security_id]} and {symbol}")
            cleaned[str(symbol)] = dict(row)
            if "tick_size" in row:
                cleaned[str(symbol)]["tick_size"] = str(tick_size)
            by_id[security_id] = str(symbol)
        return cleaned, by_id

    def load_session(self, session_date:date, signals:list[dict], mappings:dict,
                     opening_ranges:dict[str,dict]|None=None) -> None:
        cleaned_mappings, mapping_by_id = self._validated_mapping_by_id(mappings)
        with self._guard:
            self._signals={x["symbol"]:dict(x) for x in signals}
            self._mappings=cleaned_mappings
            self._mapping_by_id=mapping_by_id
            self._ranges=dict(opening_ranges or {})
            self._positions={p.symbol:p for p in self.store.open_positions(session_date)}
            self._settings_cache=None
            self._previous.clear()
            self._last_tick_meta.clear()
            self._last_market_time.clear()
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
            self._last_market_time.clear()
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

    def refresh_positions(self) -> None:
        """Refresh the hot position cache after broker-book reconciliation."""
        with self._guard:
            session=getattr(self,"_session_date",None)
            if session is not None:
                self._positions={p.symbol:p for p in self.store.open_positions(session)}

    def _settings(self) -> DeskSettings:
        if self._settings_cache is None:
            self._settings_cache=self.settings_provider().validate()
        return self._settings_cache

    @staticmethod
    def _all_passed(checks:dict, required:tuple[str,...]) -> bool:
        return all(checks.get(key) is True for key in required)

    def _intent_id(self, kind:str, session:date, key:str) -> str:
        return hashlib.sha256(f"dhan-desk-v2:{session}:{kind}:{key}".encode()).hexdigest()

    def _dispatch(self, *, kind:str, session:date, symbol:str, security_id:str,
                  direction:str, quantity:int, position_id:str|None=None,
                  reason:str|None=None) -> dict:
        if self._order_pool is None:
            return self._submit(kind=kind, session=session, symbol=symbol,
                security_id=security_id, direction=direction, quantity=quantity,
                position_id=position_id, reason=reason)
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
                quantity=quantity, position_id=position_id, reason=reason)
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
                reason:str|None=None) -> dict:
        intent_id=self._intent_id(kind,session,position_id or symbol)
        correlation_id="dd2"+intent_id[:27]
        record={"intent_id":intent_id,"correlation_id":correlation_id,
            "intent_type":kind,"session_date":session.isoformat(),"symbol":symbol,
            "security_id":security_id,"direction":direction,"quantity":quantity,
            "position_id":position_id,"status":"RESERVED"}
        if not self.store.reserve_intent(record):
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="order_reserve", retry_count=0,
                      final_outcome="DUPLICATE_OR_ALREADY_RESERVED", intent_type=kind)
            return {"status":"DUPLICATE_OR_ALREADY_RESERVED","intent_id":intent_id}
        checks=self.readiness()
        # Mapping and opening-range readiness are per-symbol. A failed symbol
        # must not inherit the aggregate false state and block healthy symbols.
        # Global gates (authentication, ledger, feed, window, live switch)
        # remain shared and are still enforced for every entry.
        if kind == "ENTRY":
            per_symbol = checks.get("symbol_readiness", {}).get(symbol)
            if isinstance(per_symbol, dict):
                checks = {**checks, **per_symbol}
        required=(REQUIRED_ENTRY_GATES if kind=="ENTRY" else
                  REQUIRED_EOD_EXIT_GATES if reason=="EOD" else REQUIRED_EXIT_GATES)
        if not self._all_passed(checks,required):
            failed=[k for k in required if checks.get(k) is not True]
            self.store.update_intent(intent_id,"BLOCKED_BEFORE_SEND",{"failed_gates":failed})
            log_event(logger, logging.WARNING, "dhan.order", symbol=symbol,
                      stage="order_gates", error="ReadinessGateFailed", retry_count=0,
                      final_outcome="BLOCKED_BEFORE_SEND", intent_type=kind,
                      failed_gates=",".join(failed))
            return {"status":"BLOCKED","intent_id":intent_id}
        if kind=="ENTRY" and self._closed.is_set():
            self.store.update_intent(intent_id,"BLOCKED_BEFORE_SEND",{"reason":"runtime_stopping"})
            log_event(logger, logging.INFO, "dhan.order", symbol=symbol,
                      stage="order_gates", error="RuntimeStopping", retry_count=0,
                      final_outcome="BLOCKED_BEFORE_SEND", intent_type=kind)
            return {"status":"BLOCKED","intent_id":intent_id}
        attempts=ENTRY_MAX_ATTEMPTS if kind=="ENTRY" else EXIT_MAX_ATTEMPTS
        self.store.update_intent(intent_id,"SUBMITTING",{"attempt":1})
        for attempt in range(1, attempts + 1):
            try:
                result=self.broker.market_order(security_id=security_id,direction=direction,
                    quantity=quantity,correlation_id=correlation_id)
            except DhanOrderRejectedError as exc:
                if attempt < attempts:
                    self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"retrying":True})
                    self.store.update_intent(intent_id,"SUBMITTING",{"attempt":attempt + 1})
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
            order_id=str(result.get("orderId") or result.get("order_id") or "") if isinstance(result,dict) else ""
            status=str(result.get("orderStatus") or result.get("status") or "").upper() if isinstance(result,dict) else ""
            if not order_id and status in {"REJECTED","FAILED"}:
                if attempt < attempts:
                    self.store.update_intent(intent_id,"REJECTED",{"attempt":attempt,"retrying":True})
                    self.store.update_intent(intent_id,"SUBMITTING",{"attempt":attempt + 1})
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
        try:
            exchange_at=getattr(tick,"exchange_time",None)
            if not isinstance(exchange_at,datetime):
                raise TypeError("Tick exchange_time must be a datetime")
            market_at=(exchange_at.astimezone(IST) if exchange_at.tzinfo else
                       exchange_at.replace(tzinfo=timezone.utc).astimezone(IST))
        except Exception as exc:
            with self._guard:
                self._invalid_ticks += 1
            log_event(logger,logging.WARNING,"dhan.tick",
                      symbol=self._symbol_hint(raw_security_id),stage="tick_validate",
                      error=exc,retry_count=0,final_outcome="IGNORED_INVALID_TIMESTAMP")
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
                prior_market_at=self._last_market_time.get(symbol)
                previous=self._previous.get(symbol)
                if prior_market_at is not None and market_at < prior_market_at:
                    return results
                if (prior_meta is None or prior_meta[0]!=generation
                        or (received_dt-prior_meta[1]).total_seconds()>5):
                    previous=None
                self._previous[symbol]=current
                self._last_tick_meta[symbol]=(generation,received_dt)
                self._last_market_time[symbol]=market_at
                signal=self._signals.get(symbol)
                orb=self._ranges.get(symbol)
                settings=self._settings()
                position=self._positions.get(symbol)
                has_open_position=bool(position and position.quantity)
                requested_orb_minutes=(settings.orb_custom_minutes if settings.orb_minutes==0
                                       else settings.orb_minutes)
                range_matches=(orb is not None and
                    int(orb.get("minutes",1))==requested_orb_minutes)
                in_entry_window=(time.fromisoformat(settings.entry_start)<=market_at.time()
                    and (market_at.time()<=time.fromisoformat(settings.entry_end)
                         if settings.entry_end_inclusive
                         else market_at.time()<time.fromisoformat(settings.entry_end)))
                previous_in_window=(prior_market_at is not None and
                    time.fromisoformat(settings.entry_start)<=prior_market_at.time()
                    and (prior_market_at.time()<=time.fromisoformat(settings.entry_end)
                         if settings.entry_end_inclusive
                         else prior_market_at.time()<time.fromisoformat(settings.entry_end)))
                if (signal and range_matches and not has_open_position and previous is not None
                        and in_entry_window and previous_in_window):
                    direction=orb_cross(previous=previous,current=current,
                        high=Decimal(str(orb["high"])),low=Decimal(str(orb["low"])),
                        signal_direction=signal["direction"],trigger_mode=settings.trigger_mode)
                    if direction:
                        quantity=quantity_for(current,settings)
                        if quantity>0:
                            entry_candidate={"session":self._session_date,"symbol":symbol,
                                "security_id":str(tick.security_id),"direction":direction,
                                "quantity":quantity}
                for pos in self._positions.values():
                    if pos.symbol!=symbol or not pos.quantity:
                        continue
                    should_exit=False
                    reason=""
                    # Keep the persisted initial stop in the ratchet even if a
                    # prior state write stored only the active stop.  The
                    # opposite ORB boundary joins the ratchet when the user
                    # enables the trail/ORB combination.
                    stop_candidates=[pos.stop_price,pos.initial_stop_price]
                    if settings.trail_enabled and settings.trail_with_orb:
                        stop_candidates.append(pos.opening_low if pos.direction=="LONG"
                                               else pos.opening_high)
                    valid_stops=[value for value in stop_candidates if value is not None]
                    active_stop=(max(valid_stops) if pos.direction=="LONG" and valid_stops
                                 else min(valid_stops) if valid_stops else None)
                    if settings.trail_enabled or settings.break_even_enabled:
                        extreme=pos.favorable_extreme or pos.average_fill
                        trail_ref=settings.trail_reference
                        update_extreme=None
                        if trail_ref=="TICK":
                            update_extreme=current
                        else:
                            frame=settings.trail_custom_minutes if settings.trail_minutes==0 else settings.trail_minutes
                            minute_index=(market_at.hour*60+market_at.minute-9*60-15)//frame
                            bar=self._trail_candles.get(pos.symbol)
                            if bar is None or bar[0]!=minute_index:
                                if bar is not None:
                                    update_extreme=(bar[1] if pos.direction=="LONG" else bar[2]) if trail_ref=="HIGH_LOW" else bar[3]
                                self._trail_candles[pos.symbol]=(minute_index,current,current,current)
                            else:
                                self._trail_candles[pos.symbol]=(minute_index,max(bar[1],current),min(bar[2],current),current)
                        if update_extreme is not None:
                            extreme=max(extreme,update_extreme) if pos.direction=="LONG" else min(extreme,update_extreme)
                        be_extreme=max(pos.favorable_extreme or pos.average_fill,current) if pos.direction=="LONG" else min(pos.favorable_extreme or pos.average_fill,current)
                        be_favorable=((be_extreme-pos.average_fill)/pos.average_fill*100
                                      if pos.direction=="LONG" else
                                      (pos.average_fill-be_extreme)/pos.average_fill*100)
                        favorable=(extreme-pos.average_fill)/pos.average_fill*100 if pos.direction=="LONG" else (pos.average_fill-extreme)/pos.average_fill*100
                        activated=(settings.trail_activation=="IMMEDIATE" or favorable>=settings.trail_activation_percent)
                        if settings.trail_enabled and activated:
                            pct=settings.long_trail_percent if pos.direction=="LONG" else settings.short_trail_percent
                            candidate=extreme*(Decimal(1)-pct/100 if pos.direction=="LONG" else Decimal(1)+pct/100)
                            if settings.trail_with_orb:
                                boundary=pos.opening_low if pos.direction=="LONG" else pos.opening_high
                                candidate=max(candidate,boundary) if pos.direction=="LONG" else min(candidate,boundary)
                            tick=Decimal(str(self._mappings.get(pos.symbol, {}).get("tick_size", "0.05")))
                            rounding=ROUND_CEILING if pos.direction=="LONG" else ROUND_FLOOR
                            candidate=(candidate/tick).to_integral_value(rounding=rounding)*tick
                            active_stop=(max(x for x in (active_stop,candidate) if x is not None) if pos.direction=="LONG" else min(x for x in (active_stop,candidate) if x is not None))
                        if settings.break_even_enabled and be_favorable>=settings.break_even_percent:
                            be=pos.average_fill
                            active_stop=(max(x for x in (active_stop,be) if x is not None) if pos.direction=="LONG" else min(x for x in (active_stop,be) if x is not None))
                        updated=Position(**{**pos.__dict__,"favorable_extreme":extreme,"stop_price":active_stop})
                        self._positions[pos.symbol]=updated
                        if hasattr(self.store,"update_position_state"):
                            self.store.update_position_state(pos.position_id, active_stop, extreme)
                        if active_stop!=pos.stop_price:
                            log_event(logger,logging.INFO,"dhan.stop.update",symbol=pos.symbol,stage="tick_trail",retry_count=0,final_outcome="TIGHTENED",side=pos.direction,reference_price=str(extreme),stop_price=str(active_stop),timestamp=now.isoformat())
                        pos=updated
                    stop_hit=(active_stop is not None and
                        (current<=active_stop if pos.direction=="LONG" else current>=active_stop))
                    target_hit=(pos.target_price is not None and
                        (current>=pos.target_price if pos.direction=="LONG" else current<=pos.target_price))
                    # EOD is the hard session boundary and takes precedence over
                    # market-price exits on a tick received at or after it.
                    # Before EOD, stop/target collisions use the configured
                    # same-candle assumption, then the optional timed exit.
                    if now.time()>=time.fromisoformat(settings.eod_time):
                        should_exit=True
                        reason="EOD"
                    elif stop_hit and target_hit:
                        should_exit=True
                        reason=("STOP_LOSS" if settings.same_candle_rule=="STOP_FIRST" else "TARGET")
                    elif stop_hit:
                        should_exit=True
                        reason="STOP_LOSS"
                    elif target_hit:
                        should_exit=True
                        reason="TARGET"
                    elif (settings.timed_exit and
                          now.time()>=time.fromisoformat(settings.timed_exit)):
                        should_exit=True
                        reason="TIMED_EXIT"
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
        """Run scheduled exits even when no market ticks arrive at EOD."""
        now=self.clock().astimezone(IST)
        try:
            with self._guard:
                session=getattr(self,"_session_date",None)
                settings=self._settings()
                if session is None:
                    return []
                positions=list(self._positions.values())
        except Exception as exc:
            log_event(logger, logging.ERROR, "dhan.timer", stage="eod_timer",
                      error=exc, retry_count=0, final_outcome="ISOLATED")
            return []
        results=[]
        for pos in positions:
            if not pos.quantity:
                continue
            reason=("EOD" if now.time()>=time.fromisoformat(settings.eod_time) else
                    "TIMED_EXIT" if settings.timed_exit and now.time()>=time.fromisoformat(settings.timed_exit) else None)
            if reason is None:
                continue
            try:
                result=self._dispatch(kind="EXIT",session=pos.session_date,symbol=pos.symbol,
                    security_id=pos.security_id,direction="SHORT" if pos.direction=="LONG" else "LONG",
                    quantity=pos.quantity,position_id=pos.position_id,reason=reason)
                result["reason"]=reason
                results.append(result)
            except Exception as exc:
                log_event(logger, logging.ERROR, "dhan.order", symbol=pos.symbol,
                          stage="eod_exit_dispatch", error=exc, retry_count=0,
                          final_outcome="ISOLATED", reason=reason)
                results.append({"status":"ERROR","symbol":pos.symbol,"reason":reason,
                                "error":type(exc).__name__})
        return results

    def confirm_fill(self, *, intent_id:str, position_id:str, session_date:date,
                     symbol:str, security_id:str, direction:str, quantity:int,
                     average_fill:Decimal, opening_high:Decimal, opening_low:Decimal,
                     intent_status:str = "FILLED", intent_detail:dict | None = None) -> Position:
        if (not isinstance(quantity,int) or isinstance(quantity,bool) or quantity<=0
                or direction not in {"LONG","SHORT"}
                or not all(isinstance(x,Decimal) and x.is_finite() and x>0
                           for x in (average_fill,opening_high,opening_low))
                or opening_low>=opening_high):
            raise ValueError("Only broker-confirmed positive fills can create a position")
        settings=self._settings()
        tick_size=Decimal(str(self._mappings.get(symbol, {}).get("tick_size", "0.05")))
        stop=stop_price(direction=direction,fill=average_fill,mode=settings.stop_mode,
            percent=settings.stop_percent,long_percent=settings.long_stop_percent,
            short_percent=settings.short_stop_percent,orb_high=opening_high,orb_low=opening_low,
            tick_size=tick_size)
        target=(average_fill*(Decimal(1)+settings.target_percent/100 if direction=="LONG" else Decimal(1)-settings.target_percent/100) if settings.target_enabled else None)
        position=Position(position_id,session_date,symbol,security_id,direction,quantity,
            average_fill,opening_high,opening_low,stop,average_fill,target,stop)
        self.store.confirm_position(intent_id,position)
        if intent_status != "FILLED":
            self.store.update_intent(intent_id, intent_status,
                {"filled_quantity": quantity, **(intent_detail or {})})
        with self._guard:
            self._positions[symbol]=position
        log_event(logger, logging.INFO, "dhan.position", symbol=symbol,
                  stage="fill_confirm", retry_count=0,
                  final_outcome=intent_status, quantity=quantity)
        return position

    def stop(self) -> None:
        self._closed.set()
        if self._order_pool is not None:
            self._order_pool.shutdown(wait=True, cancel_futures=False)
