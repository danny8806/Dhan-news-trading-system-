"""Fail-closed Dhan entry/exit coordinator; broker I/O is injected."""
from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Callable
from zoneinfo import ZoneInfo

from dhan_desk_v2.domain import DeskSettings, orb_cross, quantity_for, stop_price
from dhan_desk_v2.market_feed import Tick

IST=ZoneInfo("Asia/Kolkata")
ENTRY_WINDOW_START=time(9,16)
ENTRY_WINDOW_END=time(9,30)
# These are deliberately limited to gates this service can verify locally.
# Network/IP allow-list and research/account-book freshness checks were never
# implemented by the application and therefore must not be advertised as gates.
REQUIRED_ENTRY_GATES=("dhan_authenticated","ledger_healthy","mapping_fresh",
    "opening_candle_complete","market_feed_fresh","market_window","live_switch")
REQUIRED_EXIT_GATES=("dhan_authenticated","ledger_healthy")
REQUIRED_EOD_EXIT_GATES=("dhan_authenticated","ledger_healthy")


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


class DhanExecutionRuntime:
    """Serialize decisions per symbol and atomically reserve every intent.

    `store` must persist intent reservations before the single broker call.
    An exception after dispatch is always SUBMISSION_UNKNOWN; this class never
    retries a write. Broker books must resolve it before another entry/exit.
    """
    def __init__(self, *, broker, store, readiness: Callable[[],dict],
                 settings: Callable[[],DeskSettings], clock=lambda:datetime.now(IST)):
        self.broker=broker
        self.store=store
        self.readiness=readiness
        self.settings_provider=settings
        self.clock=clock
        self._guard=threading.RLock()
        self._previous:dict[str,Decimal]={}
        self._last_tick_meta:dict[str,tuple[int,datetime]]={}
        self._ranges:dict[str,dict]={}
        self._mappings:dict[str,dict]={}
        self._signals:dict[str,dict]={}
        self._closed=threading.Event()

    def load_session(self, session_date:date, signals:list[dict], mappings:dict,
                     opening_ranges:dict[str,dict]|None=None) -> None:
        with self._guard:
            self._signals={x["symbol"]:dict(x) for x in signals}
            self._mappings=dict(mappings)
            self._ranges=dict(opening_ranges or {})
            self._previous.clear()
            self._last_tick_meta.clear()
            self._session_date=session_date

    def set_opening_range(self, symbol:str, opening_range:dict) -> None:
        """Publish one validated opening range without resetting tick state."""
        with self._guard:
            self._ranges[symbol]=dict(opening_range)

    @staticmethod
    def _all_passed(checks:dict, required:tuple[str,...]) -> bool:
        return all(checks.get(key) is True for key in required)

    def _intent_id(self, kind:str, session:date, key:str) -> str:
        return hashlib.sha256(f"dhan-desk-v2:{session}:{kind}:{key}".encode()).hexdigest()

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
            return {"status":"DUPLICATE_OR_ALREADY_RESERVED","intent_id":intent_id}
        checks=self.readiness()
        required=(REQUIRED_ENTRY_GATES if kind=="ENTRY" else
                  REQUIRED_EOD_EXIT_GATES if reason=="EOD" else REQUIRED_EXIT_GATES)
        if not self._all_passed(checks,required):
            self.store.update_intent(intent_id,"BLOCKED_BEFORE_SEND",{"failed_gates":[k for k in required if checks.get(k) is not True]})
            return {"status":"BLOCKED","intent_id":intent_id}
        if kind=="ENTRY" and self._closed.is_set():
            self.store.update_intent(intent_id,"BLOCKED_BEFORE_SEND",{"reason":"runtime_stopping"})
            return {"status":"BLOCKED","intent_id":intent_id}
        self.store.update_intent(intent_id,"SUBMITTING",{})
        try:
            result=self.broker.market_order(security_id=security_id,direction=direction,
                quantity=quantity,correlation_id=correlation_id)
        except Exception:
            self.store.update_intent(intent_id,"SUBMISSION_UNKNOWN",{"reconcile_required":True})
            return {"status":"SUBMISSION_UNKNOWN","intent_id":intent_id}
        order_id=str(result.get("orderId") or result.get("order_id") or "") if isinstance(result,dict) else ""
        if not order_id:
            self.store.update_intent(intent_id,"SUBMISSION_UNKNOWN",{"reconcile_required":True})
            return {"status":"SUBMISSION_UNKNOWN","intent_id":intent_id}
        self.store.update_intent(intent_id,"ACKNOWLEDGED",{"broker_order_id":order_id})
        return {"status":"ACKNOWLEDGED","intent_id":intent_id,"broker_order_id":order_id}

    def on_tick(self, tick:Tick) -> list[dict]:
        results=[]
        entry_candidate=None
        exit_candidates=[]
        now=self.clock().astimezone(IST)
        with self._guard:
            mapping_by_id={str(v["security_id"]):k for k,v in self._mappings.items()}
            symbol=mapping_by_id.get(tick.security_id)
            if not symbol:
                return results
            current=Decimal(str(tick.price))
            received=tick.received_at or now.astimezone(ZoneInfo("UTC"))
            prior_meta=self._last_tick_meta.get(symbol)
            previous=self._previous.get(symbol)
            if (prior_meta is None or prior_meta[0]!=tick.generation
                    or (received-prior_meta[1]).total_seconds()>5):
                previous=None
            self._previous[symbol]=current
            self._last_tick_meta[symbol]=(tick.generation,received)
            signal=self._signals.get(symbol)
            orb=self._ranges.get(symbol)
            settings=self.settings_provider().validate()
            has_open_position=any(pos.symbol==symbol and pos.quantity
                                  for pos in self.store.open_positions(self._session_date))
            if (signal and orb and not has_open_position and previous is not None
                    and ENTRY_WINDOW_START<=now.time()<ENTRY_WINDOW_END):
                direction=orb_cross(previous=previous,current=current,high=Decimal(str(orb["high"])),
                    low=Decimal(str(orb["low"])),signal_direction=signal["direction"],
                    trigger_mode=settings.trigger_mode)
                if direction:
                    quantity=quantity_for(current,settings)
                    if quantity>0:
                        entry_candidate={"session":self._session_date,"symbol":symbol,
                            "security_id":tick.security_id,"direction":direction,"quantity":quantity}
            for pos in self.store.open_positions(self._session_date):
                if pos.symbol!=symbol or not pos.quantity:
                    continue
                should_exit=False
                reason=""
                if pos.stop_price is not None:
                    stop=Decimal(str(pos.stop_price))
                    should_exit=(current<=stop if pos.direction=="LONG" else current>=stop)
                    reason="STOP_LOSS"
                if now.time()>=time.fromisoformat(settings.eod_time):
                    should_exit=True
                    reason="EOD"
                if should_exit:
                    exit_candidates.append((pos,reason))
        # Never hold the shared quote-state lock across broker network I/O.
        if entry_candidate:
            results.append(self._submit(kind="ENTRY",**entry_candidate))
        for pos,reason in exit_candidates:
            result=self._submit(kind="EXIT",session=pos.session_date,symbol=pos.symbol,
                security_id=pos.security_id,direction="SHORT" if pos.direction=="LONG" else "LONG",
                quantity=pos.quantity,position_id=pos.position_id,reason=reason)
            result["reason"]=reason
            results.append(result)
        return results

    def on_timer(self) -> list[dict]:
        """Run scheduled exits even when no market ticks arrive at EOD."""
        now=self.clock().astimezone(IST)
        with self._guard:
            session=getattr(self,"_session_date",None)
            if session is None or now.time()<time.fromisoformat(self.settings_provider().validate().eod_time):
                return []
            positions=self.store.open_positions(session)
        results=[]
        for pos in positions:
            if not pos.quantity:
                continue
            result=self._submit(kind="EXIT",session=pos.session_date,symbol=pos.symbol,
                security_id=pos.security_id,direction="SHORT" if pos.direction=="LONG" else "LONG",
                quantity=pos.quantity,position_id=pos.position_id,reason="EOD")
            result["reason"]="EOD"
            results.append(result)
        return results

    def confirm_fill(self, *, intent_id:str, position_id:str, session_date:date,
                     symbol:str, security_id:str, direction:str, quantity:int,
                     average_fill:Decimal, opening_high:Decimal, opening_low:Decimal) -> Position:
        if quantity<=0 or average_fill<=0 or direction not in {"LONG","SHORT"}:
            raise ValueError("Only broker-confirmed positive fills can create a position")
        settings=self.settings_provider().validate()
        stop=stop_price(direction=direction,fill=average_fill,mode=settings.stop_mode,
            percent=settings.stop_percent,orb_high=opening_high,orb_low=opening_low)
        position=Position(position_id,session_date,symbol,security_id,direction,quantity,
            average_fill,opening_high,opening_low,stop)
        self.store.confirm_position(intent_id,position)
        return position

    def stop(self) -> None:
        self._closed.set()

