"""Connect mapped stocks pre-open, then persist the completed opening bar and ticks."""
from __future__ import annotations

import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from dhan_desk_v2.feed_supervisor import FeedSupervisor
from dhan_desk_v2.observability import log_event
from dhan_desk_v2.opening_range import extract_opening_range
from dhan_desk_v2.nse_calendar import is_regular_session

IST=ZoneInfo("Asia/Kolkata")
logger=logging.getLogger(__name__)
MAX_TICK_FUTURE_SKEW_SECONDS=5.0
QUOTE_CUTOFF = time(15, 30)
QUOTE_WINDOW = "09:15–15:30 IST"


def _configured_stale_seconds() -> float:
    try:
        configured=float(os.environ.get("DHAN_STALE_TICK_SECONDS","90"))
    except ValueError:
        configured=90.0
    return max(1.0,min(3600.0,configured))


class DhanSessionCoordinator:
    def __init__(self, *, api, ledger, clock=lambda:datetime.now(IST),
                 feed_factory=FeedSupervisor, on_tick_callback=None,
                 on_opening_range_callback=None, settings_provider=None):
        self.api=api
        self.ledger=ledger
        self.clock=clock
        self.feed_state="WAITING_FOR_MAPPING"
        self.on_tick_callback=on_tick_callback
        self.on_opening_range_callback=on_opening_range_callback
        self.settings_provider=settings_provider
        self._guard=threading.RLock()
        self._stop=threading.Event()
        self._candle_thread:threading.Thread|None=None
        self._session_date:date|None=None
        self._selection:list[dict]=[]
        self._mapping:dict[str,dict]={}
        self._mapping_by_id:dict[str,str]={}
        self._accept_ticks=False
        self._last_tick_at:datetime|None=None
        self._stale_tick_seconds=_configured_stale_seconds()
        self.stale_ticks=0
        self.callback_errors=0
        # Dhan's configured data budget is five requests per second for this
        # workflow: five parallel symbols, then the next batch one second
        # later. Failed symbols stay in the queue and retry independently.
        try:
            configured_batch=int(os.environ.get("DHAN_CANDLE_BATCH_SIZE", "5"))
        except ValueError:
            configured_batch=5
        try:
            configured_interval=float(os.environ.get("DHAN_CANDLE_BATCH_INTERVAL_SECONDS", "1"))
        except ValueError:
            configured_interval=1.0
        try:
            configured_retry_interval=float(os.environ.get("DHAN_CANDLE_RETRY_INTERVAL_SECONDS", "1"))
        except ValueError:
            configured_retry_interval=1.0
        self._candle_batch_size=max(1, min(5, configured_batch))
        self._candle_batch_interval=max(1.0, configured_interval)
        self._candle_retry_interval=max(1.0, configured_retry_interval)
        self.feed=feed_factory(api.client_id,api.feed_token,self.on_tick,self._on_feed_state)
        # Keep workers warm across batches. Creating a new executor for every
        # five-symbol batch adds avoidable thread startup latency at 09:16.
        self._candle_pool=self._new_candle_pool()

    @staticmethod
    def _new_candle_pool() -> ThreadPoolExecutor:
        return ThreadPoolExecutor(max_workers=5,
                                  thread_name_prefix="dhan-v2-candle")

    @staticmethod
    def _validated_mapping_by_id(mapping: dict[str, dict]) -> dict[str, str]:
        by_id: dict[str, str] = {}
        for symbol, row in mapping.items():
            if not isinstance(row, dict):
                raise ValueError(f"Malformed Dhan mapping for {symbol}")
            security_id = str(row.get("security_id", "")).strip()
            if not security_id.isdecimal() or int(security_id) <= 0:
                raise ValueError(f"Invalid Dhan security_id for {symbol}")
            if security_id in by_id and by_id[security_id] != symbol:
                raise ValueError(
                    f"Duplicate Dhan security_id {security_id} mapped to {by_id[security_id]} and {symbol}")
            by_id[security_id] = symbol
        return by_id

    def configure(self, session_date:date, selection:list[dict], mapping:dict[str,dict]) -> None:
        selected = {x["symbol"] for x in selection}
        if not selection or not mapping or not set(mapping) <= selected:
            raise ValueError("At least one exact Dhan mapping is required before feed subscription")
        validated_by_id = self._validated_mapping_by_id(mapping)
        with self._guard:
            previous=(self._session_date,self._selection,self._mapping,self._accept_ticks)
            self._accept_ticks=False
            old_thread=self._candle_thread
            old_stop=self._stop
            if old_thread and old_thread.is_alive():
                old_stop.set()
        if old_thread and old_thread.is_alive():
            old_thread.join(timeout=15)
            if old_thread.is_alive():
                with self._guard:
                    self._accept_ticks=previous[3]
                raise RuntimeError("Previous opening-candle task has not stopped")
        try:
            self.feed.configure([v["security_id"] for v in mapping.values()])
        except Exception:
            with self._guard:
                self._session_date,self._selection,self._mapping,self._accept_ticks=previous
                self._stop=threading.Event()
                if previous[0] is not None and previous[3]:
                    self._candle_thread=threading.Thread(
                        target=self._opening_candle_loop,args=(self._stop,previous[0]),
                        name="dhan-v2-opening-range",daemon=True)
                    self._candle_thread.start()
            raise
        with self._guard:
            self._session_date=session_date
            self._selection=[dict(x) for x in selection]
            self._mapping={k:dict(v) for k,v in mapping.items()}
            self._mapping_by_id=validated_by_id
            self._accept_ticks=True
        if not self._candle_thread or not self._candle_thread.is_alive():
            self._stop.clear()
            self._candle_thread=threading.Thread(target=self._opening_candle_loop,
                args=(self._stop,session_date),
                name="dhan-v2-opening-range",daemon=True)
            self._candle_thread.start()

    def refresh_opening_ranges(self) -> None:
        """Restart only the candle fetcher after an ORB setting change.

        The quote feed remains connected; no entry is possible until the
        runtime receives ranges matching the saved ORB duration.
        """
        with self._guard:
            day = self._session_date
            has_mapping = bool(self._mapping)
            old_thread = self._candle_thread
            old_stop = self._stop
            if old_thread and old_thread.is_alive():
                old_stop.set()
        if old_thread and old_thread.is_alive():
            old_thread.join(timeout=15)
            if old_thread.is_alive():
                raise RuntimeError("Previous opening-candle task has not stopped")
        if day is None or not has_mapping:
            return
        with self._guard:
            self._stop = threading.Event()
            self._candle_thread = threading.Thread(
                target=self._opening_candle_loop, args=(self._stop, day),
                name="dhan-v2-opening-range", daemon=True)
            self._candle_thread.start()

    def _on_feed_state(self,state:str) -> None:
        self.feed_state=state

    def on_tick(self,tick) -> None:
        with self._guard:
            day=self._session_date
            mapping=dict(self._mapping)
            if not self._mapping_by_id and mapping:
                self._mapping_by_id={str(row["security_id"]):symbol for symbol,row in mapping.items()}
            accepting=self._accept_ticks
        if day is None or not accepting:
            return
        raw_security_id=getattr(tick,"security_id",None)
        try:
            exchange_time=tick.exchange_time
            if not isinstance(exchange_time, datetime):
                raise TypeError("Tick exchange_time must be a datetime")
            exchange_at=(exchange_time.astimezone(IST) if exchange_time.tzinfo
                         else exchange_time.replace(tzinfo=timezone.utc).astimezone(IST))
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.tick",
                      symbol="-", stage="tick_validate",
                      error=exc, retry_count=0, final_outcome="IGNORED_INVALID_TIMESTAMP")
            return
        if (exchange_at.date()!=day or not is_regular_session(exchange_at.date()) or
                not time(9,15)<=exchange_at.time()<QUOTE_CUTOFF):
            return
        symbol=self._mapping_by_id.get(str(raw_security_id))
        if symbol is None or getattr(tick,"received_at",None) is None:
            return
        try:
            received_at=tick.received_at
            if not isinstance(received_at, datetime):
                raise TypeError("Tick received_at must be a datetime")
            received=(received_at.astimezone(timezone.utc)
                      if received_at.tzinfo else
                      received_at.replace(tzinfo=timezone.utc))
            now_utc=self.clock().astimezone(timezone.utc)
            age=(now_utc-received).total_seconds()
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.tick", symbol=symbol,
                      stage="tick_validate", error=exc, retry_count=0,
                      final_outcome="IGNORED_INVALID_TIMESTAMP")
            return
        if age>self._stale_tick_seconds or age < -MAX_TICK_FUTURE_SKEW_SECONDS:
            with self._guard:
                self.stale_ticks+=1
            log_event(logger, logging.WARNING, "dhan.tick", symbol=symbol,
                      stage="tick_stale", error="StaleTick", retry_count=0,
                      final_outcome="IGNORED_STALE", age_seconds=round(age,3))
            return
        with self._guard:
            self._last_tick_at=received
        if self.on_tick_callback:
            try:
                self.on_tick_callback(tick)
            except Exception as exc:
                with self._guard:
                    self.callback_errors+=1
                log_event(logger, logging.WARNING, "dhan.tick", symbol=symbol,
                          stage="tick_callback", error=exc, retry_count=0,
                          final_outcome="CALLBACK_ISOLATED")

    def _opening_candle_loop(self,stop:threading.Event,day:date) -> None:
        attempted:set[str]=set()
        retry_queue:list[str]=[]
        attempts:dict[str,int]={}
        while not stop.is_set():
            now=self.clock().astimezone(IST)
            if now.date()!=day or now.time()>=time(9,30):
                return
            try:
                minutes = self._orb_minutes()
            except Exception as exc:
                log_event(logger, logging.WARNING, "dhan.opening_candle",
                          stage="opening_settings_read", error=exc, retry_count=0,
                          final_outcome="RETRY_QUEUED")
                stop.wait(self._candle_retry_interval)
                continue
            target=now.replace(hour=9,minute=15,second=0,microsecond=0)
            from datetime import timedelta
            target=target+timedelta(minutes=minutes,seconds=1)
            if now>=target:
                with self._guard:
                    mapping=dict(self._mapping)
                try:
                    existing=self.ledger.opening_ranges(day)
                except Exception as exc:
                    existing={}
                    log_event(logger, logging.WARNING, "dhan.opening_candle",
                              stage="opening_candle_ledger", error=exc, retry_count=0,
                              final_outcome="EXISTING_LOOKUP_FAILED")
                def range_matches(symbol: str) -> bool:
                    try:
                        saved = existing.get(symbol)
                        return (isinstance(saved, dict)
                                and int(saved.get("minutes", 1)) == minutes)
                    except (TypeError, ValueError):
                        return False
                pending={symbol:row for symbol,row in mapping.items()
                         if not range_matches(symbol)}
                # Drop retry items that were resolved elsewhere or are no longer mapped.
                retry_queue=[symbol for symbol in retry_queue if symbol in pending]
                if not pending and not retry_queue:
                    return
                fresh=[symbol for symbol in pending if symbol not in attempted]
                if fresh:
                    batch_symbols=fresh[:self._candle_batch_size]
                else:
                    batch_symbols=retry_queue[:self._candle_batch_size]
                    retry_queue=retry_queue[len(batch_symbols):]
                if batch_symbols and not stop.is_set():
                    # Submit exactly five requests in parallel. The next
                    # fresh symbols starts one second later. Failed symbols
                    # are retried after all fresh symbols have had their
                    # scheduled batch, still at no more than five requests
                    # in any batch.
                    batch=[(symbol,pending[symbol]) for symbol in batch_symbols]
                    failed=[]
                    for symbol in batch_symbols:
                        attempts[symbol]=attempts.get(symbol,0)+1
                    futures={self._candle_pool.submit(self._fetch_opening_candle, stop, day, symbol, row): symbol
                             for symbol,row in batch}
                    for future in as_completed(futures):
                        symbol=futures[future]
                        retry_count=attempts.get(symbol,1)
                        try:
                            result=future.result()
                        except Exception as exc:
                            failed.append(symbol)
                            log_event(logger, logging.WARNING, "dhan.opening_candle",
                                      symbol=symbol, stage="opening_candle_fetch",
                                      error=exc, retry_count=retry_count,
                                      final_outcome="RETRY_QUEUED")
                            continue
                        if result is None or stop.is_set():
                            continue
                        security_id,candle=result
                        try:
                            self.ledger.save_opening_range(day,symbol,security_id,candle)
                        except Exception as exc:
                            failed.append(symbol)
                            log_event(logger, logging.WARNING, "dhan.opening_candle",
                                      symbol=symbol, stage="opening_candle_persist",
                                      error=exc, retry_count=retry_count,
                                      final_outcome="RETRY_QUEUED")
                            continue
                        if self.on_opening_range_callback:
                            try:
                                self.on_opening_range_callback(symbol,candle)
                            except Exception as exc:
                                log_event(logger, logging.WARNING, "dhan.opening_candle",
                                          symbol=symbol, stage="opening_candle_callback",
                                          error=exc, retry_count=retry_count,
                                          final_outcome="CALLBACK_ISOLATED")
                        log_event(logger, logging.INFO, "dhan.opening_candle",
                                  symbol=symbol, stage="opening_candle_fetch",
                                  retry_count=retry_count, final_outcome="SAVED")
                    attempted.update(batch_symbols)
                    for symbol in failed:
                        if symbol not in retry_queue:
                            retry_queue.append(symbol)
                    if not stop.is_set():
                        remaining_fresh=any(symbol not in attempted for symbol in pending)
                        delay=(self._candle_batch_interval if remaining_fresh
                               else self._candle_retry_interval if retry_queue
                               else self._candle_batch_interval)
                        stop.wait(delay)
            else:
                stop.wait(max(0.2,min(1.0,(target-now).total_seconds())))

    def _orb_minutes(self) -> int:
        if self.settings_provider is None:
            return 1
        settings=self.settings_provider()
        value=int(getattr(settings,"orb_minutes",1))
        if value not in {1,2,3,5}:
            raise ValueError("ORB window must be 1, 2, 3, or 5 minutes")
        return value

    def _fetch_opening_candle(self, stop:threading.Event, day:date,
                              symbol:str, row:dict):
        """Fetch and validate one symbol's completed 09:15 candle."""
        if stop.is_set():
            return None
        payload=self.api.opening_candle(row["security_id"],day.isoformat())
        if stop.is_set():
            return None
        minutes=self._orb_minutes()
        return row["security_id"],extract_opening_range(payload,day,self.clock(),minutes)

    def snapshot(self) -> dict:
        with self._guard:
            day=self._session_date
            mapping=dict(self._mapping)
            last_tick=self._last_tick_at
        now=datetime.now(IST).astimezone(ZoneInfo("UTC"))
        age=None
        if last_tick is not None:
            try:
                tick_at=(last_tick.astimezone(ZoneInfo("UTC")) if last_tick.tzinfo
                         else last_tick.replace(tzinfo=ZoneInfo("UTC")))
                age=max(0.0,(now-tick_at).total_seconds())
            except Exception:
                age=None
        return {"state":self.feed_state,"subscribed_symbols":len(mapping),
                "mapped_at":None if day is None else day.isoformat(),
                "feed_starts_when":"EXACT_MAPPING_READY","ticks_accepted":QUOTE_WINDOW,
                "opening_candle_ready_after":f"09:{15 + self._orb_minutes():02d} IST",
                "last_tick":None if last_tick is None else last_tick.isoformat(),
                "last_tick_age_seconds":age,"stale_ticks":self.stale_ticks,
                "callback_errors":self.callback_errors}

    def clear_selection(self) -> None:
        with self._guard:
            self._accept_ticks=False
        self._stop.set()
        self.feed.clear()
        with self._guard:
            self.feed_state="WAITING_FOR_MAPPING"
        if self._candle_thread and self._candle_thread.is_alive():
            self._candle_thread.join(timeout=15)
        if self._candle_thread and self._candle_thread.is_alive():
            raise RuntimeError("Opening-candle request did not stop; refusing a new stock selection")
        self._candle_pool.shutdown(wait=True, cancel_futures=True)
        self._candle_pool=self._new_candle_pool()
        with self._guard:
            self._session_date=None
            self._selection=[]
            self._mapping={}
            self._mapping_by_id={}
            self._last_tick_at=None
            self._candle_thread=None
            self._stop=threading.Event()
            self.stale_ticks=0
            self.callback_errors=0

    def stop(self) -> None:
        with self._guard:
            self._accept_ticks=False
            self._last_tick_at=None
        self._stop.set()
        self.feed.stop()
        if self._candle_thread and self._candle_thread.is_alive():
            self._candle_thread.join(timeout=2)
        self._candle_pool.shutdown(wait=True, cancel_futures=True)
