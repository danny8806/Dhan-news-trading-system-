"""Connect mapped stocks pre-open, then persist the completed opening bar and ticks."""
from __future__ import annotations

import os
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo

from dhan_desk_v2.feed_supervisor import FeedSupervisor
from dhan_desk_v2.opening_range import extract_opening_range
from dhan_desk_v2.nse_calendar import is_regular_session

IST=ZoneInfo("Asia/Kolkata")


class DhanSessionCoordinator:
    def __init__(self, *, api, ledger, clock=lambda:datetime.now(IST),
                 feed_factory=FeedSupervisor, on_tick_callback=None,
                 on_opening_range_callback=None):
        self.api=api
        self.ledger=ledger
        self.clock=clock
        self.feed_state="WAITING_FOR_MAPPING"
        self.on_tick_callback=on_tick_callback
        self.on_opening_range_callback=on_opening_range_callback
        self._guard=threading.RLock()
        self._stop=threading.Event()
        self._candle_thread:threading.Thread|None=None
        self._session_date:date|None=None
        self._selection:list[dict]=[]
        self._mapping:dict[str,dict]={}
        self._mapping_by_id:dict[str,str]={}
        self._accept_ticks=False
        self._last_tick_at:datetime|None=None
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

    def configure(self, session_date:date, selection:list[dict], mapping:dict[str,dict]) -> None:
        selected = {x["symbol"] for x in selection}
        if not selection or not mapping or set(mapping) != selected:
            raise ValueError("Every selected symbol must have an exact Dhan mapping before feed subscription")
        security_ids = [str(row.get("security_id", "")) for row in mapping.values()]
        if (len(security_ids) != len(set(security_ids)) or
                any(not value.isdecimal() or int(value) <= 0 for value in security_ids)):
            raise ValueError("Dhan mappings must contain unique positive security IDs")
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
            self._mapping_by_id={str(row["security_id"]):symbol for symbol,row in mapping.items()}
            self._accept_ticks=True
        if not self._candle_thread or not self._candle_thread.is_alive():
            self._stop.clear()
            self._candle_thread=threading.Thread(target=self._opening_candle_loop,
                args=(self._stop,session_date),
                name="dhan-v2-opening-range",daemon=True)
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
        exchange_at=tick.exchange_time.astimezone(IST)
        if (exchange_at.date()!=day or not is_regular_session(exchange_at.date()) or
                not time(9,15)<=exchange_at.time()<time(15,0)):
            return
        symbol=self._mapping_by_id.get(tick.security_id)
        if symbol is None or tick.received_at is None:
            return
        with self._guard:
            self._last_tick_at=tick.received_at
        if self.on_tick_callback:
            self.on_tick_callback(tick)

    def _opening_candle_loop(self,stop:threading.Event,day:date) -> None:
        attempted:set[str]=set()
        retry_queue:list[str]=[]
        while not stop.is_set():
            now=self.clock().astimezone(IST)
            if now.date()!=day or now.time()>=time(9,30):
                return
            if now.time()>=time(9,16,1):
                with self._guard:
                    mapping=dict(self._mapping)
                try:
                    existing=self.ledger.opening_ranges(day)
                except Exception:
                    existing={}
                pending={symbol:row for symbol,row in mapping.items() if symbol not in existing}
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
                    futures={self._candle_pool.submit(self._fetch_opening_candle, stop, day, symbol, row): symbol
                             for symbol,row in batch}
                    for future in as_completed(futures):
                        symbol=futures[future]
                        try:
                            result=future.result()
                            if result is None or stop.is_set():
                                continue
                            security_id,candle=result
                            self.ledger.save_opening_range(day,symbol,security_id,candle)
                            if self.on_opening_range_callback:
                                self.on_opening_range_callback(symbol,candle)
                        except Exception:
                            failed.append(symbol)
                            # Retry this symbol after the fresh universe
                            # batches; another symbol never blocks it.
                            continue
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
                target=now.replace(hour=9,minute=16,second=1,microsecond=0)
                stop.wait(max(0.2,min(1.0,(target-now).total_seconds())))

    def _fetch_opening_candle(self, stop:threading.Event, day:date,
                              symbol:str, row:dict):
        """Fetch and validate one symbol's completed 09:15 candle."""
        if stop.is_set():
            return None
        payload=self.api.opening_candle(row["security_id"],day.isoformat())
        if stop.is_set():
            return None
        return row["security_id"],extract_opening_range(payload,day,self.clock())

    def snapshot(self) -> dict:
        with self._guard:
            day=self._session_date
            mapping=dict(self._mapping)
            last_tick=self._last_tick_at
        now=datetime.now(IST)
        age=None if last_tick is None else max(0.0,(now.astimezone(ZoneInfo("UTC"))-last_tick).total_seconds())
        return {"state":self.feed_state,"subscribed_symbols":len(mapping),
                "mapped_at":None if day is None else day.isoformat(),
                "feed_starts_when":"EXACT_MAPPING_READY","ticks_accepted":"09:15–15:00 IST",
                "opening_candle_ready_after":"09:16 IST","last_tick":None if last_tick is None else last_tick.isoformat(),
                "last_tick_age_seconds":age}

    def clear_selection(self) -> None:
        with self._guard:
            self._accept_ticks=False
        self._stop.set()
        self.feed.clear()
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

    def stop(self) -> None:
        with self._guard:
            self._accept_ticks=False
            self._last_tick_at=None
        self._stop.set()
        self.feed.stop()
        if self._candle_thread and self._candle_thread.is_alive():
            self._candle_thread.join(timeout=2)
        self._candle_pool.shutdown(wait=True, cancel_futures=True)
