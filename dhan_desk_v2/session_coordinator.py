"""Connect mapped stocks pre-open, then persist the completed opening bar and ticks."""
from __future__ import annotations

import os
import queue
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, time
from decimal import Decimal
from zoneinfo import ZoneInfo

from dhan_desk_v2.feed_supervisor import FeedSupervisor
from dhan_desk_v2.opening_range import extract_opening_range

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
        self._tick_queue:queue.Queue=queue.Queue(maxsize=10000)
        self._tick_writer:threading.Thread|None=None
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
        self._candle_pool=ThreadPoolExecutor(max_workers=5,
                                             thread_name_prefix="dhan-v2-candle")

    def _start_tick_writer(self) -> None:
        if self._tick_writer and self._tick_writer.is_alive():
            return
        self._tick_writer=threading.Thread(target=self._tick_writer_loop,
                                           name="dhan-v2-tick-writer",daemon=True)
        self._tick_writer.start()

    def _tick_writer_loop(self) -> None:
        while True:
            item=self._tick_queue.get()
            try:
                if item is None:
                    return
                self.ledger.save_tick(*item)
            except Exception:
                # A persistence hiccup must not stall the live feed. The next
                # broker-book reconciliation remains the source of truth.
                pass
            finally:
                self._tick_queue.task_done()

    def _queue_tick_write(self, item:tuple) -> None:
        try:
            self._tick_queue.put_nowait(item)
        except queue.Full:
            # Prefer the newest quote when persistence falls behind.
            try:
                self._tick_queue.get_nowait()
                self._tick_queue.task_done()
            except queue.Empty:
                pass
            try:
                self._tick_queue.put_nowait(item)
            except queue.Full:
                pass

    def configure(self, session_date:date, selection:list[dict], mapping:dict[str,dict]) -> None:
        selected = {x["symbol"] for x in selection}
        if not selection or not mapping or not set(mapping) <= selected:
            raise ValueError("At least one exact Dhan mapping is required before feed subscription")
        with self._guard:
            if self._candle_thread and self._candle_thread.is_alive() and self._stop.is_set():
                raise RuntimeError("Previous opening-candle task has not stopped")
            previous=(self._session_date,self._selection,self._mapping,self._accept_ticks)
            self._accept_ticks=False
        try:
            self.feed.configure([v["security_id"] for v in mapping.values()])
        except Exception:
            with self._guard:
                self._session_date,self._selection,self._mapping,self._accept_ticks=previous
            raise
        with self._guard:
            self._session_date=session_date
            self._selection=[dict(x) for x in selection]
            self._mapping={k:dict(v) for k,v in mapping.items()}
            self._mapping_by_id={str(row["security_id"]):symbol for symbol,row in mapping.items()}
            self._accept_ticks=True
        self._start_tick_writer()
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
        if exchange_at.date()!=day or not time(9,15)<=exchange_at.time()<time(15,0):
            return
        symbol=self._mapping_by_id.get(tick.security_id)
        if symbol is None or tick.received_at is None:
            return
        with self._guard:
            self._last_tick_at=tick.received_at
        self._start_tick_writer()
        if self.on_tick_callback:
            self.on_tick_callback(tick)
        self._queue_tick_write((day,symbol,tick.security_id,str(tick.price),tick.exchange_time,
                                tick.received_at,tick.generation))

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
                "feed_starts_when":"EXACT_MAPPING_READY","ticks_accepted":"09:15-15:00 IST",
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
        if self._tick_writer and self._tick_writer.is_alive():
            self._tick_queue.join()
            self._tick_queue.put(None)
            self._tick_writer.join(timeout=2)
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
        if self._tick_writer and self._tick_writer.is_alive():
            self._tick_queue.join()
            self._tick_queue.put(None)
            self._tick_writer.join(timeout=2)

