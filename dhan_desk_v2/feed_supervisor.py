"""Start Dhan quotes as soon as the exact session mapping is ready."""
from __future__ import annotations

import threading
from datetime import datetime
from typing import Callable
from zoneinfo import ZoneInfo

from dhan_desk_v2.market_feed import DhanTickerFeed, Tick

IST=ZoneInfo("Asia/Kolkata")


class FeedSupervisor:
    def __init__(self, client_id:str, token_provider:Callable[[],str],
                 on_tick:Callable[[Tick],None], on_state:Callable[[str],None],
                 feed_factory=DhanTickerFeed, clock=lambda:datetime.now(IST)):
        self.client_id=client_id
        self.token_provider=token_provider
        self.on_tick=on_tick
        self.on_state=on_state
        self.feed_factory=feed_factory
        self.clock=clock
        self._lock=threading.RLock()
        self._configure_lock=threading.Lock()
        self._stop=threading.Event()
        self._thread:threading.Thread|None=None
        self._worker:threading.Thread|None=None
        self._instruments:list[tuple[str,str]]=[]
        self.state="WAITING_FOR_MAPPING"

    def configure(self, security_ids:list[str]) -> None:
        instruments=[("NSE_EQ",str(value)) for value in sorted(set(security_ids))]
        if not instruments:
            raise ValueError("Cannot start Dhan feed without exact mappings")
        # Validate the full new subscription before replacing the live set.
        from dhan_desk_v2.market_feed import subscription_messages
        subscription_messages(instruments)
        with self._configure_lock:
            with self._lock:
                unchanged=instruments==self._instruments
                active=bool(self._thread and self._thread.is_alive())
            if unchanged and active:
                return
            self._halt_current()
            with self._lock:
                self._instruments=instruments
                self._stop=threading.Event()
                self._thread=threading.Thread(target=self._session_loop,args=(self._stop,),
                    name="dhan-v2-feed-supervisor",daemon=True)
                self._thread.start()

    def clear(self) -> None:
        """Stop the old subscription fully before marking selection empty."""
        with self._configure_lock:
            self._halt_current()
            with self._lock:
                self._instruments=[]
                self.state="WAITING_FOR_MAPPING"
            self.on_state(self.state)

    def _halt_current(self) -> None:
        with self._lock:
            stop=self._stop
            supervisor=self._thread
            worker=self._worker
        stop.set()
        if supervisor and supervisor.is_alive() and supervisor is not threading.current_thread():
            supervisor.join(timeout=7)
        if worker and worker.is_alive() and worker is not threading.current_thread():
            worker.join(timeout=7)
        if ((supervisor and supervisor.is_alive()) or (worker and worker.is_alive())):
            self.state="STOP_TIMEOUT"
            self.on_state(self.state)
            raise RuntimeError("Previous Dhan market feed did not stop; refusing a second subscription")

    def _session_loop(self, stop:threading.Event) -> None:
        with self._lock:
            instruments=list(self._instruments)
        if not instruments:
            self.state="WAITING_FOR_MAPPING"
            self.on_state(self.state)
            return
        feed=self.feed_factory(self.client_id,self.token_provider,self.on_tick,self._set_state)
        worker=threading.Thread(target=feed.run,args=(instruments,stop),
            name="dhan-v2-market-feed",daemon=True)
        with self._lock:
            self._worker=worker
        worker.start()
        stop.wait()
        worker.join(timeout=5)
        self.state="STOPPED" if not worker.is_alive() else "STOP_TIMEOUT"
        self.on_state(self.state)

    def _set_state(self,state:str) -> None:
        self.state=state
        self.on_state(state)

    def stop(self) -> None:
        with self._configure_lock:
            self._halt_current()
        self.state="STOPPED"
        self.on_state(self.state)

