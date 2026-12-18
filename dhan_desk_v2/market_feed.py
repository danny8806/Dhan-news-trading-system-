"""Dhan NSE_EQ ticker WebSocket client with bounded reconnects."""
from __future__ import annotations

import json
import math
import struct
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable
from urllib.parse import urlencode

import websocket

FEED_URL = "wss://api-feed.dhan.co"


@dataclass(frozen=True)
class Tick:
    security_id: str
    price: float
    exchange_time: datetime
    generation: int = 0
    received_at: datetime | None = None


def decode_ticker(packet: bytes) -> Tick | None:
    if not isinstance(packet, (bytes, bytearray)) or len(packet) < 16:
        raise ValueError("Dhan ticker packet is shorter than its header")
    code, message_length, segment, security_id, ltp, ltt = struct.unpack("<BHBIfI", packet[:16])
    if message_length != len(packet):
        raise ValueError("Dhan ticker packet length does not match its header")
    if code != 2:
        return None
    if segment != 1 or security_id <= 0 or not math.isfinite(ltp) or ltp <= 0 or ltt <= 0:
        raise ValueError("Dhan ticker packet contains invalid NSE equity data")
    return Tick(str(security_id), float(ltp), datetime.fromtimestamp(ltt, timezone.utc))


def subscription_messages(instruments: list[tuple[str, str]]) -> list[str]:
    if not instruments or len(instruments) > 500:
        raise ValueError("Dhan ticker subscriptions must contain 1 to 500 instruments")
    unique = list(dict.fromkeys((str(segment), str(security_id)) for segment, security_id in instruments))
    if any(segment != "NSE_EQ" or not security_id.isdecimal() for segment, security_id in unique):
        raise ValueError("Ticker subscription requires exact NSE_EQ security IDs")
    messages=[]
    for offset in range(0, len(unique), 100):
        batch=unique[offset:offset + 100]
        messages.append(json.dumps({"RequestCode":15,"InstrumentCount":len(batch),
            "InstrumentList":[{"ExchangeSegment":segment,"SecurityId":security_id}
                               for segment,security_id in batch]},separators=(",",":")))
    return messages


class DhanTickerFeed:
    def __init__(self, client_id: str, token_provider: Callable[[], str],
                 on_tick: Callable[[Tick], None], on_state: Callable[[str], None],
                 socket_factory=websocket.WebSocketApp):
        self.client_id=client_id
        self.token_provider=token_provider
        self.on_tick=on_tick
        self.on_state=on_state
        self.socket_factory=socket_factory
        self._socket_lock=threading.Lock()
        self._active_socket=None

    def _close_when_stopped(self, stop:threading.Event) -> None:
        stop.wait()
        with self._socket_lock:
            socket=self._active_socket
        if socket is not None:
            try:
                socket.close()
            except Exception:
                pass

    def run(self, instruments: list[tuple[str, str]], stop: threading.Event) -> None:
        messages=subscription_messages(instruments)
        delay=1.0
        generation=0
        closer=threading.Thread(target=self._close_when_stopped,args=(stop,),
                                name="dhan-v2-feed-stop",daemon=True)
        closer.start()
        while not stop.is_set():
            token=self.token_provider()
            if not token:
                self.on_state("AUTHENTICATION_REQUIRED")
                stop.wait(min(delay, 10.0))
                delay=min(delay*2,30.0)
                continue
            url=FEED_URL+"?"+urlencode({"version":"2","token":token,
                                        "clientId":self.client_id,"authType":"2"})
            def on_open(ws):
                nonlocal generation
                generation += 1
                for message in messages:
                    ws.send(message)
                self.on_state("CONNECTED")
            def on_data(ws, payload, data_type, continue_flag):
                if data_type != websocket.ABNF.OPCODE_BINARY:
                    return
                tick=decode_ticker(payload)
                if tick is not None:
                    self.on_tick(Tick(tick.security_id,tick.price,tick.exchange_time,generation,
                                      datetime.now(timezone.utc)))
            def on_error(ws, error):
                # The websocket exception may contain the credential-bearing URL.
                self.on_state("ERROR")
            def on_close(ws, status_code, message):
                self.on_state("DISCONNECTED")
            socket=self.socket_factory(url,on_open=on_open,on_data=on_data,
                                      on_error=on_error,on_close=on_close)
            with self._socket_lock:
                self._active_socket=socket
            if stop.is_set():
                try:
                    socket.close()
                except Exception:
                    pass
                break
            self.on_state("CONNECTING")
            try:
                socket.run_forever(ping_interval=25,ping_timeout=10,
                                   reconnect=0,skip_utf8_validation=True)
            except Exception:
                self.on_state("ERROR")
            finally:
                with self._socket_lock:
                    if self._active_socket is socket:
                        self._active_socket=None
                try:
                    socket.close()
                except Exception:
                    pass
            if not stop.is_set():
                self.on_state("RECONNECTING")
                stop.wait(delay)
                delay=min(delay*2,30.0)
            else:
                try:
                    socket.close()
                except Exception:
                    pass

