"""Dhan live order-update WebSocket with bounded reconnects."""
from __future__ import annotations

import json
import threading
from typing import Callable

import websocket


ORDER_UPDATE_URL = "wss://api-order-update.dhan.co"


class OrderUpdateSupervisor:
    def __init__(self, client_id: str, token_provider: Callable[[], str],
                 on_update: Callable[[dict], None], on_state: Callable[[str], None],
                 socket_factory=websocket.WebSocketApp):
        self.client_id = client_id
        self.token_provider = token_provider
        self.on_update = on_update
        self.on_state = on_state
        self.socket_factory = socket_factory
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._socket_lock = threading.Lock()
        self._active_socket = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="dhan-v2-order-updates",
                                        daemon=True)
        self._thread.start()

    def _run(self) -> None:
        delay = 1.0
        while not self._stop.is_set():
            token = self.token_provider()
            if not token:
                self.on_state("AUTHENTICATION_REQUIRED")
                self._stop.wait(min(delay, 10.0))
                delay = min(delay * 2, 30.0)
                continue

            def on_open(ws):
                ws.send(json.dumps({"LoginReq": {"MsgCode": 42,
                    "ClientId": str(self.client_id), "Token": str(token)},
                    "UserType": "SELF"}))
                self.on_state("CONNECTED")

            def on_message(ws, message):
                try:
                    payload = json.loads(message)
                    if isinstance(payload, dict) and payload.get("Type") == "order_alert":
                        self.on_update(payload)
                except (TypeError, ValueError):
                    self.on_state("MALFORMED_MESSAGE")

            def on_error(ws, error):
                self.on_state("ERROR")

            def on_close(ws, status_code, message):
                self.on_state("DISCONNECTED")

            socket = self.socket_factory(ORDER_UPDATE_URL, on_open=on_open,
                on_message=on_message, on_error=on_error, on_close=on_close)
            with self._socket_lock:
                self._active_socket = socket
            self.on_state("CONNECTING")
            try:
                socket.run_forever(ping_interval=25, ping_timeout=10,
                                   reconnect=0, skip_utf8_validation=True)
            except Exception:
                self.on_state("ERROR")
            finally:
                with self._socket_lock:
                    if self._active_socket is socket:
                        self._active_socket = None
                try:
                    socket.close()
                except Exception:
                    pass
            if not self._stop.is_set():
                self.on_state("RECONNECTING")
                self._stop.wait(delay)
                delay = min(delay * 2, 30.0)

    def stop(self) -> None:
        self._stop.set()
        with self._socket_lock:
            socket = self._active_socket
        if socket is not None:
            try:
                socket.close()
            except Exception:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=7)
