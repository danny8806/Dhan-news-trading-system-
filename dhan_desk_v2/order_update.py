"""Dhan live order-update WebSocket with bounded reconnects."""
from __future__ import annotations

import json
import logging
import threading
import time
from typing import Callable

import websocket

from dhan_desk_v2.observability import log_event


ORDER_UPDATE_URL = "wss://api-order-update.dhan.co"
logger = logging.getLogger(__name__)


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
        self.retry_count = 0
        self.reconnect_delay = 1.0
        self.malformed_messages = 0
        self.callback_errors = 0
        # An idle order stream is valid, so this is observability only. The
        # application performs periodic broker-book reconciliation to detect a
        # missed update even when the socket appears connected.
        self.last_message_monotonic = 0.0
        self.last_order_alert_monotonic = 0.0

    def _emit_state(self, state: str) -> None:
        try:
            self.on_state(state)
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.order_update.state",
                      stage="order_update_state", error=exc,
                      final_outcome="CALLBACK_ISOLATED")

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="dhan-v2-order-updates",
                                        daemon=True)
        self._thread.start()

    def _run(self) -> None:
        delay = 1.0
        retry_count = 0
        while not self._stop.is_set():
            try:
                token = self.token_provider()
            except Exception as exc:
                token = ""
                log_event(logger, logging.WARNING, "dhan.order_update.auth",
                          stage="order_update_auth", error=exc, retry_count=retry_count,
                          final_outcome="TOKEN_PROVIDER_FAILED")
            if not token:
                retry_count += 1
                self.retry_count = retry_count
                self.reconnect_delay = delay
                self._emit_state("AUTHENTICATION_REQUIRED")
                log_event(logger, logging.WARNING, "dhan.order_update.auth",
                          stage="order_update_auth", error="AuthenticationRequired",
                          retry_count=retry_count, final_outcome="RECONNECT_PENDING")
                self._stop.wait(min(delay, 10.0))
                delay = min(delay * 2, 30.0)
                continue

            def on_open(ws):
                nonlocal delay, retry_count
                delay = 1.0
                retry_count = 0
                self.retry_count = 0
                self.reconnect_delay = delay
                try:
                    ws.send(json.dumps({"LoginReq": {"MsgCode": 42,
                        "ClientId": str(self.client_id), "Token": str(token)},
                        "UserType": "SELF"}))
                except Exception as exc:
                    log_event(logger, logging.WARNING, "dhan.order_update.connection",
                              stage="order_update_subscribe", error=exc, retry_count=0,
                              final_outcome="LOGIN_SEND_FAILED")
                    self._emit_state("ERROR")
                    try:
                        ws.close()
                    except Exception:
                        pass
                    return
                self._emit_state("CONNECTED")
                log_event(logger, logging.INFO, "dhan.order_update.connection",
                          stage="order_update_connect", retry_count=0,
                          final_outcome="CONNECTED")

            def on_message(ws, message):
                self.last_message_monotonic = time.monotonic()
                try:
                    payload = json.loads(message)
                except (TypeError, ValueError) as exc:
                    self.malformed_messages += 1
                    self._emit_state("MALFORMED_MESSAGE")
                    log_event(logger, logging.WARNING, "dhan.order_update.message",
                              stage="order_update_decode", error=exc, retry_count=0,
                              final_outcome="MESSAGE_ISOLATED")
                    return
                if not isinstance(payload, dict):
                    self.malformed_messages += 1
                    log_event(logger, logging.WARNING, "dhan.order_update.message",
                              stage="order_update_decode", error="UnexpectedPayload",
                              retry_count=0, final_outcome="MESSAGE_ISOLATED")
                    return
                if payload.get("Type") != "order_alert":
                    # Unknown/alive message types are harmless and must not
                    # terminate the socket.
                    return
                self.last_order_alert_monotonic = time.monotonic()
                try:
                    self.on_update(payload)
                except Exception as exc:
                    self.callback_errors += 1
                    log_event(logger, logging.WARNING, "dhan.order_update.message",
                              symbol=(payload.get("Data") or {}).get("OrderNo")
                              if isinstance(payload.get("Data"), dict) else None,
                              stage="order_update_callback", error=exc, retry_count=0,
                              final_outcome="CALLBACK_ISOLATED")

            def on_error(ws, error):
                self._emit_state("ERROR")
                log_event(logger, logging.WARNING, "dhan.order_update.connection",
                          stage="order_update_socket", error=error, retry_count=retry_count,
                          final_outcome="SOCKET_ERROR")

            def on_close(ws, status_code, message):
                self._emit_state("DISCONNECTED")

            socket = self.socket_factory(ORDER_UPDATE_URL, on_open=on_open,
                on_message=on_message, on_error=on_error, on_close=on_close)
            with self._socket_lock:
                self._active_socket = socket
            self._emit_state("CONNECTING")
            failure = None
            try:
                socket.run_forever(ping_interval=25, ping_timeout=10,
                                   reconnect=0, skip_utf8_validation=True)
            except Exception as exc:
                failure = exc
                self._emit_state("ERROR")
            finally:
                with self._socket_lock:
                    if self._active_socket is socket:
                        self._active_socket = None
                try:
                    socket.close()
                except Exception:
                    pass
            if not self._stop.is_set():
                retry_count += 1
                self.retry_count = retry_count
                self.reconnect_delay = delay
                self._emit_state("RECONNECTING")
                log_event(logger, logging.WARNING, "dhan.order_update.connection",
                          stage="order_update_reconnect", error=failure or "Disconnected",
                          retry_count=retry_count, final_outcome="RECONNECT_SCHEDULED",
                          delay_seconds=round(delay, 3))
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
