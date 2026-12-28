"""Transport, broker-adapter and dashboard auth hardening tests."""
from __future__ import annotations

import json
import logging
import struct
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
import requests
import websocket
from fastapi import HTTPException
from fastapi.testclient import TestClient

import dhan_desk_v2.app as service
import dhan_desk_v2.dhan_api as api_module
from dhan_desk_v2.dhan_api import (API_URL, AUTH_URL, DhanApi, DhanLoginError,
                                   DhanOrderRejectedError)
from dhan_desk_v2.market_feed import (FEED_URL, DhanTickerFeed,
                                     subscription_messages)
from dhan_desk_v2.observability import log_event, safe_error, sanitize
from dhan_desk_v2.order_update import (ORDER_UPDATE_URL,
                                       OrderUpdateSupervisor)

IST = ZoneInfo("Asia/Kolkata")
TOTP_SECRET = "JBSWY3DPEHPK3PXP"


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def structured_rows(caplog) -> list[dict]:
    rows: list[dict] = []
    for record in caplog.records:
        message = record.getMessage()
        _prefix, separator, raw = message.partition(" {")
        if not separator:
            continue
        try:
            payload = json.loads("{" + raw)
        except ValueError:
            continue
        if isinstance(payload, dict):
            rows.append(payload)
    return rows


def combined_logs(caplog) -> str:
    return "\n".join(record.getMessage() for record in caplog.records)


def feed_packet(*, code: int = 2, segment: int = 1, security_id: int = 101,
                ltp: float = 100.5, ltt: int = 1797651900) -> bytes:
    return struct.pack("<BHBIfI", code, 16, segment, security_id, ltp, ltt)


class BoundedStop:
    """Event-like stop object that records timed waits and stops after N."""

    def __init__(self, stop_after: int | None = None):
        self._event = threading.Event()
        self.stop_after = stop_after
        self.timed_waits: list[float] = []

    def is_set(self) -> bool:
        return self._event.is_set()

    def set(self) -> None:
        self._event.set()

    def wait(self, timeout: float | None = None) -> bool:
        if timeout is None:
            return self._event.wait()
        self.timed_waits.append(float(timeout))
        if self.stop_after is not None and len(self.timed_waits) >= self.stop_after:
            self._event.set()
        return self._event.is_set()


# ---------------------------------------------------------------------------
# Market data WebSocket hardening
# ---------------------------------------------------------------------------

class ScriptedFeedSocket:
    def __init__(self, url, callbacks, *, fail_send_times=0, behaviour=None):
        self.url = url
        self.callbacks = callbacks
        self.fail_send_times = fail_send_times
        self.behaviour = behaviour
        self.sent: list[str] = []
        self.close_calls = 0
        self.closed = False
        self.run_calls = 0
        self.forever_kwargs = None

    def send(self, message):
        if self.fail_send_times > 0:
            self.fail_send_times -= 1
            raise RuntimeError("send failed token=hidden-send-secret")
        self.sent.append(message)

    def run_forever(self, **kwargs):
        self.run_calls += 1
        self.forever_kwargs = kwargs
        if self.behaviour is not None:
            self.behaviour(self)

    def close(self):
        self.closed = True
        self.close_calls += 1


class FeedSocketFactory:
    def __init__(self):
        self.sockets: list[ScriptedFeedSocket] = []
        self.behaviours: list = []
        self.fail_send_times: list[int] = []

    def add(self, behaviour=None, *, fail_send_times: int = 0):
        self.behaviours.append(behaviour)
        self.fail_send_times.append(fail_send_times)
        return self

    def __call__(self, url, **callbacks):
        index = len(self.sockets)
        sock = ScriptedFeedSocket(
            url, callbacks,
            fail_send_times=(self.fail_send_times[index]
                             if index < len(self.fail_send_times) else 0),
            behaviour=(self.behaviours[index]
                       if index < len(self.behaviours) else None))
        self.sockets.append(sock)
        return sock


def test_market_feed_reconnect_backoff_is_capped_and_resets_after_open(caplog):
    caplog.set_level(logging.INFO)
    factory = FeedSocketFactory()
    for _ in range(7):
        factory.add()
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    stop = BoundedStop(stop_after=8)
    feed = DhanTickerFeed(
        "client-1", lambda: "feed-token-secret", lambda tick: None,
        lambda state: None, socket_factory=factory)
    feed.run([("NSE_EQ", "101")], stop)
    assert len(factory.sockets) == 8
    assert stop.timed_waits == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 1.0]
    assert feed.retry_count == 1
    assert feed.reconnect_delay == 1.0
    reconnect_rows = [row for row in structured_rows(caplog)
                      if row["stage"] == "market_feed_reconnect"]
    assert [row["delay_seconds"] for row in reconnect_rows] == [
        1, 2, 4, 8, 16, 30, 30, 1]
    assert [row["retry_count"] for row in reconnect_rows] == [
        1, 2, 3, 4, 5, 6, 7, 1]
    assert all(row["final_outcome"] == "RECONNECT_SCHEDULED"
               for row in reconnect_rows)
    connected = [row for row in structured_rows(caplog)
                 if row["stage"] == "market_feed_connect"]
    assert connected and connected[-1]["final_outcome"] == "CONNECTED"
    assert "feed-token-secret" not in combined_logs(caplog)


@pytest.mark.parametrize("provider_kind", ["raises", "empty"])
def test_market_feed_auth_backoff_is_capped_at_ten_seconds(provider_kind, caplog):
    caplog.set_level(logging.INFO)
    calls = {"count": 0}

    def provider():
        calls["count"] += 1
        if provider_kind == "raises":
            raise RuntimeError("provider failed token=provider-secret")
        return ""

    factory = FeedSocketFactory()
    states: list[str] = []
    feed = DhanTickerFeed(
        "client-1", provider, lambda tick: None, states.append,
        socket_factory=factory)
    stop = BoundedStop(stop_after=6)
    feed.run([("NSE_EQ", "101")], stop)
    assert factory.sockets == []
    assert calls["count"] == 6
    assert stop.timed_waits == [1.0, 2.0, 4.0, 8.0, 10.0, 10.0]
    assert feed.retry_count == 6
    assert states == ["AUTHENTICATION_REQUIRED"] * 6
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "market_feed_auth"]
    pending = [row for row in rows
               if row["final_outcome"] == "RECONNECT_PENDING"]
    assert len(pending) == 6
    assert [row["retry_count"] for row in pending] == [1, 2, 3, 4, 5, 6]
    failed = [row for row in rows
              if row["final_outcome"] == "TOKEN_PROVIDER_FAILED"]
    if provider_kind == "raises":
        assert len(failed) == 6
        assert all(row["error"] == "RuntimeError" for row in failed)
    else:
        assert failed == []
    logs = combined_logs(caplog)
    assert "provider-secret" not in logs
    assert "provider failed" not in logs


def test_market_feed_resubscribes_each_connection_without_duplicate_instruments():
    duplicate_messages = subscription_messages([
        ("NSE_EQ", "101"), ("NSE_EQ", "101"), ("NSE_EQ", "102")])
    assert len(duplicate_messages) == 1
    instruments = json.loads(duplicate_messages[0])["InstrumentList"]
    assert [row["SecurityId"] for row in instruments] == ["101", "102"]
    assert len(subscription_messages([
        ("NSE_EQ", str(index)) for index in range(1, 501)])) == 5
    with pytest.raises(ValueError):
        subscription_messages([("NSE_EQ", str(index)) for index in range(1, 502)])
    with pytest.raises(ValueError):
        subscription_messages([])

    factory = FeedSocketFactory()
    factory.add()  # connection fails before opening
    for _ in range(2):
        factory.add(lambda sock: sock.callbacks["on_open"](sock))
    stop = BoundedStop(stop_after=3)
    feed = DhanTickerFeed(
        "client-1", lambda: "token-1", lambda tick: None, lambda state: None,
        socket_factory=factory)
    feed.run([("NSE_EQ", "101"), ("NSE_EQ", "101"), ("NSE_EQ", "102")], stop)
    assert len(factory.sockets) == 3
    assert factory.sockets[0].sent == []
    for sock in factory.sockets[1:]:
        assert len(sock.sent) == 1
        payload = json.loads(sock.sent[0])
        assert payload["RequestCode"] == 15
        assert payload["InstrumentCount"] == 2
        assert [row["SecurityId"] for row in payload["InstrumentList"]] == [
            "101", "102"]
    assert stop.timed_waits == [1.0, 1.0, 1.0]


def test_market_feed_subscribe_send_failure_closes_socket_and_reconnects(caplog):
    caplog.set_level(logging.INFO)
    factory = FeedSocketFactory()
    factory.add(lambda sock: sock.callbacks["on_open"](sock), fail_send_times=1)
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    states: list[str] = []
    stop = BoundedStop(stop_after=2)
    feed = DhanTickerFeed(
        "client-1", lambda: "ws-secret-token", lambda tick: None, states.append,
        socket_factory=factory)
    feed.run([("NSE_EQ", "101")], stop)
    assert len(factory.sockets) == 2
    first, second = factory.sockets
    assert first.sent == [] and first.closed
    assert len(second.sent) == 1
    assert json.loads(second.sent[0])["InstrumentCount"] == 1
    assert stop.timed_waits == [1.0, 1.0]
    assert "ERROR" in states and "RECONNECTING" in states and "CONNECTED" in states
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "market_feed_subscribe"]
    assert len(rows) == 1
    assert rows[0]["error"] == "RuntimeError"
    assert rows[0]["final_outcome"] == "SUBSCRIBE_FAILED"
    logs = combined_logs(caplog)
    assert "hidden-send-secret" not in logs
    assert "ws-secret-token" not in logs


def test_market_feed_malformed_text_and_unknown_packets_are_isolated(caplog):
    caplog.set_level(logging.INFO)
    received = []
    stop = threading.Event()
    factory = FeedSocketFactory()

    def behaviour(sock):
        cb = sock.callbacks
        cb["on_open"](sock)
        cb["on_data"](sock, feed_packet(security_id=101, ltp=100.5),
                      websocket.ABNF.OPCODE_BINARY, True)
        cb["on_data"](sock, b"text-frame", websocket.ABNF.OPCODE_TEXT, True)
        cb["on_data"](sock, b"short", websocket.ABNF.OPCODE_BINARY, True)
        cb["on_data"](sock, feed_packet(code=7),
                      websocket.ABNF.OPCODE_BINARY, True)
        cb["on_data"](sock, feed_packet(segment=2),
                      websocket.ABNF.OPCODE_BINARY, True)
        cb["on_data"](sock, feed_packet(security_id=102, ltp=101.5),
                      websocket.ABNF.OPCODE_BINARY, True)
        stop.set()

    factory.add(behaviour)
    feed = DhanTickerFeed(
        "client-1", lambda: "token-1", received.append, lambda state: None,
        socket_factory=factory)
    feed.run([("NSE_EQ", "101")], stop)
    assert [tick.security_id for tick in received] == ["101", "102"]
    assert [tick.generation for tick in received] == [1, 1]
    assert feed.malformed_packets == 2
    decode_rows = [row for row in structured_rows(caplog)
                   if row["stage"] == "market_feed_decode"]
    assert len(decode_rows) == 2
    assert all(row["error"] == "ValueError"
               and row["final_outcome"] == "PACKET_ISOLATED"
               for row in decode_rows)


def test_market_feed_state_and_tick_callback_errors_are_isolated(caplog):
    caplog.set_level(logging.INFO)
    delivered: list[str] = []

    def on_tick(tick):
        if tick.security_id == "101":
            raise RuntimeError("tick callback failed token=tick-secret")
        delivered.append(tick.security_id)

    def on_state(_state):
        raise RuntimeError("state callback failed token=state-secret")

    stop = threading.Event()
    factory = FeedSocketFactory()

    def behaviour(sock):
        cb = sock.callbacks
        cb["on_open"](sock)
        cb["on_data"](sock, feed_packet(security_id=101),
                      websocket.ABNF.OPCODE_BINARY, True)
        cb["on_data"](sock, feed_packet(security_id=102),
                      websocket.ABNF.OPCODE_BINARY, True)
        stop.set()

    factory.add(behaviour)
    feed = DhanTickerFeed(
        "client-1", lambda: "token-1", on_tick, on_state, socket_factory=factory)
    feed.run([("NSE_EQ", "101")], stop)
    assert delivered == ["102"]
    assert feed.callback_errors == 1
    assert feed.malformed_packets == 0
    assert len(factory.sockets[0].sent) == 1
    tick_rows = [row for row in structured_rows(caplog)
                 if row["stage"] == "market_feed_callback"]
    assert len(tick_rows) == 1
    assert tick_rows[0]["symbol"] == "101"
    assert tick_rows[0]["error"] == "RuntimeError"
    assert tick_rows[0]["final_outcome"] == "CALLBACK_ISOLATED"
    state_rows = [row for row in structured_rows(caplog)
                  if row["stage"] == "market_feed_state"]
    assert state_rows
    assert all(row["error"] == "RuntimeError"
               and row["final_outcome"] == "CALLBACK_ISOLATED"
               for row in state_rows)
    logs = combined_logs(caplog)
    for secret in ("tick-secret", "state-secret",
                   "tick callback failed", "state callback failed"):
        assert secret not in logs


def test_market_feed_socket_errors_never_log_tokens_or_urls(caplog):
    caplog.set_level(logging.INFO)
    factory = FeedSocketFactory()

    def behaviour(sock):
        sock.callbacks["on_open"](sock)
        sock.callbacks["on_error"](
            sock,
            RuntimeError("wss://api-feed.dhan.co?version=2&token=error-url-secret failed"))
        raise RuntimeError(
            "wss://api-feed.dhan.co?version=2&token=run-forever-secret failed")

    factory.add(behaviour)
    stop = BoundedStop(stop_after=1)
    feed = DhanTickerFeed(
        "client-1", lambda: "query-token-secret", lambda tick: None,
        lambda state: None, socket_factory=factory)
    feed.run([("NSE_EQ", "101")], stop)
    assert factory.sockets[0].url.startswith(FEED_URL)
    assert "query-token-secret" in factory.sockets[0].url
    assert stop.timed_waits == [1.0]
    logs = combined_logs(caplog)
    for secret in ("query-token-secret", "error-url-secret",
                   "run-forever-secret"):
        assert secret not in logs
    socket_rows = [row for row in structured_rows(caplog)
                   if row["stage"] == "market_feed_socket"]
    assert len(socket_rows) == 1
    assert socket_rows[0]["error"] == "RuntimeError"
    assert socket_rows[0]["final_outcome"] == "SOCKET_ERROR"
    reconnect_rows = [row for row in structured_rows(caplog)
                      if row["stage"] == "market_feed_reconnect"]
    assert len(reconnect_rows) == 1
    assert reconnect_rows[0]["error"] == "RuntimeError"


def test_market_feed_stop_closes_blocked_socket_within_bounded_time():
    entered = threading.Event()
    closed = threading.Event()

    class BlockingSocket:
        def __init__(self, url, **callbacks):
            self.callbacks = callbacks
            self.url = url
            self.kwargs = None

        def send(self, message):
            pass

        def run_forever(self, **kwargs):
            self.kwargs = kwargs
            self.callbacks["on_open"](self)
            entered.set()
            closed.wait(5)

        def close(self):
            closed.set()

    sockets: list[BlockingSocket] = []

    def factory(url, **callbacks):
        sock = BlockingSocket(url, **callbacks)
        sockets.append(sock)
        return sock

    stop = threading.Event()
    feed = DhanTickerFeed(
        "client-1", lambda: "token-1", lambda tick: None, lambda state: None,
        socket_factory=factory)
    worker = threading.Thread(
        target=feed.run, args=([("NSE_EQ", "101")], stop), daemon=True)
    worker.start()
    assert entered.wait(1.0)
    started = time.monotonic()
    stop.set()
    worker.join(timeout=1.5)
    elapsed = time.monotonic() - started
    assert not worker.is_alive()
    assert elapsed < 1.0
    assert closed.is_set()
    assert sockets[0].kwargs == {
        "ping_interval": 25, "ping_timeout": 10, "reconnect": 0,
        "skip_utf8_validation": True}


# ---------------------------------------------------------------------------
# Order update WebSocket hardening
# ---------------------------------------------------------------------------

class ScriptedOrderSocket:
    def __init__(self, url, callbacks, *, fail_send_times=0, behaviour=None):
        self.url = url
        self.callbacks = callbacks
        self.fail_send_times = fail_send_times
        self.behaviour = behaviour
        self.sent: list[str] = []
        self.close_calls = 0
        self.closed = False
        self.run_calls = 0
        self.forever_kwargs = None

    def send(self, value):
        if self.fail_send_times > 0:
            self.fail_send_times -= 1
            raise RuntimeError("login send failed token=hidden-order-secret")
        self.sent.append(value)

    def run_forever(self, **kwargs):
        self.run_calls += 1
        self.forever_kwargs = kwargs
        if self.behaviour is not None:
            self.behaviour(self)

    def close(self):
        self.closed = True
        self.close_calls += 1


class OrderSocketFactory:
    def __init__(self):
        self.sockets: list[ScriptedOrderSocket] = []
        self.behaviours: list = []
        self.fail_send_times: list[int] = []

    def add(self, behaviour=None, *, fail_send_times: int = 0):
        self.behaviours.append(behaviour)
        self.fail_send_times.append(fail_send_times)
        return self

    def __call__(self, url, **callbacks):
        index = len(self.sockets)
        sock = ScriptedOrderSocket(
            url, callbacks,
            fail_send_times=(self.fail_send_times[index]
                             if index < len(self.fail_send_times) else 0),
            behaviour=(self.behaviours[index]
                       if index < len(self.behaviours) else None))
        self.sockets.append(sock)
        return sock


def test_order_update_reconnect_backoff_is_capped_and_resets_after_open(caplog):
    caplog.set_level(logging.INFO)
    factory = OrderSocketFactory()
    for _ in range(7):
        factory.add()
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    counter = {"n": 0}

    def provider():
        counter["n"] += 1
        return f"token-{counter['n']}"

    supervisor = OrderUpdateSupervisor(
        "client-1", provider, lambda payload: None, lambda state: None,
        socket_factory=factory)
    stop = BoundedStop(stop_after=8)
    supervisor._stop = stop
    supervisor._run()
    assert len(factory.sockets) == 8
    assert stop.timed_waits == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 1.0]
    assert supervisor.retry_count == 1
    assert supervisor.reconnect_delay == 1.0
    last_login = json.loads(factory.sockets[-1].sent[0])
    assert last_login["LoginReq"] == {
        "MsgCode": 42, "ClientId": "client-1", "Token": "token-8"}
    assert last_login["UserType"] == "SELF"
    reconnect_rows = [row for row in structured_rows(caplog)
                      if row["stage"] == "order_update_reconnect"]
    assert [row["delay_seconds"] for row in reconnect_rows] == [
        1, 2, 4, 8, 16, 30, 30, 1]
    assert [row["retry_count"] for row in reconnect_rows] == [
        1, 2, 3, 4, 5, 6, 7, 1]
    assert all(row["final_outcome"] == "RECONNECT_SCHEDULED"
               for row in reconnect_rows)
    logs = combined_logs(caplog)
    assert "token-8" not in logs and "token-1" not in logs


def test_order_update_relogs_with_refreshed_token_after_reconnect(caplog):
    caplog.set_level(logging.INFO)
    factory = OrderSocketFactory()
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    tokens = iter(["first-refresh-secret", "second-refresh-secret"])
    supervisor = OrderUpdateSupervisor(
        "client-1", lambda: next(tokens), lambda payload: None,
        lambda state: None, socket_factory=factory)
    stop = BoundedStop(stop_after=2)
    supervisor._stop = stop
    supervisor._run()
    assert len(factory.sockets) == 2
    first_payload = json.loads(factory.sockets[0].sent[0])
    second_payload = json.loads(factory.sockets[1].sent[0])
    assert first_payload["LoginReq"]["Token"] == "first-refresh-secret"
    assert second_payload["LoginReq"]["Token"] == "second-refresh-secret"
    assert first_payload["LoginReq"]["MsgCode"] == 42
    assert second_payload["LoginReq"]["MsgCode"] == 42
    assert first_payload["LoginReq"]["ClientId"] == "client-1"
    assert first_payload["UserType"] == "SELF"
    assert stop.timed_waits == [1.0, 1.0]
    logs = combined_logs(caplog)
    assert "first-refresh-secret" not in logs
    assert "second-refresh-secret" not in logs


@pytest.mark.parametrize("provider_kind", ["raises", "empty"])
def test_order_update_auth_backoff_is_capped_at_ten_seconds(provider_kind, caplog):
    caplog.set_level(logging.INFO)
    factory = OrderSocketFactory()
    states: list[str] = []
    calls = {"n": 0}

    def provider():
        calls["n"] += 1
        if provider_kind == "raises":
            raise RuntimeError("provider failed token=order-provider-secret")
        return ""

    supervisor = OrderUpdateSupervisor(
        "client-1", provider, lambda payload: None, states.append,
        socket_factory=factory)
    stop = BoundedStop(stop_after=6)
    supervisor._stop = stop
    supervisor._run()
    assert factory.sockets == []
    assert calls["n"] == 6
    assert stop.timed_waits == [1.0, 2.0, 4.0, 8.0, 10.0, 10.0]
    assert supervisor.retry_count == 6
    assert states == ["AUTHENTICATION_REQUIRED"] * 6
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "order_update_auth"]
    pending = [row for row in rows
               if row["final_outcome"] == "RECONNECT_PENDING"]
    assert len(pending) == 6
    assert [row["retry_count"] for row in pending] == [1, 2, 3, 4, 5, 6]
    failed = [row for row in rows
              if row["final_outcome"] == "TOKEN_PROVIDER_FAILED"]
    if provider_kind == "raises":
        assert len(failed) == 6
        assert all(row["error"] == "RuntimeError" for row in failed)
    else:
        assert failed == []
    assert "order-provider-secret" not in combined_logs(caplog)


def test_order_update_login_send_failure_closes_socket_and_reconnects(caplog):
    caplog.set_level(logging.INFO)
    factory = OrderSocketFactory()
    factory.add(lambda sock: sock.callbacks["on_open"](sock), fail_send_times=1)
    factory.add(lambda sock: sock.callbacks["on_open"](sock))
    states: list[str] = []
    counter = {"n": 0}

    def provider():
        counter["n"] += 1
        return f"login-secret-{counter['n']}"

    supervisor = OrderUpdateSupervisor(
        "client-1", provider, lambda payload: None, states.append,
        socket_factory=factory)
    stop = BoundedStop(stop_after=2)
    supervisor._stop = stop
    supervisor._run()
    first, second = factory.sockets
    assert first.sent == [] and first.closed
    login = json.loads(second.sent[0])
    assert login["LoginReq"]["MsgCode"] == 42
    assert login["LoginReq"]["Token"] == "login-secret-2"
    assert stop.timed_waits == [1.0, 1.0]
    assert "ERROR" in states and "CONNECTED" in states
    assert "RECONNECTING" in states
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "order_update_subscribe"]
    assert len(rows) == 1
    assert rows[0]["error"] == "RuntimeError"
    assert rows[0]["final_outcome"] == "LOGIN_SEND_FAILED"
    logs = combined_logs(caplog)
    assert "hidden-order-secret" not in logs
    assert "login-secret-1" not in logs and "login-secret-2" not in logs


def test_order_update_malformed_unknown_and_callback_errors_are_isolated(caplog):
    caplog.set_level(logging.INFO)
    states: list[str] = []
    updates: list = []

    def on_update(payload):
        data = payload.get("Data")
        order_no = data.get("OrderNo") if isinstance(data, dict) else None
        if order_no == "order-bad":
            raise RuntimeError("callback failed token=order-callback-secret")
        updates.append(order_no)

    stop = threading.Event()
    factory = OrderSocketFactory()

    def behaviour(sock):
        cb = sock.callbacks
        cb["on_open"](sock)
        cb["on_message"](sock, "{not-json")
        cb["on_message"](sock, None)
        cb["on_message"](sock, json.dumps(["unexpected"]))
        cb["on_message"](sock, json.dumps({"Type": "heartbeat"}))
        for order_no in ("order-1", "order-bad", "order-2"):
            cb["on_message"](sock, json.dumps({
                "Type": "order_alert",
                "Data": {"OrderNo": order_no, "Status": "TRADED"}}))
        stop.set()

    factory.add(behaviour)
    supervisor = OrderUpdateSupervisor(
        "client-1", lambda: "token-1", on_update, states.append,
        socket_factory=factory)
    supervisor._stop = stop
    supervisor._run()
    assert updates == ["order-1", "order-2"]
    assert supervisor.malformed_messages == 3
    assert supervisor.callback_errors == 1
    assert states.count("MALFORMED_MESSAGE") == 2
    assert "CONNECTED" in states
    decode_rows = [row for row in structured_rows(caplog)
                   if row["stage"] == "order_update_decode"]
    assert [row["error"] for row in decode_rows] == [
        "JSONDecodeError", "TypeError", "UnexpectedPayload"]
    assert all(row["final_outcome"] == "MESSAGE_ISOLATED"
               for row in decode_rows)
    callback_rows = [row for row in structured_rows(caplog)
                     if row["stage"] == "order_update_callback"]
    assert len(callback_rows) == 1
    assert callback_rows[0]["symbol"] == "order-bad"
    assert callback_rows[0]["error"] == "RuntimeError"
    assert callback_rows[0]["final_outcome"] == "CALLBACK_ISOLATED"
    logs = combined_logs(caplog)
    assert "order-callback-secret" not in logs
    assert "callback failed" not in logs


def test_order_update_state_callback_errors_are_isolated(caplog):
    caplog.set_level(logging.INFO)
    updates: list = []
    stop = threading.Event()
    factory = OrderSocketFactory()

    def on_state(_state):
        raise RuntimeError("state callback failed token=order-state-secret")

    def behaviour(sock):
        sock.callbacks["on_open"](sock)
        sock.callbacks["on_message"](sock, json.dumps({
            "Type": "order_alert", "Data": {"OrderNo": "order-1"}}))
        stop.set()

    factory.add(behaviour)
    supervisor = OrderUpdateSupervisor(
        "client-1", lambda: "token-1", updates.append, on_state,
        socket_factory=factory)
    supervisor._stop = stop
    supervisor._run()
    assert updates == [{"Type": "order_alert", "Data": {"OrderNo": "order-1"}}]
    state_rows = [row for row in structured_rows(caplog)
                  if row["stage"] == "order_update_state"]
    assert len(state_rows) >= 2
    assert all(row["error"] == "RuntimeError"
               and row["final_outcome"] == "CALLBACK_ISOLATED"
               for row in state_rows)
    assert "order-state-secret" not in combined_logs(caplog)


def test_order_update_stop_closes_blocked_socket_and_thread_within_bound():
    created = threading.Event()
    entered = threading.Event()
    closed = threading.Event()

    class BlockingSocket:
        def __init__(self, url, **callbacks):
            self.url = url
            self.callbacks = callbacks
            self.sent = []
            self.kwargs = None

        def send(self, value):
            self.sent.append(value)

        def run_forever(self, **kwargs):
            self.kwargs = kwargs
            self.callbacks["on_open"](self)
            entered.set()
            closed.wait(6)

        def close(self):
            closed.set()

    sockets: list[BlockingSocket] = []

    def factory(url, **callbacks):
        sock = BlockingSocket(url, **callbacks)
        sockets.append(sock)
        created.set()
        return sock

    supervisor = OrderUpdateSupervisor(
        "client-1", lambda: "token-1", lambda payload: None,
        lambda state: None, socket_factory=factory)
    supervisor.start()
    try:
        assert created.wait(1.0)
        assert entered.wait(1.0)
        assert supervisor._thread is not None and supervisor._thread.is_alive()
        sock = sockets[0]
        assert sock.url == ORDER_UPDATE_URL
        assert sock.kwargs == {
            "ping_interval": 25, "ping_timeout": 10, "reconnect": 0,
            "skip_utf8_validation": True}
        assert json.loads(sock.sent[0])["LoginReq"]["MsgCode"] == 42
        started = time.monotonic()
        supervisor.stop()
        elapsed = time.monotonic() - started
        assert elapsed < 1.0
        assert closed.is_set()
        assert not supervisor._thread.is_alive()
        supervisor.stop()  # idempotent no-op
    finally:
        supervisor.stop()


def test_market_feed_and_order_update_sockets_operate_and_fail_independently(caplog):
    caplog.set_level(logging.INFO)
    feed_created = threading.Event()
    feed_entered = threading.Event()

    class FeedSocket:
        def __init__(self, url, **callbacks):
            self.url = url
            self.callbacks = callbacks
            self.sent = []
            self.closed = threading.Event()

        def send(self, message):
            self.sent.append(message)

        def run_forever(self, **kwargs):
            self.callbacks["on_open"](self)
            feed_entered.set()
            self.closed.wait(6)

        def close(self):
            self.closed.set()

    feed_sockets: list[FeedSocket] = []

    def feed_factory(url, **callbacks):
        sock = FeedSocket(url, **callbacks)
        feed_sockets.append(sock)
        feed_created.set()
        return sock

    order_created = threading.Event()
    order_entered = threading.Event()

    class OrderSocket:
        def __init__(self, url, **callbacks):
            self.url = url
            self.callbacks = callbacks
            self.sent = []
            self.closed = threading.Event()

        def send(self, value):
            self.sent.append(value)

        def run_forever(self, **kwargs):
            self.callbacks["on_open"](self)
            order_entered.set()
            self.closed.wait(6)

        def close(self):
            self.closed.set()

    order_sockets: list[OrderSocket] = []

    def order_factory(url, **callbacks):
        sock = OrderSocket(url, **callbacks)
        order_sockets.append(sock)
        order_created.set()
        return sock

    ticks = []
    feed_states: list[str] = []
    updates: list = []
    order_states: list[str] = []
    feed_stop = threading.Event()
    feed = DhanTickerFeed(
        "client-1", lambda: "feed-query-secret", ticks.append,
        feed_states.append, socket_factory=feed_factory)
    feed_worker = threading.Thread(
        target=feed.run, args=([("NSE_EQ", "101")], feed_stop), daemon=True)
    order = OrderUpdateSupervisor(
        "client-1", lambda: "order-login-secret", updates.append,
        order_states.append, socket_factory=order_factory)
    try:
        feed_worker.start()
        assert feed_created.wait(1.0) and feed_entered.wait(1.0)
        order.start()
        assert order_created.wait(1.0) and order_entered.wait(1.0)
        feed_sock = feed_sockets[0]
        order_sock = order_sockets[0]
        assert feed_sock is not order_sock
        assert feed_sock.url.startswith(FEED_URL)
        assert order_sock.url == ORDER_UPDATE_URL
        assert json.loads(order_sock.sent[0])["LoginReq"]["Token"] == "order-login-secret"
        assert json.loads(feed_sock.sent[0])["RequestCode"] == 15

        # A feed tick is delivered only to the feed callback.
        feed_sock.callbacks["on_data"](
            feed_sock, feed_packet(security_id=101),
            websocket.ABNF.OPCODE_BINARY, True)
        assert [tick.security_id for tick in ticks] == ["101"]
        assert updates == []

        # A malformed order-update message does not disturb the feed socket.
        feed_state_count = len(feed_states)
        order_sock.callbacks["on_message"](order_sock, "bad-order-json")
        assert order.malformed_messages == 1
        assert feed.malformed_packets == 0
        assert len(feed_states) == feed_state_count
        assert [tick.security_id for tick in ticks] == ["101"]

        # A valid order alert is delivered only to the order callback.
        order_sock.callbacks["on_message"](order_sock, json.dumps({
            "Type": "order_alert",
            "Data": {"OrderNo": "order-1", "Status": "TRADED"}}))
        assert len(updates) == 1
        assert updates[0]["Data"]["OrderNo"] == "order-1"
        assert len(ticks) == 1

        # Stopping order updates leaves the feed socket alive and delivering.
        order.stop()
        assert order_sock.closed.is_set()
        assert order._thread is not None and not order._thread.is_alive()
        assert feed_worker.is_alive() and not feed_sock.closed.is_set()
        feed_sock.callbacks["on_data"](
            feed_sock, feed_packet(security_id=102),
            websocket.ABNF.OPCODE_BINARY, True)
        assert [tick.security_id for tick in ticks] == ["101", "102"]
        logs = combined_logs(caplog)
        for secret in ("feed-query-secret", "order-login-secret"):
            assert secret not in logs
    finally:
        feed_stop.set()
        feed_worker.join(timeout=2.0)
        order.stop()
    assert not feed_worker.is_alive()


# ---------------------------------------------------------------------------
# Dhan API adapter hardening (no live orders, fake transport only)
# ---------------------------------------------------------------------------

class ApiResponse:
    def __init__(self, payload=None, status: int = 200):
        self.payload = {"ok": True} if payload is None else payload
        self.status_code = status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def json(self):
        return self.payload


class ScriptedApiSession:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[tuple] = []

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return self.handler("POST", url, kwargs)

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.handler(method, url, kwargs)


class AdvancingTime:
    """Fake time namespace whose sleep advances monotonic time instantly."""

    def __init__(self):
        self.offset = 0.0
        self.sleeps: list[float] = []

    def monotonic(self):
        return time.monotonic() + self.offset

    def sleep(self, seconds):
        self.sleeps.append(float(seconds))
        self.offset += seconds

    def time(self):
        return time.time()


class FakeClock:
    def __init__(self):
        self.current = 100.0
        self.sleeps: list[float] = []

    def monotonic(self):
        return self.current

    def sleep(self, seconds):
        self.sleeps.append(float(seconds))
        self.current += seconds

    def time(self):
        return 1700000000.0


class BlockingClock:
    def __init__(self):
        self.base = 100.0
        self._current = 100.0
        self._lock = threading.Lock()
        self.sleeps: list[float] = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block_next_sleep = False

    def monotonic(self):
        with self._lock:
            return self._current

    def sleep(self, seconds):
        with self._lock:
            self.sleeps.append(float(seconds))
        if self.block_next_sleep:
            self.block_next_sleep = False
            self.entered.set()
            if not self.release.wait(3.0):
                raise RuntimeError("test clock was not released")
        with self._lock:
            self._current += seconds

    def time(self):
        return 1700000000.0


def api_client(handler):
    session = ScriptedApiSession(handler)
    client = DhanApi("client-1", "1234", TOTP_SECRET, session)
    return client, session


def hydrate(client, token: str = "live-token"):
    now = datetime.now(IST)
    client._token = token
    client._created_at = now
    client._expires_at = now + timedelta(hours=1)
    return client


def forbidden_handler(*_args, **_kwargs):
    raise AssertionError("HTTP transport must not be called")


def test_expired_token_is_cleared_locally_without_any_http_request():
    client, session = api_client(forbidden_handler)
    client._token = "expired-token"
    client._expires_at = datetime.now(IST) - timedelta(seconds=1)
    assert client.feed_token() == ""
    assert client.authenticated is False
    with pytest.raises(RuntimeError, match="expired"):
        client._request("GET", "/orders")
    assert session.calls == []
    assert client._token == "" and client._expires_at is None
    assert client.feed_token() == "" and client.authenticated is False


def test_request_without_token_fails_before_transport():
    client, session = api_client(forbidden_handler)
    with pytest.raises(RuntimeError, match="not authenticated"):
        client._request("GET", "/profile")
    assert session.calls == []


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("method,path", [
    ("GET", "/orders"), ("POST", "/orders"), ("GET", "/profile"),
])
def test_auth_rejection_clears_token_without_retry(status, method, path):
    client, session = api_client(
        lambda m, u, k: ApiResponse({"errorCode": "auth"}, status=status))
    hydrate(client)
    with pytest.raises(RuntimeError, match="rejected the authenticated request"):
        client._request(method, path,
                        payload={} if method == "POST" else None)
    assert len(session.calls) == 1
    assert client._token == ""
    assert client.authenticated is False and client.feed_token() == ""


@pytest.mark.parametrize("exc_type", [requests.ConnectionError, requests.Timeout])
def test_get_orders_retries_transport_failure_once(exc_type, monkeypatch):
    clock = AdvancingTime()
    monkeypatch.setattr(api_module, "time", clock)
    attempts = {"n": 0}

    def handler(method, url, kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise exc_type("transient failure token=transport-secret")
        return ApiResponse([{"orderId": "o1", "orderStatus": "TRADED"}])

    client, session = api_client(handler)
    hydrate(client)
    result = client._request("GET", "/orders")
    assert result == [{"orderId": "o1", "orderStatus": "TRADED"}]
    assert [call[:2] for call in session.calls] == [
        ("GET", API_URL + "/orders"), ("GET", API_URL + "/orders")]
    assert clock.sleeps == [pytest.approx(0.1)]
    assert client._token == "live-token"


def test_get_orders_exhausts_single_retry_and_raises(monkeypatch):
    clock = AdvancingTime()
    monkeypatch.setattr(api_module, "time", clock)

    def failing_handler(method, url, kwargs):
        raise requests.ConnectionError("down token=transport-secret")

    client, session = api_client(failing_handler)
    hydrate(client)
    with pytest.raises(requests.ConnectionError):
        client._request("GET", "/orders")
    assert len(session.calls) == 2
    assert clock.sleeps == [pytest.approx(0.1)]
    assert client._token == "live-token"


def test_order_write_is_single_attempt_on_transport_failure(monkeypatch):
    clock = AdvancingTime()
    monkeypatch.setattr(api_module, "time", clock)

    def failing_handler(method, url, kwargs):
        raise requests.ConnectionError("down token=transport-secret")

    client, session = api_client(failing_handler)
    hydrate(client)
    with pytest.raises(requests.ConnectionError):
        client.market_order(
            security_id="12345", direction="LONG", quantity=1,
            correlation_id="corr-1")
    assert len(session.calls) == 1
    assert session.calls[0][:2] == ("POST", API_URL + "/orders")
    assert clock.sleeps == []
    assert client._token == "live-token"


def test_order_write_rejection_is_explicit_and_single_attempt():
    client, session = api_client(lambda m, u, k: ApiResponse(
        {"errorCode": "DH-901", "errorMessage": "rejected token=broker-secret"},
        status=400))
    hydrate(client)
    with pytest.raises(DhanOrderRejectedError, match="explicitly rejected"):
        client.market_order(
            security_id="12345", direction="SHORT", quantity=2,
            correlation_id="corr-2")
    assert len(session.calls) == 1
    assert client._token == "live-token"
    assert client.authenticated is True
    assert client.feed_token() == "live-token"


def test_order_write_rate_limit_fails_closed_as_non_retryable():
    client, session = api_client(lambda m, u, k: ApiResponse(
        {"errorCode": "429"}, status=429))
    hydrate(client)
    with pytest.raises(RuntimeError, match="rate limited") as info:
        client.market_order(
            security_id="12345", direction="LONG", quantity=1,
            correlation_id="corr-3")
    assert not isinstance(info.value, DhanOrderRejectedError)
    assert len(session.calls) == 1
    assert client._token == "live-token" and client.authenticated is True


def test_order_write_server_error_is_single_attempt_and_keeps_token():
    client, session = api_client(lambda m, u, k: ApiResponse(
        {"error": "server"}, status=500))
    hydrate(client)
    with pytest.raises(requests.HTTPError):
        client.market_order(
            security_id="12345", direction="LONG", quantity=1,
            correlation_id="corr-4")
    assert len(session.calls) == 1
    assert client._token == "live-token"


def test_get_orders_rate_limit_is_single_call_and_keeps_token():
    client, session = api_client(lambda m, u, k: ApiResponse(
        {"errorCode": "429"}, status=429))
    hydrate(client)
    with pytest.raises(requests.HTTPError):
        client._request("GET", "/orders")
    assert len(session.calls) == 1
    assert session.calls[0][:2] == ("GET", API_URL + "/orders")
    assert client._token == "live-token" and client.authenticated is True


def test_login_profile_mismatch_clears_token():
    expiry = (datetime.now(IST) + timedelta(hours=20)).isoformat()

    def handler(method, url, kwargs):
        if method == "POST" and url == AUTH_URL:
            return ApiResponse({
                "dhanClientId": "client-1", "accessToken": "fresh-token-secret",
                "expiryTime": expiry})
        if method == "GET" and url == API_URL + "/profile":
            return ApiResponse({"dhanClientId": "other-client"})
        raise AssertionError(f"unexpected {method} {url}")

    client, session = api_client(handler)
    with pytest.raises(DhanLoginError, match="^PROFILE_ACCOUNT_MISMATCH$"):
        client.login()
    assert [call[:2] for call in session.calls] == [
        ("POST", AUTH_URL), ("GET", API_URL + "/profile")]
    assert client._token == ""
    assert client._expires_at is None and client._created_at is None
    assert client.authenticated is False and client.feed_token() == ""


def test_login_profile_transport_failure_clears_token(monkeypatch):
    clock = AdvancingTime()
    monkeypatch.setattr(api_module, "time", clock)
    expiry = (datetime.now(IST) + timedelta(hours=20)).isoformat()

    def handler(method, url, kwargs):
        if method == "POST" and url == AUTH_URL:
            return ApiResponse({
                "dhanClientId": "client-1", "accessToken": "fresh-token-secret",
                "expiryTime": expiry})
        if method == "GET" and url == API_URL + "/profile":
            raise requests.ConnectionError("profile down token=profile-secret")
        raise AssertionError(f"unexpected {method} {url}")

    client, session = api_client(handler)
    with pytest.raises(DhanLoginError, match="^PROFILE_REQUEST_FAILED$") as failed:
        client.login()
    assert failed.value.__suppress_context__
    assert [call[:2] for call in session.calls] == [
        ("POST", AUTH_URL),
        ("GET", API_URL + "/profile"),
        ("GET", API_URL + "/profile")]
    assert clock.sleeps == [pytest.approx(0.1)]
    assert client._token == ""
    assert client._expires_at is None and client.authenticated is False


def test_account_books_only_performs_read_only_get_requests(monkeypatch):
    clock = AdvancingTime()
    monkeypatch.setattr(api_module, "time", clock)

    def handler(method, url, kwargs):
        assert method == "GET"
        return ApiResponse({
            API_URL + "/orders": [{"orderId": "o1"}],
            API_URL + "/trades": [],
            API_URL + "/positions": [{"securityId": "123"}],
        }[url])

    client, session = api_client(handler)
    hydrate(client)
    books = client.account_books()
    assert books == {
        "orders": [{"orderId": "o1"}], "trades": [],
        "positions": [{"securityId": "123"}]}
    assert [(call[0], call[1]) for call in session.calls] == [
        ("GET", API_URL + "/orders"),
        ("GET", API_URL + "/trades"),
        ("GET", API_URL + "/positions")]
    assert not any(call[0] == "POST" for call in session.calls)


@pytest.mark.parametrize("path,expected", [
    ("/orders", "orders"),
    ("/charts/intraday", "data"),
    ("/marketfeed/ltp", "data"),
    ("/profile", "non_trading"),
    ("/trades", "non_trading"),
    ("/positions", "non_trading"),
    ("/fundlimit", "non_trading"),
])
def test_request_bucket_mapping_separates_order_data_and_non_trading(path, expected):
    assert DhanApi._request_bucket(path) == expected


def test_request_pacing_uses_independent_schedules_per_bucket(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr(api_module, "time", clock)
    client = DhanApi("client-1", "1234", TOTP_SECRET, session=object())
    orders_interval = api_module.REQUEST_MIN_INTERVALS["orders"]
    data_interval = api_module.REQUEST_MIN_INTERVALS["data"]
    non_trading_interval = api_module.REQUEST_MIN_INTERVALS["non_trading"]
    assert len({id(lock) for lock in client._request_schedule_locks.values()}) == 3
    assert set(client._next_request_at) == {"orders", "data", "non_trading"}

    client._pace_request("/orders")
    assert clock.sleeps == []
    assert client._next_request_at["orders"] == pytest.approx(
        100.0 + orders_interval)
    assert client._next_request_at["data"] == 0.0
    assert client._next_request_at["non_trading"] == 0.0

    client._pace_request("/charts/intraday")
    assert clock.sleeps == []
    assert client._next_request_at["data"] == pytest.approx(
        100.0 + data_interval)

    client._pace_request("/marketfeed/ltp")
    assert clock.sleeps == [pytest.approx(data_interval)]
    assert clock.current == pytest.approx(100.0 + data_interval)
    assert client._next_request_at["orders"] == pytest.approx(
        100.0 + orders_interval)
    assert client._next_request_at["data"] == pytest.approx(
        100.0 + 2 * data_interval)

    client._pace_request("/orders")
    assert clock.sleeps == [pytest.approx(data_interval)]
    assert client._next_request_at["orders"] == pytest.approx(
        100.0 + data_interval + orders_interval)

    client._pace_request("/orders")
    assert clock.sleeps == [
        pytest.approx(data_interval), pytest.approx(orders_interval)]
    assert clock.current == pytest.approx(
        100.0 + data_interval + orders_interval)

    client._pace_request("/profile")
    assert clock.sleeps == [
        pytest.approx(data_interval), pytest.approx(orders_interval)]
    assert client._next_request_at["non_trading"] == pytest.approx(
        clock.current + non_trading_interval)

    client._pace_request("/trades")
    assert clock.sleeps == [
        pytest.approx(data_interval), pytest.approx(orders_interval),
        pytest.approx(non_trading_interval)]


def test_order_pacing_is_not_blocked_while_data_bucket_is_sleeping(monkeypatch):
    clock = BlockingClock()
    monkeypatch.setattr(api_module, "time", clock)
    client = DhanApi("client-1", "1234", TOTP_SECRET, session=object())
    data_interval = api_module.REQUEST_MIN_INTERVALS["data"]
    orders_interval = api_module.REQUEST_MIN_INTERVALS["orders"]
    client._pace_request("/charts/intraday")
    clock.block_next_sleep = True
    data_thread = threading.Thread(
        target=client._pace_request, args=("/marketfeed/ltp",), daemon=True)
    data_thread.start()
    assert clock.entered.wait(1.0)
    started = time.monotonic()
    client._pace_request("/orders")
    elapsed = time.monotonic() - started
    assert elapsed < 0.5
    assert client._next_request_at["orders"] == pytest.approx(
        clock.base + orders_interval)
    assert len(clock.sleeps) == 1
    assert data_thread.is_alive()
    clock.release.set()
    data_thread.join(timeout=1.0)
    assert not data_thread.is_alive()
    assert clock.sleeps == [pytest.approx(data_interval)]


# ---------------------------------------------------------------------------
# Observability sanitization
# ---------------------------------------------------------------------------

def test_observability_sanitizes_urls_tokens_and_credentials():
    raw = (
        "wss://api-feed.dhan.co?version=2&token=url-secret-value "
        "Authorization: Bearer bearer-secret-value "
        '{"token":"json-token-secret","password":"json-password-secret",'
        '"pin":"482913","totp_secret":"totp-secret-value"} '
        "password=pair-secret-value accessToken=access-secret-value")
    cleaned = sanitize(raw)
    for secret in (
        "url-secret-value", "bearer-secret-value", "json-token-secret",
        "json-password-secret", "482913", "totp-secret-value",
        "pair-secret-value", "access-secret-value", "wss://api-feed.dhan.co",
    ):
        assert secret not in cleaned


def test_safe_error_and_log_event_never_expose_exception_details(caplog):
    caplog.set_level(logging.INFO)
    assert safe_error(
        RuntimeError("token=hidden-exception-secret")) == "RuntimeError"
    assert "hidden-exception-secret" not in safe_error(
        "failed token=hidden-exception-secret")
    logger = logging.getLogger("dhan.test.observe")
    log_event(
        logger, logging.WARNING, "dhan.test",
        symbol="wss://api-feed.dhan.co?token=symbol-secret",
        stage="observe_test",
        error=RuntimeError("wss://api-feed.dhan.co?token=log-secret"),
        retry_count=2, final_outcome="ISOLATED",
        note="password=field-secret-value")
    logs = combined_logs(caplog)
    for secret in ("hidden-exception-secret", "symbol-secret", "log-secret",
                   "field-secret-value"):
        assert secret not in logs
    rows = structured_rows(caplog)
    assert any(
        row["stage"] == "observe_test" and row["error"] == "RuntimeError"
        and row["retry_count"] == 2 and row["final_outcome"] == "ISOLATED"
        for row in rows)


# ---------------------------------------------------------------------------
# Dashboard auth, readiness and mapping-refresh hardening
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _isolate_login_rate_limit():
    with service.login_attempts_lock:
        service.login_attempts.clear()
    yield
    with service.login_attempts_lock:
        service.login_attempts.clear()


def _configure_dashboard(monkeypatch, *, password: str,
                         origin: str = "https://desk.example",
                         secret: str = "dashboard-test-secret-0123456789abcdef",
                         cookie_secure: bool = False):
    monkeypatch.setenv("DASHBOARD_PASSWORD", password)
    monkeypatch.setenv("DASHBOARD_SESSION_SECRET", secret)
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", origin)
    monkeypatch.setenv("DASHBOARD_COOKIE_SECURE",
                       "true" if cookie_secure else "false")


def test_secure_text_equals_and_origin_handle_non_ascii_text(monkeypatch):
    assert service._secure_text_equals(
        "pässwörd-秘密-🔒", "pässwörd-秘密-🔒") is True
    assert service._secure_text_equals(
        "pässwörd-秘密-🔒", "pässwörd-秘密-🔓") is False
    assert service._secure_text_equals("pässwörd", "pässwörd-extra") is False
    assert service._secure_text_equals(None, "pässwörd") is False
    assert service._secure_text_equals("pässwörd".encode("utf-8"), "pässwörd") is False
    assert service._secure_text_equals("\ud800", "\ud800") is True
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", "https://désk.example/é")
    service.require_origin("https://désk.example/é")
    service.require_origin("https://désk.example/é/")
    with pytest.raises(HTTPException) as exc_info:
        service.require_origin("https://désk.example/è")
    assert exc_info.value.status_code == 403
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", "")
    with pytest.raises(HTTPException) as exc_info:
        service.require_origin("https://désk.example")
    assert exc_info.value.status_code == 403


def test_dashboard_login_accepts_non_ascii_password(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    password = "pässwörd-秘密-🔒"
    _configure_dashboard(monkeypatch, password=password)
    client = TestClient(service.app)
    headers = {"Origin": "https://desk.example"}
    wrong = client.post(
        "/api/auth/login", headers=headers,
        json={"password": "pässwörd-秘密-🔓"})
    assert wrong.status_code == 401
    ok = client.post(
        "/api/auth/login", headers=headers, json={"password": password})
    assert ok.status_code == 200 and ok.json() == {"authenticated": True}
    logs = combined_logs(caplog)
    assert password not in logs
    assert "pässwörd-秘密-🔓" not in logs


def test_login_rate_limit_is_checked_before_password_verification(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    password = "Correct-Pass-秘密-42"
    _configure_dashboard(monkeypatch, password=password, cookie_secure=False)
    password_checks: list[tuple] = []
    original = service._secure_text_equals

    def spy(left, right):
        if right == password:
            password_checks.append((left, right))
        return original(left, right)

    monkeypatch.setattr(service, "_secure_text_equals", spy)
    client = TestClient(service.app)
    headers = {"Origin": "https://desk.example"}
    for attempt in range(4):
        response = client.post(
            "/api/auth/login", headers=headers,
            json={"password": "wrong-password"})
        assert response.status_code == 401
        assert len(password_checks) == attempt + 1
    fifth = client.post(
        "/api/auth/login", headers=headers, json={"password": "wrong-password"})
    assert fifth.status_code == 429
    assert len(password_checks) == 5
    sixth = client.post(
        "/api/auth/login", headers=headers, json={"password": password})
    assert sixth.status_code == 429
    assert len(password_checks) == 5, (
        "rate-limited attempt must not verify the password")
    assert "set-cookie" not in {key.lower() for key in sixth.headers.keys()}
    with service.login_attempts_lock:
        assert len(service.login_attempts.get("testclient", [])) == 5
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "dashboard_login"]
    assert [row["final_outcome"] for row in rows] == (
        ["DENIED"] * 5 + ["RATE_LIMITED"])
    assert rows[-1]["error"] == "RateLimited"
    assert rows[-1]["retry_count"] == 5
    logs = combined_logs(caplog)
    assert password not in logs and "wrong-password" not in logs


def test_login_rate_limit_window_expiry_allows_login_and_clears_attempts(monkeypatch):
    password = "window-pass"
    _configure_dashboard(monkeypatch, password=password, cookie_secure=False)
    client = TestClient(service.app)
    with service.login_attempts_lock:
        service.login_attempts["testclient"] = [
            time.monotonic() - service.LOGIN_WINDOW_SECONDS - 5] * 5
    ok = client.post(
        "/api/auth/login", headers={"Origin": "https://desk.example"},
        json={"password": password})
    assert ok.status_code == 200
    with service.login_attempts_lock:
        assert "testclient" not in service.login_attempts


@pytest.mark.parametrize("cookie_secure,base_url", [
    (False, "http://testserver"), (True, "https://testserver"),
])
def test_successful_login_sets_scoped_cookie_without_leaking_secrets(
        cookie_secure, base_url, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    password = "Login-Pass-秘密-987"
    signing_secret = "dashboard-signing-secret-0123456789abcdef-XYZ"
    _configure_dashboard(
        monkeypatch, password=password, secret=signing_secret,
        cookie_secure=cookie_secure)
    client = TestClient(service.app, base_url=base_url)
    headers = {"Origin": "https://desk.example"}
    response = client.post(
        "/api/auth/login", headers=headers, json={"password": password})
    assert response.status_code == 200
    assert response.json() == {"authenticated": True}
    cookie_header = response.headers["set-cookie"]
    assert "dhan_desk_session=" in cookie_header
    attributes = [part.strip().lower() for part in cookie_header.split(";")]
    assert "httponly" in attributes
    assert "samesite=strict" in attributes
    assert "path=/" in attributes
    assert "max-age=43200" in attributes
    assert ("secure" in attributes) is cookie_secure
    cookie_value = cookie_header.split("dhan_desk_session=", 1)[1].split(";", 1)[0]
    assert cookie_value
    assert password not in cookie_header and signing_secret not in cookie_header
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "dashboard_login"]
    assert rows and rows[-1]["final_outcome"] == "AUTHENTICATED"
    assert rows[-1]["error"] == "-"
    logs = combined_logs(caplog)
    for secret in (password, signing_secret, cookie_value):
        assert secret not in logs
    assert client.post("/api/auth/logout", headers=headers).status_code == 200
    assert client.get("/api/state").status_code == 401


def test_runtime_readiness_and_ready_tolerate_ledger_session_and_control_failures(monkeypatch):
    class BrokenLedger:
        def session(self, day):
            raise RuntimeError("session down token=db-secret")

        def read_control(self):
            raise RuntimeError("control down token=db-secret")

    monkeypatch.setattr(service, "ledger", BrokenLedger())
    monkeypatch.setattr(service, "dhan", None)
    monkeypatch.setattr(service, "session_coordinator", None)
    monkeypatch.setattr(service, "execution_runtime", None)
    monkeypatch.setattr(service, "order_update_state", "DISCONNECTED")
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)
    monkeypatch.setattr(service, "load_universe", lambda: {"ABC"})
    checks = service.runtime_readiness()
    assert checks["ledger_healthy"] is False
    assert checks["mapping_fresh"] is False
    assert checks["opening_candle_complete"] is False
    assert checks["market_feed_fresh"] is False
    assert checks["live_switch"] is False
    assert checks["dhan_authenticated"] is False
    client = TestClient(service.app)
    response = client.get("/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["ready"] is False
    assert body["live_switch"] is False
    assert body["checks"]["ledger"] is True
    assert body["checks"]["universe_loaded"] is True
    assert body["checks"]["execution_runtime"] is False
    assert body["checks"]["ledger_healthy"] is False
    assert body["checks"]["live_switch"] is False


def test_runtime_readiness_keeps_fresh_mapping_when_control_or_ranges_read_fails(monkeypatch):
    class PartialLedger:
        def session(self, day):
            return {
                "selection": [{"symbol": "ABC", "direction": "LONG"}],
                "mapping": {"ABC": {"security_id": "123"}},
                "locked": True}

        def read_control(self):
            raise RuntimeError("control unavailable token=db-secret")

        def opening_ranges(self, day):
            return {"ABC": {"high": "101", "low": "99"}}

    monkeypatch.setattr(service, "ledger", PartialLedger())
    monkeypatch.setattr(service, "dhan", None)
    monkeypatch.setattr(service, "session_coordinator", None)
    monkeypatch.setattr(service, "order_update_state", "DISCONNECTED")
    monkeypatch.setattr(service, "last_broker_books_monotonic", 0.0)
    monkeypatch.setattr(service, "last_broker_books_error", None)
    checks = service.runtime_readiness()
    assert checks["mapping_fresh"] is True
    assert checks["opening_candle_complete"] is True
    assert checks["ledger_healthy"] is False
    assert checks["live_switch"] is False

    class RangesFailLedger(PartialLedger):
        def opening_ranges(self, day):
            raise RuntimeError("ranges query failed token=db-secret")

    monkeypatch.setattr(service, "ledger", RangesFailLedger())
    checks = service.runtime_readiness()
    assert checks["mapping_fresh"] is True
    assert checks["opening_candle_complete"] is False
    assert checks["ledger_healthy"] is False


def test_refresh_mapping_lookup_failure_returns_503_without_mutation_or_secret_leak(
        monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    password = "mapping-pass-秘密"
    _configure_dashboard(monkeypatch, password=password, cookie_secure=False)

    class MappingLedger:
        def __init__(self):
            self.save_calls = 0
            self.session_calls = 0

        def session(self, day):
            self.session_calls += 1
            return {
                "session_date": day.isoformat(),
                "selection": [{"symbol": "ABC", "direction": "LONG"}],
                "sha256": "digest", "locked": True, "updated_at": None,
                "mapping": None}

        def save_mapping(self, *args):
            self.save_calls += 1

        def opening_ranges(self, day):
            return {}

    ledger = MappingLedger()

    class ForbiddenRuntime:
        def load_session(self, *args, **kwargs):
            raise AssertionError("runtime must not be mutated")

    class ForbiddenCoordinator:
        def configure(self, *args, **kwargs):
            raise AssertionError("coordinator must not be reconfigured")

    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "execution_runtime", ForbiddenRuntime())
    monkeypatch.setattr(service, "session_coordinator", ForbiddenCoordinator())
    monkeypatch.setattr(service, "load_universe", lambda: {"ABC"})

    def fail_lookup(symbols, allowed):
        raise requests.ConnectionError(
            "lookup failed https://images.dhan.co/api-scrip-master.csv?token=map-secret")

    monkeypatch.setattr(service.instrument_master, "resolve_partial", fail_lookup)
    client = TestClient(service.app)
    origin = {"Origin": "https://desk.example"}
    login_response = client.post(
        "/api/auth/login", headers=origin, json={"password": password})
    assert login_response.status_code == 200
    response = client.post("/api/mapping/refresh", headers=origin)
    assert response.status_code == 503
    assert response.json()["detail"] == "Dhan mapping refresh failed: ConnectionError"
    assert ledger.save_calls == 0
    assert ledger.session_calls == 1
    rows = [row for row in structured_rows(caplog)
            if row["stage"] == "mapping_refresh"]
    assert len(rows) == 1
    assert rows[0]["error"] == "ConnectionError"
    assert rows[0]["final_outcome"] == "FAILED"
    logs = combined_logs(caplog)
    assert "map-secret" not in logs
    assert "lookup failed" not in logs
    assert "images.dhan.co" not in logs
    assert "map-secret" not in response.text
