"""Durable, per-position cancellation and replacement of stalled EOD exits."""
from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal

from dhan_desk_v2.observability import log_event

logger = logging.getLogger(__name__)
TERMINAL = {"TRADED", "FILLED", "CANCELLED", "REJECTED", "EXPIRED"}
PENDING = {"PENDING", "TRANSIT", "OPEN", "PART_TRADED", "PARTIALLY_FILLED"}


def rows(value):
    if isinstance(value, dict):
        value = value.get("data")
    if not isinstance(value, list) or any(not isinstance(row, dict) for row in value):
        raise ValueError("Malformed broker book")
    return value


class EodExitRecovery:
    def __init__(self, *, broker, ledger, runtime, clock=lambda:datetime.now(timezone.utc)):
        self.broker, self.ledger, self.runtime, self.clock = broker, ledger, runtime, clock
        self._pool = ThreadPoolExecutor(max_workers=5, thread_name_prefix="dhan-v2-eod")
        self._guard = threading.Lock()
        self._running = set()
        self._closed = False
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        with self._guard:
            if self._closed or self._thread is not None:
                return
            self._thread = threading.Thread(target=self._loop,
                name="dhan-v2-eod-watchdog", daemon=True)
            self._thread.start()

    def _loop(self):
        while not self._stop.wait(0.25):
            try:
                self.tick()
            except Exception as exc:
                log_event(logger, logging.ERROR, "dhan.eod_recovery",
                    stage="recovery_scan", error=exc, retry_count=0,
                    final_outcome="RETRY_NEXT_SCAN")

    def tick(self):
        if not self.broker.authenticated:
            return
        for intent in self.ledger.eod_exit_candidates():
            with self._guard:
                key = intent["intent_id"]
                if self._closed or key in self._running:
                    continue
                self._running.add(key)
                future = self._pool.submit(self.check, intent)
            future.add_done_callback(lambda _done, key=key:self._finished(key))

    def _finished(self, key):
        with self._guard:
            self._running.discard(key)

    def snapshot(self):
        with self._guard:
            return {"state":"RUNNING" if self._thread and self._thread.is_alive()
                    and not self._closed else "STOPPED",
                    "active_recoveries":len(self._running),
                    "pending_order_seconds":2,"scan_interval_seconds":0.25,
                    "maximum_cancel_attempts":3}

    def check(self, candidate):
        try:
            with self.ledger.eod_exit_lock(candidate["intent_id"]) as owned:
                if not owned:
                    return
                intent = self.ledger.claim_eod_recovery(
                    candidate["intent_id"], candidate["broker_order_id"])
                if intent is None:
                    return
                payload = intent["detail"]
                stamp = payload.get("submitted_at") or intent["created_at"]
                submitted = datetime.fromisoformat(stamp)
                if submitted.tzinfo is None:
                    submitted = submitted.replace(tzinfo=timezone.utc)
                if (self.clock() - submitted).total_seconds() < 2:
                    return
                self._recover(intent)
        except Exception as exc:
            log_event(logger, logging.WARNING, "dhan.eod_recovery",
                symbol=candidate.get("symbol"), stage="exit_recovery",
                error=exc, retry_count=len(candidate.get("detail", {}).get("eod_attempts", [])),
                final_outcome="WAIT_FOR_BROKER_CONFIRMATION")

    def _read(self, intent):
        books = self.broker.account_books()
        orders, trades, positions = (rows(books[key]) for key in ("orders","trades","positions"))
        matches = [row for row in orders if (
            intent["broker_order_id"] and str(row.get("orderId") or "") == intent["broker_order_id"])
            or (intent["correlation_id"] and str(row.get("correlationId") or "") == intent["correlation_id"])]
        if len(matches) != 1:
            raise ValueError("Cannot identify exactly one EOD broker order")
        order = matches[0]
        if (str(order.get("securityId") or "") != str(intent["security_id"])
                or str(order.get("orderType") or "").upper() != "MARKET"
                or str(order.get("productType") or "").upper() != "INTRADAY"):
            raise ValueError("EOD broker order identity mismatch")
        return order, trades, positions

    def _recover(self, intent):
        if intent["broker_order_id"] is None and intent["detail"].get("known_unsent"):
            local = next((p for p in self.ledger.open_positions(None)
                          if p.position_id==intent["position_id"]),None)
            if local is not None and local.quantity == intent["quantity"]:
                self.runtime._submit(kind="EXIT", session=local.session_date,
                    symbol=local.symbol, security_id=local.security_id,
                    direction="SHORT" if local.direction=="LONG" else "LONG",
                    quantity=local.quantity, position_id=local.position_id, reason="EOD",
                    reserved_exit=intent)
            return
        order, trades, positions = self._read(intent)
        order_id = str(order.get("orderId") or "")
        if not order_id:
            raise ValueError("Missing broker order identifier")
        if intent["broker_order_id"] is None:
            # An earlier submission may have timed out after broker acceptance.
            self.ledger.update_intent(intent["intent_id"], "EXIT_RECOVERY",
                                      {"broker_order_id":order_id})
            intent = {**intent, "broker_order_id":order_id}
        status = str(order.get("orderStatus") or "").upper()
        if status in PENDING:
            prior = intent["detail"]
            cancellation_at = prior.get("cancel_requested_at")
            elapsed = (self.clock() - datetime.fromisoformat(cancellation_at)).total_seconds() if cancellation_at else 2
            attempts = int(prior.get("cancel_attempts") or 0) if prior.get("cancel_requested_for")==order_id else 0
            if attempts >= 3 and not prior.get("manual_action_required"):
                self.ledger.update_intent(intent["intent_id"], "EXIT_RECOVERY",
                    {"manual_action_required":True,"stage":"EOD_CANCELLATION_UNCONFIRMED"})
                log_event(logger, logging.ERROR, "dhan.eod_recovery",symbol=intent["symbol"],
                    stage="cancel_confirmation",error="CancellationUnconfirmed",
                    retry_count=attempts,final_outcome="MANUAL_ACTION_REQUIRED")
            if attempts < 3 and elapsed >= 2:
                # Persist before the one-attempt write. After a timeout, read
                # the broker status before deciding whether cancellation worked.
                self.ledger.update_intent(intent["intent_id"], "EXIT_RECOVERY",
                    {"cancel_requested_for":order_id, "cancel_attempts":attempts+1,
                     "cancel_requested_at":self.clock().isoformat(),"stage":"EOD_CANCEL_REQUESTED"})
                self.broker.cancel_order(order_id)
                order, trades, positions = self._read(intent)
                status = str(order.get("orderStatus") or "").upper()
        if status not in TERMINAL:
            return
        self._complete_attempt(intent, order, trades, positions)

    def _complete_attempt(self, intent, order, trades, positions):
        order_id = str(order["orderId"])
        local = next((p for p in self.ledger.open_positions(None)
                      if p.position_id == intent["position_id"]), None)
        if local is None:
            return
        matching = [p for p in positions if str(p.get("securityId")) == str(intent["security_id"])
                    and str(p.get("productType") or "").upper() == "INTRADAY"]
        if len(matching) > 1:
            raise ValueError("Ambiguous broker position")
        net = int(matching[0]["netQty"]) if matching else 0
        if net and (net > 0) != (local.direction == "LONG"):
            raise ValueError("Broker position direction changed")
        remaining = abs(net)
        fills = [t for t in trades if str(t.get("orderId")) == order_id]
        quantity = sum(int(t["tradedQuantity"]) for t in fills)
        amount = sum((Decimal(str(t["tradedPrice"])) * int(t["tradedQuantity"])
                      for t in fills), Decimal(0))
        expected = int(intent["quantity"]) - quantity
        if expected < 0 or remaining != expected:
            raise ValueError("Position and trade book quantities disagree")
        status = str(order["orderStatus"]).upper()
        if remaining == 0 and quantity == 0:
            raise ValueError("Flat broker snapshot without an exit fill")
        if status in {"TRADED", "FILLED"} and remaining:
            raise ValueError("Filled order with remaining position")
        if local.quantity > remaining:
            if not fills or quantity <= 0 or local.quantity != int(intent["quantity"]):
                raise ValueError("Cannot account for partial exit fills")
            self.ledger.settle_position_exit(position_id=local.position_id,
                intent_id=intent["intent_id"], exit_price=amount/quantity, exit_reason="EOD",
                terminal=remaining == 0, remaining_quantity=remaining)
        elif local.quantity < remaining:
            raise ValueError("Broker exposure exceeds local position")
        if remaining == 0:
            self.ledger.update_intent(intent["intent_id"], "FILLED", {"reconciled":True})
            self.runtime.refresh_positions()
            return
        if status not in {"CANCELLED","REJECTED","EXPIRED"}:
            return
        record = self.ledger.prepare_eod_replacement(intent["intent_id"], order_id, remaining,
                                                      self.clock().isoformat())
        if record is None:
            return
        self.runtime.refresh_positions()
        result = self.runtime._submit(kind="EXIT",
            session=local.session_date, symbol=local.symbol, security_id=local.security_id,
            direction="SHORT" if local.direction=="LONG" else "LONG", quantity=remaining,
            position_id=local.position_id, reason="EOD", reserved_exit=record)
        log_event(logger, logging.INFO, "dhan.eod_recovery", symbol=local.symbol,
            stage="exit_replaced", retry_count=len(intent["detail"].get("eod_attempts", []))+1,
            final_outcome=result["status"], remaining_quantity=remaining)

    def stop(self):
        with self._guard:
            self._closed = True
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        self._pool.shutdown(wait=True, cancel_futures=False)
