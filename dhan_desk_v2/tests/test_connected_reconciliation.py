import threading
import time
from types import SimpleNamespace

import dhan_desk_v2.app as service


def test_runtime_worker_reconciles_while_order_socket_is_connected(monkeypatch):
    stop = threading.Event()
    reconciled = threading.Event()
    calls = []

    monkeypatch.setattr(service, "stop_runtime", stop)
    monkeypatch.setattr(service, "execution_runtime",
                        SimpleNamespace(on_timer=lambda: None))
    monkeypatch.setattr(service, "ledger", object())
    monkeypatch.setattr(service, "dhan", object())
    monkeypatch.setattr(service, "order_update_state", "CONNECTED")
    monkeypatch.setattr(service, "last_normal_reconcile_poll", 0.0)

    def reconcile():
        calls.append(time.monotonic())
        reconciled.set()

    monkeypatch.setattr(service, "reconcile_broker_books", reconcile)
    worker = threading.Thread(target=service.runtime_worker, daemon=True)
    worker.start()
    try:
        assert reconciled.wait(2.0)
        assert calls
    finally:
        stop.set()
        worker.join(timeout=2)
        assert not worker.is_alive()
