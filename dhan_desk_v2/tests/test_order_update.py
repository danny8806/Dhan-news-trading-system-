import json
import threading
import time

from dhan_desk_v2.order_update import OrderUpdateSupervisor


class FakeSocket:
    instances = []

    def __init__(self, url, **callbacks):
        self.url = url
        self.callbacks = callbacks
        self.sent = []
        self.closed = threading.Event()
        FakeSocket.instances.append(self)

    def send(self, value):
        self.sent.append(value)

    def run_forever(self, **kwargs):
        self.callbacks["on_open"](self)
        self.callbacks["on_message"](self, json.dumps({
            "Type": "order_alert",
            "Data": {"OrderNo": "order-1", "Status": "TRADED"},
        }))
        self.closed.wait(1)

    def close(self):
        self.closed.set()


def test_order_update_supervisor_authenticates_and_forwards_messages():
    FakeSocket.instances.clear()
    updates = []
    states = []
    supervisor = OrderUpdateSupervisor("client-1", lambda: "token-1",
        updates.append, states.append, socket_factory=FakeSocket)
    supervisor.start()
    deadline = time.monotonic() + 1
    while not updates and time.monotonic() < deadline:
        time.sleep(0.01)
    supervisor.stop()

    assert updates[0]["Data"]["OrderNo"] == "order-1"
    assert json.loads(FakeSocket.instances[0].sent[0])["LoginReq"]["MsgCode"] == 42
    assert "CONNECTED" in states
