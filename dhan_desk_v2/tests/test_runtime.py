from datetime import date, datetime
from decimal import Decimal
import time
from zoneinfo import ZoneInfo

from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position


IST=ZoneInfo("Asia/Kolkata")


class Store:
    def __init__(self,positions=None):
        self.positions=list(positions or [])
        self.intents={}
    def reserve_intent(self,record):
        current=self.intents.get(record["intent_id"])
        if current and current["status"]!="BLOCKED_BEFORE_SEND":
            return False
        self.intents[record["intent_id"]]={**record,"status":"RESERVED"}
        return True
    def update_intent(self,intent_id,status,detail):
        self.intents[intent_id].update(status=status,**detail)
    def open_positions(self,day): return list(self.positions)
    def confirm_position(self,*args): pass


class Broker:
    def __init__(self,raises=False):
        self.calls=[]
        self.raises=raises
    def market_order(self,**payload):
        self.calls.append(payload)
        if self.raises: raise TimeoutError("mock transport timeout")
        return {"orderId":f"mock-{len(self.calls)}"}


class RejectThenAcceptBroker(Broker):
    def market_order(self, **payload):
        self.calls.append(payload)
        if len(self.calls) == 1:
            from dhan_desk_v2.dhan_api import DhanOrderRejectedError
            raise DhanOrderRejectedError("explicit mock rejection")
        return {"orderId":f"mock-{len(self.calls)}"}


class EntryRejectThenAcceptBroker(RejectThenAcceptBroker):
    pass


def ready(**overrides):
    result={key:True for key in (
        "research_complete","dhan_authenticated","account_bound","trading_ip_verified",
        "ledger_healthy","mapping_fresh","opening_candle_complete","market_feed_fresh",
        "broker_books_fresh","market_window","order_update_connected","live_switch")}
    result.update(overrides)
    return result


def test_fresh_orb_cross_submits_once_through_mock_broker():
    now=[datetime(2026,12,18,9,20,tzinfo=IST)]
    store=Store()
    broker=Broker()
    runtime=DhanExecutionRuntime(broker=broker,store=store,readiness=lambda:ready(),
        settings=lambda:DeskSettings(quantity=2),clock=lambda:now[0])
    runtime.load_session(date(2026,12,18),[{"symbol":"ABC","direction":"LONG"}],
        {"ABC":{"security_id":"12345"}},{"ABC":{"high":"100","low":"95"}})
    stamp=datetime(2026,12,18,3,50,tzinfo=ZoneInfo("UTC"))
    runtime.on_tick(Tick("12345",Decimal("100"),stamp,1,stamp))
    result=runtime.on_tick(Tick("12345",Decimal("100.1"),stamp,1,stamp))
    assert result[0]["status"]=="ACKNOWLEDGED"
    assert len(broker.calls)==1
    assert broker.calls[0]["security_id"]=="12345"
    assert broker.calls[0]["direction"]=="LONG" and broker.calls[0]["quantity"]==2


def test_entry_retries_once_after_explicit_rejection():
    now=[datetime(2026,12,18,9,20,tzinfo=IST)]
    store=Store()
    broker=EntryRejectThenAcceptBroker()
    runtime=DhanExecutionRuntime(broker=broker,store=store,readiness=lambda:ready(),
        settings=lambda:DeskSettings(quantity=2),clock=lambda:now[0])
    runtime.load_session(date(2026,12,18),[{"symbol":"ABC","direction":"LONG"}],
        {"ABC":{"security_id":"12345"}},{"ABC":{"high":"100","low":"95"}})
    stamp=datetime(2026,12,18,3,50,tzinfo=ZoneInfo("UTC"))
    runtime.on_tick(Tick("12345",Decimal("99"),stamp,1,stamp))
    result=runtime.on_tick(Tick("12345",Decimal("100.1"),stamp,1,stamp))
    assert result[0]["status"]=="ACKNOWLEDGED"
    assert result[0]["attempts"]==2
    assert len(broker.calls)==2


def test_entry_is_not_blocked_by_market_feed_freshness_gate():
    now=datetime(2026,12,18,9,20,tzinfo=IST)
    store=Store()
    broker=Broker()
    runtime=DhanExecutionRuntime(broker=broker,store=store,
        readiness=lambda:ready(market_feed_fresh=False),settings=lambda:DeskSettings(),clock=lambda:now)
    runtime.load_session(date(2026,12,18),[{"symbol":"ABC","direction":"LONG"}],
        {"ABC":{"security_id":"12345"}},{"ABC":{"high":"100","low":"95"}})
    stamp=now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("12345",Decimal("100"),stamp,1,stamp))
    result=runtime.on_tick(Tick("12345",Decimal("101"),stamp,1,stamp))
    assert result[0]["status"]=="ACKNOWLEDGED"
    assert len(broker.calls)==1


def test_eod_timer_submits_without_a_market_tick_and_unknown_is_not_retried():
    day=date(2026,12,18)
    position=Position("pos-1",day,"ABC","12345","LONG",2,Decimal("100"),
                      Decimal("105"),Decimal("95"),None)
    now=datetime(2026,12,18,15,0,tzinfo=IST)
    store=Store([position])
    broker=Broker(raises=True)
    runtime=DhanExecutionRuntime(broker=broker,store=store,
        readiness=lambda:ready(market_feed_fresh=False),settings=lambda:DeskSettings(eod_time="15:00"),
        clock=lambda:now)
    runtime.load_session(day,[{"symbol":"ABC","direction":"LONG"}],
        {"ABC":{"security_id":"12345"}})
    first=runtime.on_timer()
    second=runtime.on_timer()
    assert first[0]["status"]=="SUBMISSION_UNKNOWN"
    assert second[0]["status"]=="DUPLICATE_OR_ALREADY_RESERVED"
    assert len(broker.calls)==1


def test_eod_timer_waits_until_configured_exit_time():
    position=Position("pos-1",date(2026,12,18),"ABC","12345","LONG",1,
                      Decimal("100"),Decimal("105"),Decimal("95"),None)
    now=datetime(2026,12,18,14,59,tzinfo=IST)
    broker=Broker()
    runtime=DhanExecutionRuntime(broker=broker,store=Store([position]),readiness=lambda:ready(),
        settings=lambda:DeskSettings(eod_time="15:00"),clock=lambda:now)
    runtime.load_session(date(2026,12,18),[],{},None)
    assert runtime.on_timer()==[]
    assert broker.calls==[]


def test_exit_retries_once_after_explicit_rejection_and_never_retries_unknown():
    day=date(2026,12,18)
    position=Position("pos-1",day,"ABC","12345","LONG",1,Decimal("100"),
                      Decimal("105"),Decimal("95"),None)
    now=datetime(2026,12,18,15,0,tzinfo=IST)
    broker=RejectThenAcceptBroker()
    runtime=DhanExecutionRuntime(broker=broker,store=Store([position]),
        readiness=lambda:ready(),settings=lambda:DeskSettings(eod_time="15:00"),clock=lambda:now)
    runtime.load_session(day,[],{"ABC":{"security_id":"12345"}})
    result=runtime.on_timer()
    assert result[0]["status"]=="ACKNOWLEDGED"
    assert result[0]["attempts"]==2
    assert len(broker.calls)==2


def test_async_worker_exception_is_recorded():
    class BrokenStore(Store):
        def reserve_intent(self, record):
            raise RuntimeError("persistence unavailable")

    now=[datetime(2026,12,18,9,20,tzinfo=IST)]
    runtime=DhanExecutionRuntime(broker=Broker(),store=BrokenStore(),
        readiness=lambda:ready(),settings=lambda:DeskSettings(quantity=2),
        clock=lambda:now[0],async_orders=True)
    try:
        runtime.load_session(date(2026,12,18),[{"symbol":"ABC","direction":"LONG"}],
            {"ABC":{"security_id":"12345"}},{"ABC":{"high":"100","low":"95"}})
        stamp=now[0].astimezone(ZoneInfo("UTC"))
        runtime.on_tick(Tick("12345",Decimal("99"),stamp,1,stamp))
        result=runtime.on_tick(Tick("12345",Decimal("100.1"),stamp,1,stamp))
        assert result[0]["status"] == "QUEUED"
        deadline=time.monotonic()+2
        while not runtime.worker_errors() and time.monotonic()<deadline:
            time.sleep(0.01)
        assert runtime.worker_errors() == ["RuntimeError"]
    finally:
        runtime.stop()


def test_async_order_capacity_defaults_to_dhan_order_limit(monkeypatch):
    monkeypatch.delenv("DHAN_ORDER_WORKERS", raising=False)
    runtime = DhanExecutionRuntime(broker=Broker(), store=Store(),
        readiness=lambda: ready(), settings=lambda: DeskSettings(),
        async_orders=True)
    try:
        assert runtime._order_workers == 25
    finally:
        runtime.stop()


def test_eod_exit_is_not_blocked_by_ledger_health_for_other_symbols():
    day=date(2026,12,18)
    position=Position("pos-1",day,"ABC","12345","LONG",1,Decimal("100"),
                      Decimal("105"),Decimal("95"),None)
    now=datetime(2026,12,18,15,0,tzinfo=IST)
    broker=Broker()
    runtime=DhanExecutionRuntime(
        broker=broker, store=Store([position]),
        readiness=lambda:ready(ledger_healthy=False),
        settings=lambda:DeskSettings(eod_time="15:00"), clock=lambda:now)
    runtime.load_session(day,[],{"ABC":{"security_id":"12345"}})
    result=runtime.on_timer()
    assert result[0]["status"]=="ACKNOWLEDGED"
    assert len(broker.calls)==1
