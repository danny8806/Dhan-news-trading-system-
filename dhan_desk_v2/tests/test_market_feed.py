import json
import struct
from datetime import datetime, timezone

import pytest

from dhan_desk_v2.market_feed import DhanTickerFeed, decode_ticker, subscription_messages
from dhan_desk_v2.feed_supervisor import FeedSupervisor
from datetime import datetime
from zoneinfo import ZoneInfo
import threading


def packet(code=2,segment=1,security_id=12345,ltp=100.5,ltt=1797651900):
    return struct.pack("<BHBIfI",code,16,segment,security_id,ltp,ltt)


def test_ticker_packet_is_decoded_and_validated():
    tick=decode_ticker(packet())
    assert tick.security_id=="12345" and tick.price==100.5
    assert tick.exchange_time==datetime.fromtimestamp(1797651900,timezone.utc)
    assert decode_ticker(packet(code=7)) is None
    with pytest.raises(ValueError): decode_ticker(b"short")
    with pytest.raises(ValueError): decode_ticker(packet(segment=2))


def test_subscriptions_are_exact_nse_and_batched():
    messages=subscription_messages([("NSE_EQ",str(i)) for i in range(1,102)])
    rows=[json.loads(x) for x in messages]
    assert [r["InstrumentCount"] for r in rows]==[100,1]
    assert rows[0]["RequestCode"]==15
    with pytest.raises(ValueError): subscription_messages([("BSE_EQ","1")])


def test_supervisor_connects_immediately_when_exact_mapping_is_ready_preopen():
    ist=ZoneInfo("Asia/Kolkata")
    started=threading.Event()
    class FakeFeed:
        def __init__(self,client_id,token_provider,on_tick,on_state): self.on_state=on_state
        def run(self,instruments,stop):
            started.set()
            self.on_state("CONNECTED")
            stop.wait()
    supervisor=FeedSupervisor("1234567890",lambda:"mock-token",lambda tick:None,
        lambda state:None,feed_factory=FakeFeed,
        clock=lambda:datetime(2026,12,18,8,30,tzinfo=ist))
    supervisor.configure(["12345"])
    assert started.wait(1)
    supervisor.stop()


def test_supervisor_stays_connected_until_stopped_even_after_market_hours():
    ist=ZoneInfo("Asia/Kolkata")
    started=threading.Event()
    class FakeFeed:
        def __init__(self,*args): pass
        def run(self,instruments,stop): started.set()
    states=[]
    supervisor=FeedSupervisor("1234567890",lambda:"mock-token",lambda tick:None,
        states.append,feed_factory=FakeFeed,
        clock=lambda:datetime(2026,12,18,15,6,tzinfo=ist))
    supervisor.configure(["12345"])
    assert started.wait(1)
    supervisor.stop()
    assert supervisor.state=="STOPPED"


def test_changed_mapping_stops_old_subscription_before_starting_new_one():
    ist=ZoneInfo("Asia/Kolkata")
    lock=threading.Lock()
    active=0
    max_active=0
    subscriptions=[]
    started=[threading.Event(),threading.Event()]
    class FakeFeed:
        def __init__(self,*args): pass
        def run(self,instruments,stop):
            nonlocal active,max_active
            with lock:
                index=len(subscriptions)
                subscriptions.append(list(instruments))
                active+=1
                max_active=max(max_active,active)
                started[index].set()
            stop.wait()
            with lock:
                active-=1
    supervisor=FeedSupervisor("1234567890",lambda:"mock-token",lambda tick:None,
        lambda state:None,feed_factory=FakeFeed,
        clock=lambda:datetime(2026,12,18,8,30,tzinfo=ist))
    supervisor.configure(["12345"])
    assert started[0].wait(1)
    supervisor.configure(["67890"])
    assert started[1].wait(1)
    assert max_active==1
    assert subscriptions==[[ ("NSE_EQ","12345") ],[("NSE_EQ","67890")]]
    supervisor.clear()
    assert supervisor.state=="WAITING_FOR_MAPPING"


def test_websocket_adapter_connects_subscribes_and_delivers_mocked_tick():
    stopped=threading.Event()
    received=[]
    class Socket:
        def __init__(self,url,**callbacks): self.url=url;self.callbacks=callbacks;self.sent=[]
        def send(self,message): self.sent.append(json.loads(message))
        def run_forever(self,**kwargs):
            self.callbacks["on_open"](self)
            self.callbacks["on_data"](self,packet(),2,True)
        def close(self): pass
    sockets=[]
    def factory(url,**callbacks):
        socket=Socket(url,**callbacks);sockets.append(socket);return socket
    client=DhanTickerFeed("1234567890",lambda:"fixture-token",
        lambda tick:(received.append(tick),stopped.set()),lambda state:None,factory)
    client.run([("NSE_EQ","12345")],stopped)
    assert len(sockets)==1
    assert sockets[0].url.startswith("wss://api-feed.dhan.co?version=2&")
    assert sockets[0].sent[0]["InstrumentList"]==[{"ExchangeSegment":"NSE_EQ","SecurityId":"12345"}]
    assert received[0].security_id=="12345" and received[0].generation==1


def test_websocket_stop_closes_a_blocked_socket():
    entered=threading.Event()
    closed=threading.Event()
    stop=threading.Event()
    class Socket:
        def __init__(self,url,**callbacks): self.callbacks=callbacks
        def send(self,message): pass
        def run_forever(self,**kwargs):
            self.callbacks["on_open"](self)
            entered.set()
            closed.wait(2)
        def close(self): closed.set()
    feed=DhanTickerFeed("1234567890",lambda:"fixture-token",lambda tick:None,
        lambda state:None,lambda url,**callbacks:Socket(url,**callbacks))
    worker=threading.Thread(target=feed.run,args=([("NSE_EQ","12345")],stop),daemon=True)
    worker.start()
    assert entered.wait(1)
    stop.set()
    worker.join(1)
    assert closed.is_set() and not worker.is_alive()

