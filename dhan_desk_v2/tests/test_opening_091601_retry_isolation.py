"""Tomorrow-clock replay of the real coordinator. No network or order client."""
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from datetime import datetime,timedelta
from decimal import Decimal
import threading
from zoneinfo import ZoneInfo
import pytest
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator
from dhan_desk_v2.domain import DeskSettings

DAY=datetime(2026,12,31,9,16,tzinfo=ZoneInfo('Asia/Kolkata'))

@pytest.mark.parametrize('count',[5,10])
@pytest.mark.parametrize('failure',['exception','missing','invalid','slow_exception','save_error','all_transient','permanent'])
def test_091601_retry_does_not_block_healthy_symbols(count,failure):
    clock=[DAY];guard=threading.RLock();attempts=Counter();saved={};saved_attempts=Counter()
    calls=[];callbacks=[];four_healthy=threading.Event()
    class Stop:
        stopped=False
        def is_set(self):return self.stopped
        def wait(self,seconds):
            clock[0]+=timedelta(seconds=seconds)
            if clock[0]>DAY+timedelta(seconds=30):raise AssertionError('retry did not make progress')
            return self.stopped
    stop=Stop()
    class Ledger:
        def opening_ranges(self,day):return dict(saved)
        def save_opening_range(self,day,symbol,sid,payload):
            with guard:
                saved_attempts[symbol]+=1
                if failure=='save_error' and symbol=='S0' and saved_attempts[symbol]==1:
                    raise RuntimeError('isolated storage write error')
                assert symbol not in saved,'healthy symbol persisted twice'
                saved[symbol]=payload
                if all(f'S{i}' in saved for i in (1,2,3,4)):four_healthy.set()
                if len(saved)==count:stop.stopped=True
    class Api:
        def opening_candle(self,sid,day):
            symbol='S'+str(int(sid)-100)
            with guard:
                attempts[symbol]+=1;n=attempts[symbol];calls.append((symbol,n,clock[0]))
            assert clock[0]>=DAY+timedelta(seconds=1)
            bad=(n==1 and (symbol=='S0' or failure=='all_transient'))
            if failure=='permanent' and symbol=='S0':
                if n>=3:stop.stopped=True
                raise RuntimeError('permanent symbol failure')
            if bad and failure=='slow_exception':
                assert four_healthy.wait(2),'slow request blocked healthy callbacks'
                raise TimeoutError('isolated slow timeout')
            if bad and failure in ('exception','all_transient'):raise TimeoutError('isolated timeout')
            ts=int(DAY.replace(minute=15,second=0).timestamp())
            p={'timestamp':[ts],'open':['100'],'high':['101'],'low':['99'],'close':['100.5']}
            if bad and failure=='missing':p={k:[] for k in p}
            if bad and failure=='invalid':p['low']=['102']
            return p
    co=object.__new__(DhanSessionCoordinator)
    co.api=Api();co.ledger=Ledger();co.clock=lambda:clock[0];co.settings_provider=lambda:DeskSettings(orb_minutes=1)
    co._guard=guard;co._mapping={f'S{i}':{'security_id':str(100+i)} for i in range(count)}
    co._candle_pool=ThreadPoolExecutor(max_workers=5);co._candle_batch_size=5
    co._candle_batch_interval=1.;co._candle_retry_interval=1.
    co.on_opening_range_callback=lambda symbol,candle:callbacks.append((symbol,candle))
    try:co._opening_candle_loop(stop,DAY.date())
    finally:co._candle_pool.shutdown(wait=True)
    assert calls[0][2]==DAY+timedelta(seconds=1)
    assert len(saved)==(count-1 if failure=='permanent' else count)
    assert len(callbacks)==len(saved)
    for i in range(1,count):
        assert attempts[f'S{i}']==(2 if failure=='all_transient' else 1)
        assert saved[f'S{i}']['start'].endswith('09:15:00+05:30')
        assert saved[f'S{i}']['high']==Decimal(101)
    if failure=='permanent':assert attempts['S0']==3
    else:assert attempts['S0']==2
    assert all(payload['minutes']==1 for payload in saved.values())
