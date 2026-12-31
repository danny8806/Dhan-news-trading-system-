"""Closed entry candle must trail even when a fill is partway through its bucket."""
from datetime import datetime,timedelta
from decimal import Decimal as D
from dataclasses import replace
from zoneinfo import ZoneInfo
import pytest
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.tests.test_orb_risk_controls import Store,Broker

Z=ZoneInfo('Asia/Kolkata')

@pytest.mark.parametrize('side',['LONG','SHORT'])
@pytest.mark.parametrize('seconds',[0,1,20,59])
@pytest.mark.parametrize('interval',[0,1,2,3,5])
def test_entry_bucket_close_one_second_later_and_restart(side,seconds,interval):
    now=[datetime(2026,12,31,9,16,seconds,500000,tzinfo=Z)]
    policy=DeskSettings(size_mode='CAPITAL',capital_per_stock=D(100000),orb_minutes=1,
        opposite_orb_stop_enabled=True,fixed_stop_enabled=False,trailing_stop_enabled=True,
        long_trail_percent=D(1),short_trail_percent=D(1),trailing_candle_minutes=interval,
        trail_stage_enabled=False,break_even_enabled=False,target_enabled=False)
    fill=D(102) if side=='LONG' else D(98);close=D(104) if side=='LONG' else D(96)
    opening=now[0].replace(minute=15,second=0,microsecond=0)
    step=interval or 1
    start=opening+((now[0]-opening)//timedelta(minutes=step))*timedelta(minutes=step)
    end=start+timedelta(minutes=step)
    stamps=[opening+timedelta(minutes=i) for i in range(15)]
    payload={'timestamp':[int(t.timestamp()) for t in stamps],
       'open':['100']*15,'high':['150']*15,'low':['50']*15,
       'close':[str(close) if t==end-timedelta(minutes=1) else '100' for t in stamps]}
    fetches=[]
    def fetch(*args,**kwargs):fetches.append(now[0]);return payload
    broker=Broker();store=Store();ready=dict.fromkeys(('dhan_authenticated','ledger_healthy','mapping_fresh','opening_candle_complete','live_switch'),True)
    rt=DhanExecutionRuntime(broker=broker,store=store,settings=lambda:policy,readiness=lambda:ready,clock=lambda:now[0],candle_fetcher=fetch)
    try:
        rt.load_session(now[0].date(),[],{'TEST':{'security_id':'101','tick_size':'.05'}})
        position=rt.confirm_fill(intent_id='mock-entry',position_id='mock-position',session_date=now[0].date(),symbol='TEST',security_id='101',direction=side,quantity=1,average_fill=fill,opening_high=D(101),opening_low=D(99))
        now[0]=end
        assert rt.on_timer()==[] and fetches==[]
        now[0]=end+timedelta(seconds=1)
        results=rt.on_timer()
        expected=close*(D('.99') if side=='LONG' else D('1.01'))
        assert len(results)==1 and results[0]['status']=='UPDATED'
        assert rt._positions['TEST'].stop_price==expected
        assert rt._positions['TEST'].last_processed_candle==start.isoformat()
        assert len(store.persisted)==1 and len(fetches)==1
        rt.stop()
        # Position carries its own original candle interval/settings after restart.
        altered=replace(policy,trailing_candle_minutes=5 if interval!=5 else 1,long_trail_percent=D(5),short_trail_percent=D(5))
        rt=DhanExecutionRuntime(broker=broker,store=store,settings=lambda:altered,readiness=lambda:ready,clock=lambda:now[0],candle_fetcher=fetch)
        rt.load_session(now[0].date(),[],{'TEST':{'security_id':'101'}})
        assert rt.on_timer()==[] and len(fetches)==1 and len(store.persisted)==1
        assert rt._positions['TEST'].stop_price==expected
        assert broker.calls==[]
    finally:rt.stop()
