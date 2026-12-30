"""Adverse first closes hold protection; trails only follow new profit closes."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal as D
from itertools import product
from zoneinfo import ZoneInfo
import pytest
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.risk import initial_protective_stop,update_from_completed_candle
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.tests.test_orb_risk_controls import Store,Broker
from dhan_desk_v2.tests.test_deep_postgres_ledger import pg_database_url,pg_ledger

def config(**kwargs):
    return replace(DeskSettings(stop_mode='ORB_HIGH_LOW',fixed_stop_enabled=False,opposite_orb_stop_enabled=True,
        trailing_stop_enabled=True,trail_stage_enabled=False,long_trail_percent=D(1),short_trail_percent=D(2),
        trail_activation_percent=D(0),break_even_enabled=False),**kwargs)

def step(side,close,stop,extreme,stage,settings=None):
    return update_from_completed_candle(direction=side,fill=D(100),current_stop=stop,
        favorable_extreme=extreme,trail_stage=stage,high=close+D(1),low=close-D(1),close=close,
        settings=settings or config(),tick_size=D(500))

@pytest.mark.parametrize('side,adverse,orb',[('LONG','99.8','95.1234'),('SHORT','100.2','105.1234')])
@pytest.mark.parametrize('extreme',[None,D(100)])
def test_first_adverse_or_flat_candles_hold_exact_orb(side,adverse,orb,extreme):
    for close in (D(adverse),D(100),D(adverse)):
        r=step(side,close,D(orb),extreme,0)
        assert r.stop_price==D(orb) and r.trail_stage==0 and r.favorable_extreme==100
        extreme=r.favorable_extreme

@pytest.mark.parametrize('side,closes,expected',[
    ('LONG',['99.8','100','101','100.5','101','102','101.5'],['95','95','99.99','99.99','99.99','100.98','100.98']),
    ('SHORT',['100.2','100','99','99.5','99','98','98.5'],['105','105','100.98','100.98','100.98','99.96','99.96'])])
def test_favourable_then_adverse_flat_recovery_and_new_best(side,closes,expected):
    stop=D(95) if side=='LONG' else D(105);extreme=D(100);stage=0
    for close,target in zip(closes,expected):
        r=step(side,D(close),stop,extreme,stage)
        assert r.stop_price==D(target)
        stop,extreme,stage=r.stop_price,r.favorable_extreme,r.trail_stage

@pytest.mark.parametrize('side,close',[('LONG','99'),('SHORT','101')])
def test_trail_only_does_not_create_stop_on_adverse_close(side,close):
    r=step(side,D(close),None,D(100),0,config(opposite_orb_stop_enabled=False))
    assert r.stop_price is None and r.trail_stage==0

@pytest.mark.parametrize('side,first,pullback,new_best',[
    ('LONG','100.5','100.25','101.5'),('SHORT','99.5','99.75','98.5')])
def test_explicit_activation_waits_for_new_favourable_close(side,first,pullback,new_best):
    settings=config(trail_activation_percent=D(1));stop=D(95) if side=='LONG' else D(105)
    a=step(side,D(first),stop,D(100),0,settings);assert a.stop_price==stop and a.trail_stage==0
    b=step(side,D(pullback),a.stop_price,a.favorable_extreme,a.trail_stage,settings)
    assert b==a
    c=step(side,D(new_best),b.stop_price,b.favorable_extreme,b.trail_stage,settings)
    assert c.trail_stage==1 and c.stop_price!=stop

def _runtime_adverse_close_persistence_restart_then_favourable(side,store):
    z=ZoneInfo('Asia/Kolkata');day=datetime(2026,12,30,tzinfo=z).date()
    now=[datetime(2026,12,30,9,16,20,tzinfo=z)];settings=config(trailing_candle_minutes=1)
    stamp=datetime(2026,12,30,9,15,tzinfo=z)
    prices=[D(100),D(100),D('99.8') if side=='LONG' else D('100.2'),D(101) if side=='LONG' else D(99)]
    payload={'timestamp':[int((stamp+timedelta(minutes=i)).timestamp()) for i in range(4)],
        'open':prices,'high':[p+1 for p in prices],'low':[p-1 for p in prices],'close':prices}
    broker=Broker()
    def runtime():
        rt=DhanExecutionRuntime(broker=broker,store=store,settings=lambda:settings,readiness=lambda:{},clock=lambda:now[0],
            candle_fetcher=lambda *args,**kwargs:payload)
        rt.load_session(day,[],{'ABC':{'security_id':'1','tick_size':'500'}});return rt
    rt=runtime()
    try:
        p=rt.confirm_fill(intent_id='fake-entry',position_id='fake-position',session_date=day,symbol='ABC',security_id='1',
            direction=side,quantity=1,average_fill=D(100),opening_high=D(105),opening_low=D(95))
        initial=p.stop_price
        # The deployed runtime starts at the first complete post-entry bar:
        # entry 09:16:20 -> first eligible candle starts 09:17.
        now[0]=now[0].replace(minute=18,second=3);rt.on_timer();p=rt._positions['ABC']
        assert p.stop_price==initial and p.trail_stage==0 and p.last_processed_candle.endswith('09:17:00+05:30')
        rt.stop();rt=runtime()
        assert rt.on_timer()==[]
        now[0]=now[0].replace(minute=19,second=3);rt.on_timer();p=rt._positions['ABC']
        assert p.trail_stage==1 and p.stop_price==(D('99.99') if side=='LONG' else D('100.98'))
        assert not broker.calls
    finally:rt.stop()

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_runtime_memory_restart_holds_adverse_then_activates_favourable(side):
    _runtime_adverse_close_persistence_restart_then_favourable(side,Store())

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_postgres_restart_holds_adverse_then_activates_favourable(side,pg_ledger):
    _runtime_adverse_close_persistence_restart_then_favourable(side,pg_ledger)

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_exhaustive_adverse_candles_cannot_change_stop(side):
    for activation,staged,breakeven in product((D(0),D(1),D(2)),(False,True),(False,True)):
        settings=config(trail_activation_percent=activation,trail_stage_enabled=staged,break_even_enabled=breakeven)
        for sequence in product(map(D,('97','99','100','101','103')),repeat=4):
            stop=D(95) if side=='LONG' else D(105);extreme=D(100);stage=0
            for close in sequence:
                before=(stop,extreme,stage);r=step(side,close,*before,settings)
                improved=close>extreme if side=='LONG' else close<extreme
                if not improved:assert (r.stop_price,r.favorable_extreme,r.trail_stage)==before
                assert r.stop_price>=stop if side=='LONG' else r.stop_price<=stop
                stop,extreme,stage=r.stop_price,r.favorable_extreme,r.trail_stage
