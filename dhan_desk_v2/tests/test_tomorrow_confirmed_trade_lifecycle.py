"""Next-session runtime+Postgres+reconciliation replay. Broker entirely fake."""
from datetime import datetime,timedelta,date
from decimal import Decimal as D
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import copy
import pytest
from dhan_desk_v2 import app
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.tests.test_deep_postgres_ledger import pg_database_url,pg_ledger

Z=ZoneInfo('Asia/Kolkata');DAY=date(2026,12,31)

@pytest.mark.parametrize('hour',[9,14,23])
def test_next_day_eight_am_login_not_skipped_by_daytime_restart(monkeypatch,hour):
    now=datetime(2026,12,30,hour,2,tzinfo=Z)
    monkeypatch.setattr(app,'dhan',SimpleNamespace(token_created_at=now,token_expiry=now+timedelta(hours=24)))
    assert app._next_login_time(now)==datetime(2026,12,31,8,0,tzinfo=Z)

def test_earlier_expiry_still_renews_before_daily_login(monkeypatch):
    now=datetime(2026,12,30,14,0,tzinfo=Z)
    monkeypatch.setattr(app,'dhan',SimpleNamespace(token_created_at=now-timedelta(hours=20),token_expiry=now+timedelta(hours=1)))
    assert app._next_login_time(now)==now+timedelta(minutes=45)

class FakeBroker:
    authenticated=True
    def __init__(self):self.calls=[];self.price=D(100);self.net=0;self.buy=None;self.sell=None
    def market_order(self,**order):
        self.calls.append({**order,'price':self.price})
        sign=1 if order['direction']=='LONG' else -1;self.net+=sign*order['quantity']
        if sign>0:self.buy=self.price
        else:self.sell=self.price
        return {'orderId':str(len(self.calls))}
    def account_books(self):
        orders=[];trades=[]
        for i,c in enumerate(self.calls,1):
            orders.append({'orderId':str(i),'orderStatus':'TRADED','securityId':c['security_id'],
                'correlationId':c['correlation_id'],'quantity':c['quantity'],'averagePrice':str(c['price']),
                'transactionType':'BUY' if c['direction']=='LONG' else 'SELL','productType':'INTRADAY'})
            trades.append({'orderId':str(i),'tradedQuantity':c['quantity'],'tradedPrice':str(c['price'])})
        positions=[{'securityId':'101','netQty':self.net,'buyAvg':str(self.buy or 0),'sellAvg':str(self.sell or 0),'productType':'INTRADAY'}]
        return copy.deepcopy({'orders':orders,'trades':trades,'positions':positions})

@pytest.mark.parametrize('side',['LONG','SHORT'])
@pytest.mark.parametrize('exit_kind',['TRAIL_STOP','EOD'])
def test_confirmed_entry_adverse_hold_restart_favourable_trail_exit_and_reconcile(pg_ledger,monkeypatch,side,exit_kind):
    db=pg_ledger;now=[datetime(2026,12,31,9,16,20,tzinfo=Z)];long=side=='LONG'
    broker=FakeBroker();fill=D(102) if long else D(98);broker.price=fill
    policy=DeskSettings(size_mode='CAPITAL',capital_per_stock=D(100000),orb_minutes=1,trailing_candle_minutes=1,
        trigger_mode='FIRST_CROSS_ANY_DIRECTION',stop_mode='ORB_HIGH_LOW',fixed_stop_enabled=False,
        opposite_orb_stop_enabled=True,trailing_stop_enabled=True,trail_stage_enabled=False,
        long_trail_percent=D(1),short_trail_percent=D(1),eod_time='15:00')
    # Predefined direction deliberately opposite the real ORB entry direction.
    selection=[{'symbol':'ABC','direction':'SHORT' if long else 'LONG'}]
    mapping={'ABC':{'symbol':'ABC','security_id':'101','tick_size':'.01'}}
    orb={'ABC':{'high':'101','low':'99','minutes':1}}
    db.save_selection(DAY,selection,'tomorrow-fixture');db.save_mapping(DAY,mapping,'tomorrow-map')
    db.save_opening_range(DAY,'ABC','101',orb['ABC']);db.set_control(True)
    prices=[D(100),fill,fill-D('.2') if long else fill+D('.2'),D(104) if long else D(96)]
    start=datetime(2026,12,31,9,15,tzinfo=Z)
    payload={'timestamp':[int((start+timedelta(minutes=i)).timestamp()) for i in range(4)],
        'open':prices,'high':[p+1 for p in prices],'low':[p-1 for p in prices],'close':prices}
    ready=dict.fromkeys(('dhan_authenticated','ledger_healthy','mapping_fresh','opening_candle_complete','live_switch'),True)
    def build():
        rt=DhanExecutionRuntime(broker=broker,store=db,settings=lambda:policy,readiness=lambda:ready,clock=lambda:now[0],
            candle_fetcher=lambda *args,**kwargs:payload)
        rt.load_session(DAY,selection,mapping,orb);return rt
    rt=build()
    monkeypatch.setattr(app,'ledger',db);monkeypatch.setattr(app,'dhan',broker)
    monkeypatch.setattr(app,'execution_runtime',rt);monkeypatch.setattr(app,'eod_exit_recovery',None)
    monkeypatch.setattr(app,'current_day',lambda:DAY)
    try:
        for p in (D(100),fill):rt.on_tick(Tick('101',p,now[0],1,now[0]))
        assert len(broker.calls)==1 and broker.calls[0]['direction']==side
        app.reconcile_broker_books();position,=db.open_positions(DAY)
        qty=int(D(100000)//fill)
        assert position.quantity==qty and position.average_fill==fill and position.direction==side
        initial=D(99) if long else D(101)
        assert position.stop_price==initial and position.trail_stage==0
        now[0]=now[0].replace(minute=18,second=3);rt.on_timer();position,=db.open_positions(DAY)
        assert position.stop_price==initial and position.trail_stage==0
        assert position.last_processed_candle.endswith('09:17:00+05:30')
        rt.stop();rt=build();monkeypatch.setattr(app,'execution_runtime',rt)
        assert rt.on_timer()==[]
        now[0]=now[0].replace(minute=19,second=3);rt.on_timer();position,=db.open_positions(DAY)
        expected=D('102.96') if long else D('96.96')
        assert position.stop_price==expected and position.trail_stage==1
        assert len(broker.calls)==1
        if exit_kind=='TRAIL_STOP':
            broker.price=expected-D('.01') if long else expected+D('.01')
            rt.on_tick(Tick('101',broker.price,now[0],1,now[0]))
        else:
            broker.price=D(105) if long else D(95);now[0]=now[0].replace(hour=15,minute=0,second=0)
            rt.on_timer()  # EOD must work without receiving a tick.
        assert len(broker.calls)==2 and broker.calls[1]['direction']!=side and broker.calls[1]['quantity']==qty
        app.reconcile_broker_books();app.reconcile_broker_books()
        assert not db.open_positions(None) and not db.pending_intents(None) and broker.net==0
        trades=db.recent_trades(DAY);assert len(trades)==1 and trades[0]['direction']==side
        assert len(broker.calls)==2 and db.read_control() is True
    finally:rt.stop()
