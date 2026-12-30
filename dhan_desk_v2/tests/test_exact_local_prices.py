"""Synthetic stops use exact prices; all order transports here are fakes."""
from dataclasses import replace
from datetime import datetime
from decimal import Decimal as D
from zoneinfo import ZoneInfo
import pytest

from dhan_desk_v2 import app
from dhan_desk_v2.domain import DeskSettings,stop_price,protective_price
from dhan_desk_v2.risk import initial_protective_stop,update_from_completed_candle,percentage_target
from dhan_desk_v2.instrument_map import _tick_size
from dhan_desk_v2.ledger import _number
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.tests.test_orb_risk_controls import Store,Broker

def policy():
    return DeskSettings(stop_mode='ORB_HIGH_LOW',fixed_stop_enabled=False,
        opposite_orb_stop_enabled=True,trailing_stop_enabled=True,trail_stage_enabled=False,
        long_trail_percent=D('1'),short_trail_percent=D('2'),trail_activation_percent=D('0'))

@pytest.mark.parametrize('side,orb', [('LONG',D('411.75')),('SHORT',D('414.25'))])
@pytest.mark.parametrize('tick',[D('.01'),D('.05'),D('5'),D('500')])
def test_initial_opposite_orb_never_rounded_or_replaced_by_immediate_trailing(side,orb,tick):
    stop=initial_protective_stop(direction=side,fill=D('414.41162345'),opening_high=D('414.25'),
        opening_low=D('411.75'),settings=policy(),tick_size=tick)
    assert stop==orb
    assert initial_protective_stop(direction=side,fill=D('414.41162345'),opening_high=D('414.25'),
        opening_low=D('411.75'),settings=replace(policy(),opposite_orb_stop_enabled=False),tick_size=tick) is None

def test_today_bosch_and_rbl_initial_stop_regressions():
    for fill,hi,lo,tick in [('2805','2805','2785','500'),('414.41162','414.25','411.75','5')]:
        assert initial_protective_stop(direction='LONG',fill=D(fill),opening_high=D(hi),opening_low=D(lo),
            settings=policy(),tick_size=D(tick))==D(lo)

@pytest.mark.parametrize('side,close,expected',[('LONG','110.123456','109.02222144'),('SHORT','90.123456','91.92592512')])
@pytest.mark.parametrize('tick',[D('.01'),D('5'),D('500')])
def test_completed_close_trail_uses_actual_side_and_exact_decimal(side,close,expected,tick):
    result=update_from_completed_candle(direction=side,fill=D(100),current_stop=None,favorable_extreme=D(100),
        trail_stage=0,high=D(close)+1,low=D(close)-1,close=D(close),settings=policy(),tick_size=tick)
    assert result.stop_price==D(expected) and result.trail_stage==1

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_fixed_sl_and_target_are_not_tick_quantized(side):
    fill=D('100.12345678');percent=D('1.455')
    # Independent direct Decimal formulas are the contract; tick is metadata.
    expected=fill*(1-percent/100 if side=='LONG' else 1+percent/100)
    assert stop_price(direction=side,fill=fill,mode='PERCENT',percent=percent,orb_high=D(102),orb_low=D(98),tick_size=D(500))==expected
    assert protective_price(direction=side,fill=fill,percent=percent,tick_size=D(500))==expected
    assert percentage_target(direction=side,fill=fill,percent=D('2.75'),tick_size=D(500))==fill*(D('1.0275') if side=='LONG' else D('.9725'))

def test_breakeven_preserves_exact_average_fill():
    fill=D('100.123456789')
    result=update_from_completed_candle(direction='LONG',fill=fill,current_stop=D(95),favorable_extreme=fill,
        trail_stage=0,high=D(103),low=D(101),close=D(102),settings=replace(policy(),trailing_stop_enabled=False,
        break_even_enabled=True,break_even_percent=D(1)),tick_size=D(500))
    assert result.stop_price==fill

@pytest.mark.parametrize('raw,expected',[('1.0000','.01'),('5.0000','.05'),('50.0000','.5'),('500.0000','5')])
def test_compact_master_paise_to_rupees_metadata(raw,expected):
    assert _tick_size({'SEM_TICK_SIZE':raw})==D(expected)

def test_reconciliation_preserves_full_price_precision_and_weighted_average():
    price=D('414.411623456789')
    assert app._book_exit_price({'broker_order_id':'1'},{'orderId':'1','averagePrice':str(price)},[])==price
    trades=[{'orderId':'1','tradedPrice':'100.1234567','tradedQuantity':1},
            {'orderId':'1','tradedPrice':'100.2345678','tradedQuantity':2}]
    expected=(D('100.1234567')+D('100.2345678')*2)/3
    assert app._book_exit_price({'broker_order_id':'1'},{'orderId':'1'},trades)==expected
    assert _number(price,4)==float(price)

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_runtime_keeps_fill_precision_initial_orb_and_trail_stage_zero(side):
    now=datetime(2026,12,30,9,16,20,tzinfo=ZoneInfo('Asia/Kolkata'));store=Store();broker=Broker()
    runtime=DhanExecutionRuntime(broker=broker,store=store,settings=policy,readiness=lambda:{},clock=lambda:now)
    signal='SHORT' if side=='LONG' else 'LONG'
    runtime.load_session(now.date(),[{'symbol':'ABC','direction':signal}],{'ABC':{'security_id':'1','tick_size':'500'}})
    fill=D('100.123456789')
    try:
        p=runtime.confirm_fill(intent_id='mock',position_id='mockpos',session_date=now.date(),symbol='ABC',
            security_id='1',direction=side,quantity=2,average_fill=fill,opening_high=D('102.1234'),opening_low=D('98.7654'))
        assert p.direction==side and p.average_fill==fill and p.trail_stage==0
        assert p.stop_price==(D('98.7654') if side=='LONG' else D('102.1234'))
        assert not broker.calls
    finally:runtime.stop()
