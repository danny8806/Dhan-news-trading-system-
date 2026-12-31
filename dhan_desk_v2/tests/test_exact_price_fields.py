from datetime import date
from decimal import Decimal as D
import pytest
from dhan_desk_v2.ledger import _price_str,_number
from dhan_desk_v2.runtime import Position
from dhan_desk_v2.tests.test_deep_postgres_ledger import pg_database_url,pg_ledger

@pytest.mark.parametrize('value',['0.0099813','2.01663','1.98263','0.000000123456789123','123456789.987654321','1E-12'])
def test_exact_price_strings_are_not_quantized(value):
    assert _price_str(value)==format(D(value),'f')

@pytest.mark.parametrize('side',['LONG','SHORT'])
def test_position_history_and_fills_keep_exact_prices(pg_ledger,side):
    db=pg_ledger;day=date(2026,12,31);entry=D('2.0000000000000001')
    stop=D('2.01663') if side=='LONG' else D('1.98263')
    pos=Position('exact-pos',day,'TEST','123',side,5000,entry,D('2.100000001'),D('1.900000001'),stop,D('2.037') if side=='LONG' else D('1.963'),1,initial_stop_price=D('1.900000001'))
    db.confirm_position('mock-entry',pos)
    stored=db.open_positions(None)[0];row=db.list_positions()[0]
    assert stored.stop_price==stop and stored.average_fill==entry
    assert row['stop_price_exact']==str(stop) and row['average_fill_exact']==str(entry)
    assert D(str(row['stop_price']))==stop
    assert db.recent_fills(day)[0]['price_exact']==str(entry)
    exit=D('1.9999999123456789')
    db.settle_position_exit(position_id='exact-pos',intent_id='mock-exit',exit_price=exit,exit_reason='STOP_LOSS',terminal=True)
    trade=db.recent_trades(day)[0]
    assert trade['entry_price_exact']==str(entry) and trade['exit_price_exact']==str(exit)
    assert trade['stop_price_exact']==str(stop)
