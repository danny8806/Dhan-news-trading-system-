import pytest

from dhan_desk_v2.instrument_map import parse_master, parse_master_partial


HEADER="SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_INSTRUMENT_NAME,SEM_SMST_SECURITY_ID,SEM_TRADING_SYMBOL\n"


def test_maps_exact_nse_equity_only():
    data=HEADER+"NSE,E,EQUITY,101,ABC\nBSE,E,EQUITY,202,ABC\nNSE,D,FUTSTK,303,ABC\nNSE,E,EQUITY,404,XYZ\n"
    result=parse_master(data,{"ABC","XYZ"},{"ABC","XYZ"})
    assert result["ABC"].security_id=="101"
    assert result["XYZ"].security_id=="404"


def test_mapping_rejects_ambiguous_missing_and_out_of_universe():
    with pytest.raises(ValueError,match="ambiguous"):
        parse_master(HEADER+"NSE,E,EQUITY,1,ABC\nNSE,E,EQUITY,2,ABC\n",{"ABC"},{"ABC"})
    with pytest.raises(ValueError,match="missing"):
        parse_master(HEADER,{"ABC"},{"ABC"})
    with pytest.raises(ValueError,match="universe"):
        parse_master(HEADER+"NSE,E,EQUITY,1,ABC\n",{"ABC"},{"XYZ"})


def test_partial_mapping_keeps_valid_symbols_when_one_symbol_fails():
    mapping, errors = parse_master_partial(
        HEADER+"NSE,E,EQUITY,1,ABC\nNSE,D,FUTSTK,2,BAD\n",
        {"ABC", "BAD"}, {"ABC", "BAD"})
    assert mapping["ABC"].security_id == "1"
    assert errors == {"BAD": "exact NSE_EQ equity mapping missing"}


def test_mapping_uses_master_tick_size_and_safe_default():
    data = ("SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_INSTRUMENT_NAME,SEM_SMST_SECURITY_ID,"
            "SEM_TRADING_SYMBOL,SEM_TICK_SIZE\nNSE,E,EQUITY,1,ABC,1.0000\n"
            "NSE,E,EQUITY,2,XYZ,not-a-number\n")
    result = parse_master(data, {"ABC", "XYZ"}, {"ABC", "XYZ"})
    assert str(result["ABC"].tick_size) == "0.0100"
    assert str(result["XYZ"].tick_size) == "0.05"
