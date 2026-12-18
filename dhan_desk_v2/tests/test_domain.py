from decimal import Decimal as D

import pytest

from dhan_desk_v2.domain import (DeskSettings, orb_cross, parse_selection_csv,
                                 quantity_for, stop_price)

UNIVERSE = {"ABC", "XYZ", "ONE"}


def test_manual_csv_accepts_long_short_and_normalizes():
    assert parse_selection_csv("symbol,direction\n abc,long \nXYZ,SHORT\n", UNIVERSE) == [
        {"symbol": "ABC", "direction": "LONG"},
        {"symbol": "XYZ", "direction": "SHORT"},
    ]


@pytest.mark.parametrize("raw", [
    "symbol,direction\nBAD,BUY\n", "symbol,direction\nABC,LONG\nABC,SHORT\n",
    "symbol,direction\nOUTSIDE,LONG\n", "wrong,header\nABC,LONG\n",
])
def test_manual_csv_rejects_bad_or_unmapped_rows(raw):
    with pytest.raises(ValueError):
        parse_selection_csv(raw, UNIVERSE)


def test_orb_cross_directional_and_first_cross_modes():
    assert orb_cross(previous=D("100"), current=D("101"), high=D("100"),
                     low=D("98"), signal_direction="LONG", trigger_mode="SIGNAL_DIRECTION") == "LONG"
    assert orb_cross(previous=D("99"), current=D("97"), high=D("100"),
                     low=D("98"), signal_direction="LONG", trigger_mode="SIGNAL_DIRECTION") is None
    assert orb_cross(previous=D("99"), current=D("97"), high=D("100"),
                     low=D("98"), signal_direction="LONG", trigger_mode="FIRST_CROSS_ANY_DIRECTION") == "SHORT"


def test_settings_sizing_and_stop_modes():
    quantity = DeskSettings(size_mode="QUANTITY", quantity=2).validate()
    capital = DeskSettings(size_mode="CAPITAL", capital_per_stock=D("1000")).validate()
    assert quantity_for(D("120"), quantity) == 2
    assert quantity_for(D("120"), capital) == 8
    assert stop_price(direction="LONG", fill=D("100"), mode="PERCENT", percent=D("2"),
                      orb_high=D("105"), orb_low=D("98")) == D("98.00")
    assert stop_price(direction="SHORT", fill=D("100"), mode="ORB_HIGH_LOW", percent=D("2"),
                      orb_high=D("105"), orb_low=D("98")) == D("105.00")
    assert stop_price(direction="LONG", fill=D("100"), mode="OFF", percent=D("2"),
                      orb_high=D("105"), orb_low=D("98")) is None


def test_settings_reject_bad_modes_and_values():
    with pytest.raises(ValueError):
        DeskSettings(trigger_mode="ANYTHING").validate()
    with pytest.raises(ValueError):
        DeskSettings(quantity=0).validate()

