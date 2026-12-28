"""Deep settings/option independence and validation matrix tests."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import (DeskSettings, orb_cross, quantity_for,
                                  stop_price)
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)
ORIGIN = "https://desk.example"


@pytest.mark.parametrize("field,value", [
    ("size_mode", "QUANTITY"), ("size_mode", "CAPITAL"),
    ("quantity", 1), ("quantity", 100000),
    ("capital_per_stock", Decimal("0.01")), ("capital_per_stock", Decimal("250000")),
    ("trigger_mode", "SIGNAL_DIRECTION"),
    ("trigger_mode", "FIRST_CROSS_ANY_DIRECTION"),
    ("stop_mode", "OFF"), ("stop_mode", "ORB_HIGH_LOW"), ("stop_mode", "PERCENT"),
    ("stop_percent", Decimal("0.1")), ("stop_percent", Decimal("20")),
    ("eod_time", "09:17"), ("eod_time", "09:59"), ("eod_time", "10:00"),
    ("eod_time", "14:59"), ("eod_time", "15:00"), ("eod_time", "15:16"),
    ("eod_time", "15:17"),
])
def test_settings_validation_accepts_boundaries(field, value):
    settings = DeskSettings(**{field: value}).validate()
    assert settings.validate() is settings


@pytest.mark.parametrize("field,value", [
    ("size_mode", "BAD"), ("size_mode", "quantity"),
    ("quantity", 0), ("quantity", -1), ("quantity", 100001),
    ("capital_per_stock", Decimal("0")), ("capital_per_stock", Decimal("-1")),
    ("capital_per_stock", Decimal("NaN")), ("capital_per_stock", Decimal("Infinity")),
    ("trigger_mode", "NOPE"), ("trigger_mode", "signal_direction"),
    ("stop_mode", "TRAILING"), ("stop_mode", "orb_high_low"),
    ("stop_percent", Decimal("0.09")), ("stop_percent", Decimal("20.01")),
    ("stop_percent", Decimal("NaN")), ("stop_percent", Decimal("Infinity")),
    ("stop_percent", Decimal("0")), ("stop_percent", Decimal("-1")),
    ("eod_time", "09:16"), ("eod_time", "09:60"), ("eod_time", "15:18"), ("eod_time", "15:30"),
    ("eod_time", "16:00"), ("eod_time", "9:17"), ("eod_time", "10:60"),
    ("eod_time", "25:00"), ("eod_time", ""), ("eod_time", "15:00:00"),
])
def test_settings_validation_rejects_invalid_values(field, value):
    with pytest.raises(ValueError):
        DeskSettings(**{field: value}).validate()


def test_quantity_for_uses_selected_size_mode_and_bounds():
    quantity_mode = DeskSettings(size_mode="QUANTITY", quantity=7,
                                 capital_per_stock=Decimal("1000"))
    capital_mode = DeskSettings(size_mode="CAPITAL", quantity=7,
                                capital_per_stock=Decimal("1000"))
    assert quantity_for(Decimal("125"), quantity_mode) == 7
    assert quantity_for(Decimal("0"), quantity_mode) == 7
    assert quantity_for(Decimal("125"), capital_mode) == 8
    assert quantity_for(Decimal("100"), DeskSettings(
        size_mode="CAPITAL", capital_per_stock=Decimal("1000"))) == 10
    assert quantity_for(Decimal("999"), capital_mode) == 1
    assert quantity_for(Decimal("2000"), capital_mode) == 0
    assert quantity_for(Decimal("0"), capital_mode) == 0
    assert quantity_for(Decimal("-1"), capital_mode) == 0
    assert quantity_for(Decimal("NaN"), capital_mode) == 0
    assert quantity_for(Decimal("Infinity"), capital_mode) == 0
    # Invalid settings are rejected before sizing in both modes.
    with pytest.raises(ValueError):
        quantity_for(Decimal("100"), DeskSettings(size_mode="QUANTITY", quantity=0))
    with pytest.raises(ValueError):
        quantity_for(Decimal("100"), DeskSettings(stop_percent=Decimal("50")))


def test_orb_cross_trigger_modes_are_independent_and_strict():
    base = dict(previous=Decimal("100"), current=Decimal("100.01"),
                high=Decimal("100"), low=Decimal("95"))
    assert orb_cross(**base, signal_direction="LONG",
                     trigger_mode="SIGNAL_DIRECTION") == "LONG"
    assert orb_cross(**base, signal_direction="SHORT",
                     trigger_mode="SIGNAL_DIRECTION") is None
    assert orb_cross(**base, signal_direction="SHORT",
                     trigger_mode="FIRST_CROSS_ANY_DIRECTION") == "LONG"

    down = dict(previous=Decimal("95"), current=Decimal("94.99"),
                high=Decimal("100"), low=Decimal("95"))
    assert orb_cross(**down, signal_direction="SHORT",
                     trigger_mode="SIGNAL_DIRECTION") == "SHORT"
    assert orb_cross(**down, signal_direction="LONG",
                     trigger_mode="SIGNAL_DIRECTION") is None
    assert orb_cross(**down, signal_direction="LONG",
                     trigger_mode="FIRST_CROSS_ANY_DIRECTION") == "SHORT"

    # Strict boundary: previous <= high < current; touching is not crossing.
    for prev, current in ((Decimal("100"), Decimal("100")),
                          (Decimal("100.01"), Decimal("101")),
                          (Decimal("100"), Decimal("99.99"))):
        assert orb_cross(previous=prev, current=current, high=Decimal("100"),
                         low=Decimal("95"), signal_direction="LONG",
                         trigger_mode="SIGNAL_DIRECTION") is None
        assert orb_cross(previous=prev, current=current, high=Decimal("100"),
                         low=Decimal("95"), signal_direction="LONG",
                         trigger_mode="FIRST_CROSS_ANY_DIRECTION") is None
    assert orb_cross(previous=Decimal("95.01"), current=Decimal("95"),
                     high=Decimal("100"), low=Decimal("95"),
                     signal_direction="SHORT", trigger_mode="SIGNAL_DIRECTION") is None
    # Invalid range/prices produce no signal; unsupported mode raises.
    assert orb_cross(previous=Decimal("99"), current=Decimal("101"),
                     high=Decimal("100"), low=Decimal("100"),
                     signal_direction="LONG", trigger_mode="SIGNAL_DIRECTION") is None
    for prev, current in ((Decimal("0"), Decimal("101")),
                          (Decimal("NaN"), Decimal("101")),
                          (Decimal("99"), Decimal("Infinity"))):
        assert orb_cross(previous=prev, current=current, high=Decimal("100"),
                         low=Decimal("95"), signal_direction="LONG",
                         trigger_mode="FIRST_CROSS_ANY_DIRECTION") is None
    with pytest.raises(ValueError):
        orb_cross(**base, signal_direction="LONG", trigger_mode="UNKNOWN")


def test_stop_price_modes_are_independent_and_direction_aware():
    common = dict(fill=Decimal("100"), percent=Decimal("1.5"),
                  orb_high=Decimal("105"), orb_low=Decimal("95"))
    assert stop_price(direction="LONG", mode="OFF", **common) is None
    assert stop_price(direction="SHORT", mode="OFF", **common) is None
    assert stop_price(direction="LONG", mode="ORB_HIGH_LOW", **common) == Decimal("95.00")
    assert stop_price(direction="SHORT", mode="ORB_HIGH_LOW", **common) == Decimal("105.00")
    assert stop_price(direction="LONG", mode="PERCENT", **common) == Decimal("98.50")
    assert stop_price(direction="SHORT", mode="PERCENT", **common) == Decimal("101.50")
    for mode in ("ORB_HIGH_LOW", "PERCENT"):
        with pytest.raises(ValueError):
            stop_price(direction="LONG", mode=mode, **{**common, "fill": Decimal("0")})
        with pytest.raises(ValueError):
            stop_price(direction="FLAT", mode=mode, **common)
    for percent in (Decimal("0"), Decimal("-1"), Decimal("100"), Decimal("NaN")):
        with pytest.raises(ValueError):
            stop_price(direction="LONG", mode="PERCENT",
                       **{**common, "percent": percent})
    with pytest.raises(ValueError):
        stop_price(direction="LONG", mode="UNKNOWN", **common)


class _RuntimeStore:
    def __init__(self):
        self.intents = {}
        self.positions = []

    def reserve_intent(self, record):
        if record["intent_id"] in self.intents:
            return False
        self.intents[record["intent_id"]] = dict(record)
        return True

    def update_intent(self, intent_id, status, detail):
        self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day):
        return list(self.positions)

    def confirm_position(self, _intent_id, position):
        self.positions.append(position)


class _RuntimeBroker:
    def __init__(self):
        self.calls = []

    def market_order(self, **payload):
        self.calls.append(payload)
        return {"orderId": f"order-{len(self.calls)}"}


def _all_ready():
    return {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "order_update_connected", "broker_books_fresh", "live_switch")}


@pytest.mark.parametrize("size_mode", ["QUANTITY", "CAPITAL"])
@pytest.mark.parametrize("trigger_mode", ["SIGNAL_DIRECTION", "FIRST_CROSS_ANY_DIRECTION"])
@pytest.mark.parametrize("stop_mode", ["OFF", "ORB_HIGH_LOW", "PERCENT"])
def test_runtime_option_matrix_produces_expected_quantity_direction_and_stop(
        size_mode, trigger_mode, stop_mode):
    now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    settings = DeskSettings(size_mode=size_mode, quantity=7,
                            capital_per_stock=Decimal("1000"),
                            trigger_mode=trigger_mode, stop_mode=stop_mode,
                            stop_percent=Decimal("1.5"), eod_time="15:00")
    maker = (_RuntimeBroker(), _RuntimeStore())
    store = maker[1]
    broker = maker[0]
    runtime = DhanExecutionRuntime(
        broker=broker, store=store, readiness=_all_ready,
        settings=lambda: settings, clock=lambda: now)
    signal_direction = "LONG" if trigger_mode == "SIGNAL_DIRECTION" else "SHORT"
    runtime.load_session(DAY, [{"symbol": "ABC", "direction": signal_direction}],
                         {"ABC": {"security_id": "101"}},
                         {"ABC": {"high": "100", "low": "95"}})
    stamp = now.astimezone(ZoneInfo("UTC"))
    runtime.on_tick(Tick("101", Decimal("99"), stamp, 1, stamp))
    result = runtime.on_tick(Tick("101", Decimal("101"), stamp, 1, stamp))
    assert result[0]["status"] == "ACKNOWLEDGED"
    expected_quantity = quantity_for(Decimal("101"), settings)
    assert broker.calls[0]["direction"] == "LONG"
    assert broker.calls[0]["quantity"] == expected_quantity
    position = runtime.confirm_fill(
        intent_id=result[0]["intent_id"], position_id="p1", session_date=DAY,
        symbol="ABC", security_id="101", direction="LONG",
        quantity=expected_quantity, average_fill=Decimal("101"),
        opening_high=Decimal("100"), opening_low=Decimal("95"))
    assert position.stop_price == stop_price(
        direction="LONG", fill=Decimal("101"), mode=stop_mode,
        percent=settings.stop_percent, orb_high=Decimal("100"),
        orb_low=Decimal("95"))


def test_runtime_settings_cache_invalidates_and_api_save_is_strict(monkeypatch):
    class FakeLedger:
        def __init__(self):
            self.enabled = False
            self.saved = {
                "size_mode": "QUANTITY", "quantity": 2,
                "capital_per_stock": "100000", "trigger_mode": "SIGNAL_DIRECTION",
                "stop_mode": "OFF", "stop_percent": "1", "eod_time": "15:00"}

        def initialize(self):
            pass

        def read_control(self):
            return self.enabled

        def set_control(self, enabled):
            self.enabled = enabled

        def settings(self):
            return dict(self.saved)

        def update_settings(self, payload):
            self.saved = dict(payload)

    fake = FakeLedger()
    monkeypatch.setattr(service, "PostgresLedger", lambda _url: fake)
    monkeypatch.setenv("LIVE_DATABASE_URL", "postgresql://test-only")
    monkeypatch.setenv("DASHBOARD_PASSWORD", "test-dashboard-password")
    monkeypatch.setenv("DASHBOARD_SESSION_SECRET",
                       "a-test-secret-long-enough-for-session-signing")
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN", ORIGIN)
    monkeypatch.setenv("DASHBOARD_COOKIE_SECURE", "false")
    monkeypatch.setenv("DHAN_CLIENT_ID", "")
    monkeypatch.setenv("DHAN_PIN", "")
    monkeypatch.setenv("DHAN_TOTP_SECRET", "")

    # Provider mirrors service.runtime_settings() using the fake ledger.
    def provider():
        saved = fake.settings()
        return DeskSettings(
            size_mode=saved["size_mode"], quantity=int(saved["quantity"]),
            capital_per_stock=Decimal(str(saved["capital_per_stock"])),
            trigger_mode=saved["trigger_mode"], stop_mode=saved["stop_mode"],
            stop_percent=Decimal(str(saved["stop_percent"])),
            eod_time=saved["eod_time"])

    class NoopBroker:
        pass

    runtime = DhanExecutionRuntime(
        broker=NoopBroker(), store=_RuntimeStore(), readiness=_all_ready,
        settings=provider,
        clock=lambda: datetime(2026, 12, 18, 9, 20, tzinfo=IST))
    assert runtime._settings().quantity == 2
    fake.saved["quantity"] = 5
    # Cached settings remain until explicit invalidation.
    assert runtime._settings().quantity == 2
    runtime.invalidate_settings_cache()
    assert runtime._settings().quantity == 5

    class SpyRuntime:
        def __init__(self):
            self.invalidations = 0
            self.stopped = False

        def invalidate_settings_cache(self):
            self.invalidations += 1

        def stop(self):
            self.stopped = True

    spy = SpyRuntime()
    origin_headers = {"Origin": ORIGIN}
    valid = {"size_mode": "CAPITAL", "quantity": 7,
             "capital_per_stock": "2500", "trigger_mode": "FIRST_CROSS_ANY_DIRECTION",
             "stop_mode": "PERCENT", "stop_percent": "1.5", "eod_time": "15:15"}
    with TestClient(service.app) as client:
        client.post("/api/auth/login", headers=origin_headers,
                    json={"password": "test-dashboard-password"})
        monkeypatch.setattr(service, "execution_runtime", spy)
        assert client.get("/api/settings").status_code == 200
        assert client.put("/api/settings", headers=origin_headers,
                          json=valid).status_code == 200
        assert fake.saved["quantity"] == 7
        assert fake.saved["orb_minutes"] == 1
        assert fake.saved["fixed_stop_enabled"] is True
        assert fake.saved["long_stop_percent"] == "1.5"
        assert fake.saved["short_stop_percent"] == "1.5"
        assert fake.saved["trailing_stop_enabled"] is False
        assert spy.invalidations == 1

        # Boundary values accepted and normalized.
        boundary = {"size_mode": "QUANTITY", "quantity": 1,
                    "capital_per_stock": "0.01", "trigger_mode": "SIGNAL_DIRECTION",
                    "stop_mode": "OFF", "stop_percent": "0.1", "eod_time": "09:17"}
        response = client.put("/api/settings", headers=origin_headers, json=boundary)
        assert response.status_code == 200
        assert response.json()["settings"]["quantity"] == 1
        assert spy.invalidations == 2
        maxed = {**boundary, "quantity": 100000,
                 "capital_per_stock": "999999999.99", "stop_percent": "20",
                 "eod_time": "15:17"}
        assert client.put("/api/settings", headers=origin_headers,
                          json=maxed).status_code == 200
        assert spy.invalidations == 3
        snapshot = dict(fake.saved)

        invalid_payloads = [
            {**valid, "size_mode": "BAD"}, {**valid, "quantity": 0},
            {**valid, "quantity": 100001}, {**valid, "quantity": "abc"},
            {**valid, "capital_per_stock": "0"}, {**valid, "capital_per_stock": "-1"},
            {**valid, "capital_per_stock": "not-a-number"},
            {**valid, "capital_per_stock": "NaN"},
            {**valid, "trigger_mode": "BAD"}, {**valid, "stop_mode": "BAD"},
            {**valid, "stop_percent": "0.09"}, {**valid, "stop_percent": "20.01"},
            {**valid, "stop_percent": "NaN"}, {**valid, "eod_time": "09:16"},
            {**valid, "eod_time": "15:18"}, {**valid, "eod_time": ""},
        ]
        for payload in invalid_payloads:
            response = client.put("/api/settings", headers=origin_headers,
                                  json=payload)
            assert response.status_code == 422, payload
        assert fake.saved == snapshot
        assert spy.invalidations == 3

        # Origin/auth and LIVE ON lock are enforced without mutating settings.
        assert client.put("/api/settings", json=valid).status_code == 403
        on = client.put("/api/live/control", headers=origin_headers,
                        json={"enabled": True})
        assert on.status_code == 200 and fake.enabled is True
        locked = client.put("/api/settings", headers=origin_headers, json=valid)
        assert locked.status_code == 409
        assert fake.saved == snapshot and spy.invalidations == 3
        off = client.put("/api/live/control", headers=origin_headers,
                         json={"enabled": False})
        assert off.status_code == 200 and fake.enabled is False
        assert client.put("/api/settings", headers=origin_headers,
                          json=valid).status_code == 200
        assert spy.invalidations == 4
