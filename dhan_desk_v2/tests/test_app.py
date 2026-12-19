from datetime import date, datetime
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

import dhan_desk_v2.app as service

IST = ZoneInfo("Asia/Kolkata")


class MemoryLedgerForTests:
    def __init__(self):
        self.enabled=False
        self.saved_settings={"size_mode":"QUANTITY","quantity":2,"capital_per_stock":"100000",
          "trigger_mode":"SIGNAL_DIRECTION","stop_mode":"OFF","stop_percent":"1","eod_time":"15:00"}
        self.sessions={}
    def initialize(self): pass
    def read_control(self): return self.enabled
    def set_control(self, enabled): self.enabled=enabled
    def settings(self): return dict(self.saved_settings)
    def update_settings(self, payload): self.saved_settings=dict(payload)
    def session(self, day):
        value=self.sessions.setdefault(day,{"session_date":day.isoformat(),"selection":None,"sha256":None,"locked":False,"updated_at":None,"mapping":None})
        return dict(value)
    def save_selection(self, day, selection, digest):
        self.sessions[day]={"session_date":day.isoformat(),"selection":selection,"sha256":digest,"locked":True,"updated_at":None}
    def save_mapping(self, day, mapping, digest): self.sessions[day].update(mapping=mapping,mapping_sha256=digest)
    def unlock_selection(self, day):
        if self.sessions.get(day,{}).get("activity"): raise ValueError("The stock list cannot change after order activity or a position exists")
        current=self.sessions.setdefault(day,{"session_date":day.isoformat(),"selection":None,"locked":False})
        changed=bool(current.get("locked"));current["locked"]=False;return changed
    def reset_selection(self, day):
        if self.sessions.get(day,{}).get("activity"): raise ValueError("The stock list cannot change after order activity or a position exists")
        current=self.sessions.setdefault(day,{"session_date":day.isoformat()})
        changed=bool(current.get("locked") or current.get("selection"))
        current.update(selection=None,sha256=None,locked=False,mapping=None)
        return changed


def setup_service(monkeypatch, tmp_path):
    fake=MemoryLedgerForTests()
    monkeypatch.setattr(service,"PostgresLedger",lambda _:fake)
    monkeypatch.setenv("LIVE_DATABASE_URL","postgresql://test-only")
    monkeypatch.setenv("DASHBOARD_PASSWORD","test-dashboard-password")
    monkeypatch.setenv("DASHBOARD_SESSION_SECRET","a-test-secret-long-enough-for-session-signing")
    monkeypatch.setenv("DASHBOARD_PUBLIC_ORIGIN","https://desk.example")
    monkeypatch.setenv("DASHBOARD_COOKIE_SECURE","false")
    # Keep this application-lifecycle test independent from real machine/VPS
    # credentials that may be present in the developer environment.
    monkeypatch.setenv("DHAN_CLIENT_ID","")
    monkeypatch.setenv("DHAN_PIN","")
    monkeypatch.setenv("DHAN_TOTP_SECRET","")
    universe=tmp_path/"universe.txt"
    universe.write_text("ABC\nXYZ\n",encoding="utf-8")
    monkeypatch.setenv("DHAN_MIS_UNIVERSE_FILE",str(universe))
    from dhan_desk_v2.instrument_map import Instrument
    monkeypatch.setattr(service.instrument_master,"resolve",
        lambda symbols,allowed:{symbol:Instrument(symbol,str(i+1)) for i,symbol in enumerate(sorted(symbols))})
    monkeypatch.setattr(service.instrument_master,"resolve_partial",
        lambda symbols,allowed: ({symbol:Instrument(symbol,str(i+1)) for i,symbol in enumerate(sorted(symbols))}, {}))
    return fake


def test_login_csv_settings_and_live_switch_fail_closed(monkeypatch,tmp_path):
    fake=setup_service(monkeypatch,tmp_path)
    with TestClient(service.app) as client:
        assert client.get("/health").json()["execution_runtime"]=="NOT_CONFIGURED"
        unauth=client.get("/api/state")
        assert unauth.status_code==401
        bad_origin=client.post("/api/auth/login",json={"password":"test-dashboard-password"})
        assert bad_origin.status_code==403
        signed=client.post("/api/auth/login",headers={"Origin":"https://desk.example"},
                           json={"password":"test-dashboard-password"})
        assert signed.status_code==200
        assert client.get("/api/state").status_code==200
        csv="symbol,direction\nABC,LONG\nXYZ,SHORT\n"
        locked=client.post("/api/csv/lock",headers={"Origin":"https://desk.example","Content-Type":"text/csv"},content=csv)
        assert locked.status_code==200 and len(locked.json()["selection"])==2
        again=client.post("/api/csv/lock",headers={"Origin":"https://desk.example","Content-Type":"text/csv"},content=csv)
        assert again.status_code==200 and again.json()["duplicate"] is True
        different=client.post("/api/csv/lock",headers={"Origin":"https://desk.example","Content-Type":"text/csv"},content="symbol,direction\nXYZ,LONG\n")
        assert different.status_code==409
        settings={"size_mode":"QUANTITY","quantity":2,"capital_per_stock":"100000",
                  "trigger_mode":"FIRST_CROSS_ANY_DIRECTION","stop_mode":"PERCENT",
                  "stop_percent":"1.5","eod_time":"15:00"}
        updated=client.put("/api/settings",headers={"Origin":"https://desk.example"},json=settings)
        assert updated.status_code==200 and updated.json()["settings"]["trigger_mode"]=="FIRST_CROSS_ANY_DIRECTION"
        on=client.put("/api/live/control",headers={"Origin":"https://desk.example"},json={"enabled":True})
        assert on.status_code==200 and on.json()["live_switch"] is True
        assert fake.read_control() is True
        # Locking auto-maps the CSV, so mapping is fresh; unavailable runtime
        # gates still keep the overall desk not ready/fail-closed.
        readiness = on.json()["readiness"]
        assert readiness["mapping_fresh"] is True
        assert readiness["dhan_authenticated"] is False
        assert readiness["ledger_healthy"] is True
        state = client.get("/api/state").json()
        assert state["ready"] is False
        assert state["entry_ready"] is False
        assert state["mapping_ready"] is True
        off=client.put("/api/live/control",headers={"Origin":"https://desk.example"},json={"enabled":False})
        assert off.status_code==200 and fake.read_control() is False


def test_list_can_unlock_change_and_reset_before_order_activity(monkeypatch,tmp_path):
    fake=setup_service(monkeypatch,tmp_path)
    monkeypatch.setattr(service,"session_coordinator",None)
    headers={"Origin":"https://desk.example","Content-Type":"text/csv"}
    with TestClient(service.app) as client:
        client.post("/api/auth/login",headers={"Origin":"https://desk.example"},
                    json={"password":"test-dashboard-password"})
        first=client.post("/api/csv/lock",headers=headers,content="symbol,direction\nABC,LONG\n")
        assert first.status_code==200
        unlocked=client.post("/api/csv/unlock",headers={"Origin":"https://desk.example"})
        assert unlocked.status_code==200 and not fake.session(service.current_day())["locked"]
        replacement=client.post("/api/csv/lock",headers=headers,content="symbol,direction\nXYZ,SHORT\n")
        assert replacement.status_code==200 and replacement.json()["selection"][0]["symbol"]=="XYZ"
        reset=client.post("/api/csv/reset",headers={"Origin":"https://desk.example"})
        assert reset.status_code==200
        assert fake.session(service.current_day())["selection"] is None


def test_list_unlock_is_allowed_when_live_is_on_but_blocked_after_activity(monkeypatch,tmp_path):
    fake=setup_service(monkeypatch,tmp_path)
    monkeypatch.setattr(service,"session_coordinator",None)
    with TestClient(service.app) as client:
        client.post("/api/auth/login",headers={"Origin":"https://desk.example"},
                    json={"password":"test-dashboard-password"})
        headers={"Origin":"https://desk.example","Content-Type":"text/csv"}
        assert client.post("/api/csv/lock",headers=headers,content="symbol,direction\nABC,LONG\n").status_code==200
        fake.enabled=True
        allowed=client.post("/api/csv/unlock",headers={"Origin":"https://desk.example"})
        assert allowed.status_code==200
        fake.sessions[service.current_day()]["activity"]=True
        blocked=client.post("/api/csv/unlock",headers={"Origin":"https://desk.example"})
        assert blocked.status_code==409


def test_malformed_broker_book_envelope_is_ignored(monkeypatch):
    class Runtime:
        def refresh_positions(self):
            pass

    class Ledger:
        def save_broker_books(self, day, books):
            self.saved = books

        def opening_ranges(self, day):
            return {}

        def pending_intents(self, day):
            raise AssertionError("malformed books must not enter reconciliation")

    class Broker:
        authenticated = True

        def account_books(self):
            return {"orders": {"data": {"unexpected": "shape"}},
                    "positions": {"data": {"unexpected": "shape"}},
                    "trades": []}

    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "dhan", Broker())
    service.reconcile_broker_books()


def test_exit_is_not_marked_filled_without_terminal_broker_status(monkeypatch):
    class Runtime:
        def refresh_positions(self):
            pass

    class Ledger:
        def save_broker_books(self, day, books):
            pass

        def opening_ranges(self, day):
            return {}

        def pending_intents(self, day):
            return [{"intent_id": "i1", "intent_type": "EXIT", "position_id": "p1",
                     "security_id": "123", "correlation_id": "c1", "broker_order_id": "o1"}]

        def update_intent(self, *args):
            raise AssertionError("unconfirmed exit must remain pending")

        def close_position(self, *args):
            raise AssertionError("unconfirmed exit must retain the position")

    class Broker:
        authenticated = True

        def account_books(self):
            return {"orders": [{"orderId": "o1", "orderStatus": "PENDING"}],
                    "positions": [], "trades": []}

    monkeypatch.setattr(service, "execution_runtime", Runtime())
    monkeypatch.setattr(service, "ledger", Ledger())
    monkeypatch.setattr(service, "dhan", Broker())
    service.reconcile_broker_books()


def test_scheduled_reset_targets_next_regular_session_at_19_and_current_at_07(monkeypatch):
    evening = service.scheduled_reset_target(datetime(2026, 12, 18, 19, 0, tzinfo=IST))
    assert evening[0] == date(2026, 12, 21)
    assert evening[2] == "EVENING"

    monkeypatch.setattr(service, "current_day", lambda: date(2026, 12, 21))
    morning = service.scheduled_reset_target(datetime(2026, 12, 21, 7, 1, tzinfo=IST))
    assert morning[0] == date(2026, 12, 21)
    assert morning[1].hour == 7
    assert morning[2] == "MORNING_FALLBACK"
    assert service.scheduled_reset_target(datetime(2026, 12, 21, 10, 0, tzinfo=IST)) is None



def test_settings_can_change_while_live_switch_is_armed(monkeypatch,tmp_path):
    fake=setup_service(monkeypatch,tmp_path)
    with TestClient(service.app) as client:
        signed=client.post("/api/auth/login",
                           headers={"Origin":"https://desk.example"},
                           json={"password":"test-dashboard-password"})
        assert signed.status_code==200
        enabled=client.put("/api/live/control",
                           headers={"Origin":"https://desk.example"},
                           json={"enabled":True})
        assert enabled.status_code==200
        updated=client.put("/api/settings",
                           headers={"Origin":"https://desk.example"},
                           json={"size_mode":"QUANTITY","quantity":3,
                                 "capital_per_stock":"100000",
                                 "trigger_mode":"SIGNAL_DIRECTION",
                                 "stop_mode":"OFF","stop_percent":"1",
                                 "eod_time":"15:00"})
        assert updated.status_code==200
        assert updated.json()["settings"]["quantity"]==3
        assert fake.read_control() is True
