"""Independent black-box audit scenarios.

These tests deliberately use new fixtures and exercise public behavior rather
than reusing the normal unit-test helper classes.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import threading
import time
from zoneinfo import ZoneInfo

from dhan_desk_v2.dhan_api import DhanApi
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.opening_range import extract_opening_range
from dhan_desk_v2.runtime import DhanExecutionRuntime
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator


IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)
START = datetime(2026, 12, 18, 9, 15, tzinfo=IST)


class AuditHttpResponse:
    def __init__(self, value, status=200):
        self.value = value
        self.status_code = status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.value


class AuditHttp:
    def __init__(self):
        self.requests = []

    def request(self, method, url, **kwargs):
        self.requests.append((method, url, kwargs))
        if url.endswith("/charts/intraday"):
            return AuditHttpResponse({
                "status": "success",
                "data": {
                    "timestamp": [
                        (START - timedelta(minutes=1)).timestamp(),
                        START.timestamp(),
                        (START + timedelta(minutes=1)).timestamp(),
                    ],
                    "open": [98, 100, 102], "high": [99, 103, 104],
                    "low": [97, 99, 101], "close": [98.5, 102, 103],
                    "volume": [10, 20, 30],
                },
            })
        raise AssertionError(f"Unexpected endpoint: {url}")


def test_audit_historical_request_contract_and_candle_selection():
    http = AuditHttp()
    api = DhanApi("audit-client", "1234", "JBSWY3DPEHPK3PXP", http)
    api._token = "audit-token"

    raw = api.opening_candle("1333", DAY.isoformat())
    request = http.requests[0]
    assert request[0] == "POST"
    assert request[1].endswith("/v2/charts/intraday")
    assert "/marketfeed/ohlc" not in request[1]
    assert request[2]["json"] == {
        "securityId": "1333", "exchangeSegment": "NSE_EQ", "instrument": "EQUITY",
        "interval": 1, "oi": False,
        "fromDate": "2026-12-18 09:15:00", "toDate": "2026-12-18 09:16:00",
    }

    opening = extract_opening_range(raw, DAY, START + timedelta(minutes=1))
    assert opening["open"] == Decimal("100")
    assert opening["high"] == Decimal("103")
    assert opening["low"] == Decimal("99")
    assert opening["close"] == Decimal("102")


def test_audit_candle_completion_boundary_is_fail_closed():
    payload = {"timestamp": [START.timestamp()], "open": [100], "high": [102],
               "low": [99], "close": [101]}
    try:
        extract_opening_range(payload, DAY, START + timedelta(seconds=59.999))
    except ValueError as error:
        assert "not complete" in str(error)
    else:
        raise AssertionError("ORB candle was accepted before one full minute completed")

    result = extract_opening_range(payload, DAY, START + timedelta(minutes=1))
    assert result["start"].startswith("2026-12-18T09:15:00")


class AuditFeed:
    def __init__(self, *args):
        pass


class AuditCandleLedger:
    def __init__(self):
        self.ranges = {}

    def opening_ranges(self, _day):
        return dict(self.ranges)

    def save_opening_range(self, _day, symbol, security_id, candle):
        self.ranges[symbol] = {"security_id": security_id, **candle}


def test_audit_candle_scheduler_uses_five_batches_and_one_second_retry():
    calls = []
    fail_once = {"3"}
    ledger = AuditCandleLedger()
    lock = threading.Lock()

    class CandleSource:
        client_id = "audit-client"

        def feed_token(self):
            return "audit-token"

        def opening_candle(self, security_id, _day):
            with lock:
                calls.append((security_id, time.monotonic()))
            time.sleep(0.03)
            if security_id in fail_once:
                fail_once.remove(security_id)
                raise TimeoutError("fixture failure")
            return {"timestamp": [START.timestamp()], "open": [100], "high": [102],
                    "low": [99], "close": [101]}

    coordinator = DhanSessionCoordinator(
        api=CandleSource(), ledger=ledger, feed_factory=AuditFeed,
        clock=lambda: datetime(2026, 12, 18, 9, 16, 1, tzinfo=IST))
    coordinator._mapping = {f"S{n}": {"security_id": str(n)} for n in range(1, 11)}
    stop = threading.Event()
    worker = threading.Thread(target=coordinator._opening_candle_loop,
                              args=(stop, DAY), daemon=True)
    worker.start()
    deadline = time.monotonic() + 4
    while (len(calls) < 11 or len(ledger.ranges) < 10) and time.monotonic() < deadline:
        time.sleep(0.01)
    stop.set()
    worker.join(2)
    coordinator._candle_pool.shutdown(wait=True, cancel_futures=True)

    assert len(ledger.ranges) == 10
    assert len(calls) == 11
    first = {sid for sid, stamp in calls if stamp < calls[0][1] + 0.5}
    second = {sid for sid, stamp in calls if calls[0][1] + 0.8 <= stamp < calls[0][1] + 1.5}
    retry = {sid for sid, stamp in calls if stamp >= calls[0][1] + 1.8}
    assert first == {str(n) for n in range(1, 6)}
    assert second == {str(n) for n in range(6, 11)}
    assert retry == {"3"}


class AuditStore:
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

    def confirm_position(self, intent_id, position):
        self.intents[intent_id]["status"] = "FILLED"
        self.positions.append(position)


class AuditBroker:
    def __init__(self):
        self.orders = []

    def market_order(self, **payload):
        self.orders.append(payload)
        return {"orderId": f"audit-order-{len(self.orders)}"}


def test_audit_tick_to_order_to_actual_direction_stop_and_eod():
    store = AuditStore()
    broker = AuditBroker()
    now = [datetime(2026, 12, 18, 9, 20, tzinfo=IST)]
    settings = DeskSettings(size_mode="CAPITAL", capital_per_stock=Decimal("1000"),
                            trigger_mode="FIRST_CROSS_ANY_DIRECTION",
                            stop_mode="ORB_HIGH_LOW", eod_time="15:00")
    runtime = DhanExecutionRuntime(
        broker=broker, store=store,
        readiness=lambda: {key: True for key in (
            "dhan_authenticated", "ledger_healthy", "mapping_fresh",
            "opening_candle_complete", "market_feed_fresh", "market_window",
            "order_update_connected", "broker_books_fresh", "live_switch")},
        settings=lambda: settings, clock=lambda: now[0])
    runtime.load_session(DAY, [{"symbol": "AUDIT", "direction": "LONG"}],
                         {"AUDIT": {"security_id": "1333"}},
                         {"AUDIT": {"high": "105", "low": "95"}})
    stamp = now[0].astimezone(timezone.utc)
    runtime.on_tick(Tick("1333", 100, stamp, 1, stamp))
    entry = runtime.on_tick(Tick("1333", 94, stamp, 1, stamp))

    assert entry[0]["status"] == "ACKNOWLEDGED"
    assert broker.orders[0]["direction"] == "SHORT"
    assert broker.orders[0]["quantity"] == 10
    position = runtime.confirm_fill(intent_id=entry[0]["intent_id"], position_id="audit-pos",
                                    session_date=DAY, symbol="AUDIT", security_id="1333",
                                    direction="SHORT", quantity=10, average_fill=Decimal("94"),
                                    opening_high=Decimal("105"), opening_low=Decimal("95"))
    assert position.stop_price == Decimal("105.00")

    now[0] = datetime(2026, 12, 18, 15, 0, tzinfo=IST)
    eod = runtime.on_timer()
    assert eod[0]["reason"] == "EOD"
    assert broker.orders[1]["direction"] == "LONG"
    assert broker.orders[1]["quantity"] == 10
