from datetime import datetime, timedelta
import threading
import time
from zoneinfo import ZoneInfo

import pytest

from dhan_desk_v2.dhan_api import DhanApi, DhanLoginError, current_totp


class FakeResponse:
    def __init__(self, payload, status=200):
        self.payload, self.status_code = payload, status
    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("HTTP failure")
    def json(self):
        return self.payload


class FakeSession:
    def __init__(self):
        self.calls=[]
    def post(self, url, **kwargs):
        self.calls.append(("POST",url,kwargs))
        return FakeResponse({"dhanClientId":"1234567890","accessToken":"test-token",
                             "expiryTime":(datetime.now(ZoneInfo("Asia/Kolkata"))+timedelta(hours=20)).isoformat()})
    def request(self, method, url, **kwargs):
        self.calls.append((method,url,kwargs))
        if url.endswith("/profile"):
            return FakeResponse({"dhanClientId":"1234567890"})
        if url.endswith("/marketfeed/ltp"):
            return FakeResponse({"data":{"NSE_EQ":{"12345":{"last_price":100.5}}}})
        return FakeResponse({"orderId":"mock-order"})


def test_totp_is_six_digits_and_stable_within_window():
    first=current_totp("JBSWY3DPEHPK3PXP", timestamp=1700000000)
    assert len(first)==6 and first.isdigit()
    assert current_totp("JBSWY3DPEHPK3PXP", timestamp=1700000001)==first


def test_login_binds_profile_and_market_order_is_one_post_with_dhan_payload():
    session=FakeSession()
    client=DhanApi("1234567890","1234","JBSWY3DPEHPK3PXP",session)
    assert client.login()=={"dhan_client_id":"1234567890","authenticated":True}
    result=client.market_order(security_id="12345",direction="LONG",quantity=2,correlation_id="dhan-test-1")
    assert result=={"orderId":"mock-order"}
    writes=[call for call in session.calls if call[0]=="POST" and call[1].endswith("/orders")]
    assert len(writes)==1
    payload=writes[0][2]["json"]
    assert payload=={"dhanClientId":"1234567890","correlationId":"dhan-test-1",
        "transactionType":"BUY","exchangeSegment":"NSE_EQ","productType":"INTRADAY",
        "orderType":"MARKET","validity":"DAY","securityId":"12345","quantity":2,
        "price":0,"triggerPrice":0,"disclosedQuantity":0,"afterMarketOrder":False}


def test_unmapped_or_invalid_order_fails_before_transport():
    session=FakeSession()
    client=DhanApi("1234567890","1234","JBSWY3DPEHPK3PXP",session)
    client.login()
    before=len(session.calls)
    try:
        client.market_order(security_id="bad",direction="LONG",quantity=1,correlation_id="x")
    except ValueError:
        pass
    else:
        raise AssertionError("invalid instrument should fail")
    assert len(session.calls)==before


def test_batched_ltp_snapshot_parses_dhan_marketfeed_response():
    session=FakeSession()
    client=DhanApi("1234567890","1234","JBSWY3DPEHPK3PXP",session)
    client.login()
    assert client.ltp(["12345", "bad"]) == {"12345": 100.5}


def test_opening_candle_uses_historical_intraday_payload_not_quote_ohlc():
    class CandleSession(FakeSession):
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            if url.endswith("/charts/intraday"):
                return FakeResponse({"open": [100], "high": [102], "low": [99],
                                     "close": [101], "volume": [1000],
                                     "timestamp": [1797565500]})
            return super().request(method, url, **kwargs)

    session = CandleSession()
    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", session)
    client._token = "already-authenticated"
    result = client.opening_candle("12345", "2026-12-18")
    assert result["high"] == [102]
    call = next(row for row in session.calls if row[1].endswith("/charts/intraday"))
    assert call[0] == "POST"
    assert call[2]["json"] == {
        "securityId": "12345", "exchangeSegment": "NSE_EQ", "instrument": "EQUITY",
        "interval": 1, "oi": False,
        "fromDate": "2026-12-18", "toDate": "2026-12-18",
    }


def test_rate_limit_is_a_single_failed_request_without_an_unsafe_retry():
    class RateLimitedSession(FakeSession):
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return FakeResponse({"errorCode": "429"}, status=429)

    session = RateLimitedSession()
    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", session)
    client._token = "already-authenticated"
    try:
        client.ltp(["12345"])
    except RuntimeError:
        pass
    else:
        raise AssertionError("rate-limited request must fail closed")
    assert len(session.calls) == 1


def test_authentication_account_mismatch_clears_token():
    class MismatchSession(FakeSession):
        def post(self, url, **kwargs):
            self.calls.append(("POST", url, kwargs))
            return FakeResponse({"dhanClientId": "different", "accessToken": "token"})

    session = MismatchSession()
    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", session)
    try:
        client.login()
    except RuntimeError:
        pass
    else:
        raise AssertionError("account mismatch must fail closed")
    assert not client.authenticated


@pytest.mark.parametrize("existing_token", ["", "verified-token"])
def test_candidate_token_is_published_only_after_account_check(existing_token):
    class RenewingSession(FakeSession):
        profile_status = 403

        def request(self, method, url, **kwargs):
            assert method == "GET" and url.endswith("/profile")
            assert kwargs["headers"]["access-token"] == "test-token"
            assert client.feed_token() == existing_token
            return FakeResponse({"dhanClientId": "1234567890"}, self.profile_status)

    session = RenewingSession()
    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", session)
    client._token = existing_token
    client._expires_at = datetime.now(ZoneInfo("Asia/Kolkata")) + timedelta(hours=1)
    with pytest.raises(DhanLoginError, match="^PROFILE_REQUEST_FAILED$"):
        client.login()
    assert client.feed_token() == existing_token
    session.profile_status = 200
    assert client.login()["authenticated"] is True
    assert client.feed_token() == "test-token"


def test_token_without_expiry_offset_uses_ist():
    class NaiveExpirySession(FakeSession):
        def post(self, url, **kwargs):
            expiry = datetime.now(ZoneInfo("Asia/Kolkata")) + timedelta(hours=3)
            return FakeResponse({"dhanClientId": "1234567890", "accessToken": "test-token",
                                 "expiryTime": expiry.replace(tzinfo=None).isoformat()})

    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", NaiveExpirySession())
    assert client.login()["authenticated"] is True
    remaining = client.token_expiry - datetime.now(ZoneInfo("Asia/Kolkata"))
    assert timedelta(hours=2, minutes=59) < remaining <= timedelta(hours=3)


def test_eod_cancel_is_a_single_delete_and_never_a_stop_order():
    session=FakeSession()
    client=DhanApi("1234567890","1234","JBSWY3DPEHPK3PXP",session)
    client._token="dry-token"
    client.cancel_order("12345")
    assert len(session.calls)==1
    assert session.calls[0][:2]==("DELETE","https://api.dhan.co/v2/orders/12345")
    assert session.calls[0][2]["json"] is None
    with pytest.raises(ValueError):
        client.cancel_order("../orders")
    assert len(session.calls)==1


def test_eod_cancel_transport_timeout_has_no_automatic_write_retry():
    import requests
    class TimeoutSession(FakeSession):
        def request(self,method,url,**kwargs):
            self.calls.append((method,url,kwargs))
            raise requests.Timeout("uncertain cancellation")
    session=TimeoutSession()
    client=DhanApi("1234567890","1234","JBSWY3DPEHPK3PXP",session)
    client._token="dry-token"
    with pytest.raises(requests.Timeout):
        client.cancel_order("12345")
    assert len(session.calls)==1


def test_shared_request_scheduler_spaces_concurrent_reads():
    starts = []
    lock = threading.Lock()

    class RecordingSession(FakeSession):
        def request(self, method, url, **kwargs):
            with lock:
                starts.append(time.monotonic())
            return FakeResponse({"ok": True})

    client = DhanApi("1234567890", "1234", "JBSWY3DPEHPK3PXP", RecordingSession())
    client._token = "already-authenticated"
    threads = [threading.Thread(target=client._request, args=("POST", "/marketfeed/ltp"))
               for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(starts) == 3
    assert all(later - earlier >= 0.09
               for earlier, later in zip(starts, starts[1:]))
