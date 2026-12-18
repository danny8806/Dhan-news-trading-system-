from dhan_desk_v2.auth import issue_session, valid_session


def test_signed_session_accepts_only_valid_unexpired_cookie():
    cookie = issue_session("a-long-test-secret", now=1000)
    assert valid_session(cookie, "a-long-test-secret", now=1001)
    assert not valid_session(cookie, "different-secret", now=1001)
    assert not valid_session(cookie, "a-long-test-secret", now=1000 + 12 * 60 * 60 + 1)
    assert not valid_session(cookie + "x", "a-long-test-secret", now=1001)

