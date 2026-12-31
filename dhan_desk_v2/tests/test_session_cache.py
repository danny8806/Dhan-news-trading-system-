import json,os
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import pytest
from dhan_desk_v2.dhan_api import DhanApi
from dhan_desk_v2.session_cache import restore_validated_session,save_validated_session

CID='fixture-account';TOKEN='fixture-private-session-not-a-real-token';Z=ZoneInfo('Asia/Kolkata')

@pytest.fixture
def configured(tmp_path,monkeypatch):
    path=tmp_path/'private'/'access_token.json';path.parent.mkdir(mode=0o700)
    monkeypatch.setenv('DHAN_SESSION_CACHE_PATH',str(path))
    api=DhanApi(CID,'fixture-pin','JBSWY3DPEHPK3PXP',session=object())
    now=datetime.now(Z)
    payload={'client_id':CID,'access_token':TOKEN,'created_at':now.isoformat(),'expires_at':(now+timedelta(hours=24)).isoformat()}
    return api,path,payload

def write(path,payload):
    path.write_text(json.dumps(payload));os.chmod(path,0o600)

def test_restart_restores_only_after_profile_binding_validation(configured,monkeypatch):
    api,path,payload=configured;write(path,payload);calls=[]
    def request(method,route,**kw):
        calls.append((method,route,kw['profile_candidate']))
        return {'dhanClientId':CID}
    monkeypatch.setattr(api,'_request',request)
    assert api.login()=={'dhan_client_id':CID,'authenticated':True}
    assert calls==[('GET','/profile',TOKEN)] and api.authenticated
    assert api.token_created_at==datetime.fromisoformat(payload['created_at'])

@pytest.mark.parametrize('bad',['wrong_client','expired','near_expiry','future_created','missing_token','naive_time','malformed'])
def test_invalid_cache_never_authenticates(configured,monkeypatch,bad):
    api,path,payload=configured;now=datetime.now(Z);calls=[]
    if bad=='wrong_client':payload['client_id']='other-account'
    if bad=='expired':payload['expires_at']=(now-timedelta(seconds=1)).isoformat()
    if bad=='near_expiry':payload['expires_at']=(now+timedelta(minutes=1)).isoformat()
    if bad=='future_created':payload['created_at']=(now+timedelta(hours=1)).isoformat()
    if bad=='missing_token':payload.pop('access_token')
    if bad=='naive_time':payload['expires_at']=now.replace(tzinfo=None).isoformat()
    write(path,payload)
    if bad=='malformed':path.write_text('{not-json')
    monkeypatch.setattr(api,'_request',lambda *a,**k:calls.append(a))
    assert restore_validated_session(api) is None and not api.authenticated and calls==[]

@pytest.mark.parametrize('failure',['wrong_account','rejected_profile'])
def test_provider_rejects_cache_without_installing_token(configured,monkeypatch,failure):
    api,path,payload=configured;write(path,payload)
    def request(*args,**kw):
        if failure=='rejected_profile':raise RuntimeError('fixture rejection')
        return {'dhanClientId':'other-account'}
    monkeypatch.setattr(api,'_request',request)
    assert restore_validated_session(api) is None and not api.authenticated

def test_atomic_cache_roundtrip_is_private_and_does_not_log_token(configured,monkeypatch,caplog):
    api,path,payload=configured
    api._token=TOKEN;api._created_at=datetime.fromisoformat(payload['created_at']);api._expires_at=datetime.fromisoformat(payload['expires_at'])
    save_validated_session(api)
    assert json.loads(path.read_text())==payload
    if os.name=='posix':assert path.stat().st_mode & 0o077==0
    assert not list(path.parent.glob('.session-*'))
    assert TOKEN not in caplog.text

def test_cache_disabled_does_not_use_files_or_profile(monkeypatch):
    monkeypatch.delenv('DHAN_SESSION_CACHE_PATH',raising=False)
    api=DhanApi(CID,'fixture','JBSWY3DPEHPK3PXP',session=object())
    assert restore_validated_session(api) is None
    save_validated_session(api)

def test_failed_write_does_not_clear_current_authentication(configured,monkeypatch,caplog):
    api,path,payload=configured;api._token=TOKEN
    api._created_at=datetime.fromisoformat(payload['created_at']);api._expires_at=datetime.fromisoformat(payload['expires_at'])
    monkeypatch.setattr('dhan_desk_v2.session_cache.tempfile.mkstemp',lambda **kw:(_ for _ in ()).throw(OSError('fixture error')))
    save_validated_session(api)
    assert api.authenticated and TOKEN not in caplog.text
