"""Optional owner-only restart cache; every restored token is profile-validated."""
from __future__ import annotations
import json
import logging
import os
from pathlib import Path
import tempfile
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from .observability import log_event

logger=logging.getLogger(__name__)
IST=ZoneInfo('Asia/Kolkata')

def _path():
    value=os.environ.get('DHAN_SESSION_CACHE_PATH','').strip()
    return Path(value) if value else None

def restore_validated_session(api):
    path=_path()
    if path is None or not path.exists():return None
    try:
        if path.is_symlink() or path.stat().st_size>16384:return None
        if os.name=='posix' and path.stat().st_mode & 0o077:return None
        value=json.loads(path.read_text())
        if not isinstance(value,dict) or value.get('client_id')!=api.client_id:return None
        token=value.get('access_token')
        if not isinstance(token,str) or not token:return None
        expires=datetime.fromisoformat(value['expires_at']);created=datetime.fromisoformat(value['created_at'])
        now=datetime.now(IST)
        if expires.tzinfo is None or created.tzinfo is None or expires<=now+timedelta(minutes=15) or created>now:return None
        profile=api._bound_profile(api._request('GET','/profile',profile_candidate=token))
        with api._lock:
            api._token=token;api._expires_at=expires;api._created_at=created
        log_event(logger,logging.INFO,'dhan.auth',stage='session_cache',retry_count=0,final_outcome='RESTORED_AND_PROFILE_VALIDATED')
        return profile
    except Exception as exc:
        # Never echo file contents, credential values or provider messages.
        log_event(logger,logging.WARNING,'dhan.auth',stage='session_cache',error=exc,retry_count=0,final_outcome='CACHE_REJECTED_LOGIN_REQUIRED')
        return None

def save_validated_session(api):
    path=_path()
    if path is None:return
    temporary=None
    try:
        path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        if path.is_symlink():raise ValueError('Invalid cache path')
        with api._lock:
            if not api._token or api._expires_at is None or api._created_at is None:return
            value={'client_id':api.client_id,'access_token':api._token,
                'expires_at':api._expires_at.isoformat(),'created_at':api._created_at.isoformat()}
        fd,name=tempfile.mkstemp(prefix='.session-',dir=path.parent);temporary=Path(name)
        with os.fdopen(fd,'w') as handle:
            json.dump(value,handle);handle.flush();os.fsync(handle.fileno())
        os.chmod(temporary,0o600);os.replace(temporary,path);temporary=None
    except Exception as exc:
        # A cache write failure must not invalidate an authenticated session.
        log_event(logger,logging.WARNING,'dhan.auth',stage='session_cache_write',error=exc,retry_count=0,final_outcome='NOT_CACHED')
    finally:
        if temporary is not None:temporary.unlink(missing_ok=True)
