"""The scheduler must notice a session rejected between daily logins."""
from datetime import timedelta
import pytest
from dhan_desk_v2 import app

@pytest.mark.parametrize('recovery_fails',[False,True])
def test_rejected_session_wakes_daily_login_without_login_storm(monkeypatch,recovery_fails):
    calls=[]
    class Timer:
        now=0.;stopped=False;invalidated=False
        def is_set(self):return self.stopped
        def wait(self,seconds):
            self.now+=seconds
            if len(calls)==1 and not self.invalidated and seconds>0:
                broker.authenticated=False;self.invalidated=True
            if self.now>50:self.stopped=True
            return self.stopped
    timer=Timer()
    class Broker:
        authenticated=False
        def login(self):
            calls.append(timer.now)
            if len(calls)==2 and recovery_fails:raise RuntimeError('isolated auth failure')
            self.authenticated=True
            if len(calls)==(3 if recovery_fails else 2):timer.stopped=True
    broker=Broker()
    monkeypatch.setattr(app,'dhan',broker)
    monkeypatch.setattr(app,'stop_auth',timer)
    monkeypatch.setattr(app.time,'monotonic',lambda:timer.now)
    monkeypatch.setattr(app,'auth_state',{})
    monkeypatch.setattr(app,'_next_login_time',lambda now:now+timedelta(hours=1))
    app.auto_login_worker()
    assert calls==([0,1,36] if recovery_fails else [0,1])

def test_healthy_session_is_not_renewed_every_poll(monkeypatch):
    calls=[]
    class Timer:
        now=0.;stopped=False
        def is_set(self):return self.stopped
        def wait(self,seconds):
            self.now+=seconds
            if self.now>=10:self.stopped=True
            return self.stopped
    timer=Timer()
    class Broker:
        authenticated=False
        def login(self):calls.append(timer.now);self.authenticated=True
    monkeypatch.setattr(app,'dhan',Broker());monkeypatch.setattr(app,'stop_auth',timer)
    monkeypatch.setattr(app.time,'monotonic',lambda:timer.now)
    monkeypatch.setattr(app,'auth_state',{})
    monkeypatch.setattr(app,'_next_login_time',lambda now:now+timedelta(hours=1))
    app.auto_login_worker()
    assert calls==[0]
