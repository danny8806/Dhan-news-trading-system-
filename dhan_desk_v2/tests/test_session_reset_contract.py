"""Session reset, scheduled-reset and protected-position contract tests."""
from __future__ import annotations

import json
import logging
import sqlite3
import threading
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

import dhan_desk_v2.app as service
from dhan_desk_v2.domain import DeskSettings
from dhan_desk_v2.ledger import (ACTIVE_ORDER_STATUSES, PostgresLedger,
                                 existing_reset_outcome)
from dhan_desk_v2.market_feed import Tick
from dhan_desk_v2.runtime import DhanExecutionRuntime, Position
from dhan_desk_v2.session_coordinator import DhanSessionCoordinator

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 18)          # Friday
NEXT_DAY = date(2026, 12, 21)     # Monday
NOW = datetime(2026, 12, 18, 9, 20, tzinfo=IST)


def structured_records(caplog) -> list[dict]:
    rows = []
    for record in caplog.records:
        message = record.getMessage()
        _prefix, separator, raw = message.partition(" {")
        if not separator:
            continue
        try:
            payload = json.loads("{" + raw)
        except ValueError:
            continue
        if isinstance(payload, dict):
            rows.append(payload)
    return rows


def stage_rows(caplog, stage: str) -> list[dict]:
    return [row for row in structured_records(caplog) if row.get("stage") == stage]


def assert_no_secret_in_logs(caplog, *secrets: str) -> None:
    combined = "\n".join(record.getMessage() for record in caplog.records)
    for secret in secrets:
        assert secret not in combined


# ---------------------------------------------------------------------------
# existing_reset_outcome
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("marker,newer,expected", [
    ("RESET", False, "ALREADY_RESET"),
    ("RESET", True, "SKIPPED_NEWER_SELECTION"),
    ("SKIPPED_NEWER_SELECTION", False, "SKIPPED_NEWER_SELECTION"),
    ("SKIPPED_NEWER_SELECTION", True, "SKIPPED_NEWER_SELECTION"),
    ("OTHER_OUTCOME", False, "OTHER_OUTCOME"),
    ("OTHER_OUTCOME", True, "SKIPPED_NEWER_SELECTION"),
])
def test_existing_reset_outcome_matrix(marker, newer, expected):
    assert existing_reset_outcome(marker, newer) == expected


# ---------------------------------------------------------------------------
# PostgresLedger.scheduled_reset_selection using a scripted transaction engine
# ---------------------------------------------------------------------------

class _FakeResult:
    def __init__(self, row=None, scalar=None):
        self._row = row
        self._scalar = scalar

    def first(self):
        return self._row

    def scalar(self):
        return self._scalar

    def scalar_one(self):
        return self._scalar


class _FakeResetStore:
    """In-memory equivalent of the tables touched by scheduled_reset_selection."""

    def __init__(self, *, live=False, sessions=None, markers=None,
                 order_activity=False, now=None):
        self.live = live
        self.sessions = dict(sessions or {})
        self.markers = dict(markers or {})
        self.order_activity = order_activity
        self.now = now or datetime(2026, 12, 21, 8, 0, tzinfo=IST)
        self.statements: list[str] = []
        self.events: list[dict] = []


class _FakeResetConnection:
    def __init__(self, state: _FakeResetStore):
        self.state = state

    def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        values = dict(params or {})
        self.state.statements.append(sql)
        if "SELECT live_switch" in sql:
            return _FakeResult(scalar=1 if self.state.live else 0)
        if "SELECT outcome,reset_at,updated_at FROM dhan_desk_v2.session_resets" in sql:
            return _FakeResult(row=self.state.markers.get(values["day"]))
        if "SELECT selection,locked,updated_at FROM dhan_desk_v2.sessions" in sql:
            return _FakeResult(row=self.state.sessions.get(values["day"]))
        if "SELECT EXISTS(SELECT 1 FROM dhan_desk_v2.order_intents" in sql:
            return _FakeResult(scalar=self.state.order_activity)
        if sql.startswith("INSERT INTO dhan_desk_v2.sessions"):
            day = values["day"]
            if day not in self.state.sessions:
                self.state.sessions[day] = (None, False, self.state.now)
            return _FakeResult()
        if sql.startswith("UPDATE dhan_desk_v2.sessions SET selection=NULL"):
            selection, locked, _updated = self.state.sessions[values["day"]]
            self.state.sessions[values["day"]] = (None, False, self.state.now)
            return _FakeResult()
        if sql.startswith("INSERT INTO dhan_desk_v2.session_resets"):
            self.state.markers[values["day"]] = (
                values["outcome"], values["reset_at"], self.state.now)
            return _FakeResult()
        if sql.startswith("INSERT INTO dhan_desk_v2.events"):
            self.state.events.append(values)
            return _FakeResult()
        raise AssertionError(f"Unexpected SQL: {sql}")


class _FakeResetEngine:
    def __init__(self, state: _FakeResetStore):
        self.state = state

    @contextmanager
    def begin(self):
        yield _FakeResetConnection(self.state)


def _ledger_with_state(state: _FakeResetStore) -> PostgresLedger:
    ledger = object.__new__(PostgresLedger)
    ledger.engine = _FakeResetEngine(state)
    return ledger


def _mutations(state: _FakeResetStore) -> list[str]:
    return [sql for sql in state.statements
            if sql.startswith(("INSERT", "UPDATE", "DELETE"))]


def test_first_time_reset_creates_placeholder_after_reset_at_but_still_resets():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    # Database now() is later than the 07:00 reset timestamp: the placeholder
    # session row created by the reset must not look like a newer selection.
    state = _FakeResetStore(now=datetime(2026, 12, 21, 8, 15, tzinfo=IST))
    ledger = _ledger_with_state(state)
    outcome = ledger.scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "RESET"
    assert NEXT_DAY in state.sessions
    selection, locked, updated_at = state.sessions[NEXT_DAY]
    assert selection is None and locked is False and updated_at == state.now
    assert state.markers[NEXT_DAY][0] == "RESET"
    assert state.events[-1]["event"] == "SELECTION_RESET"
    mutations = _mutations(state)
    assert any(sql.startswith("INSERT INTO dhan_desk_v2.sessions") for sql in mutations)
    assert any(sql.startswith("UPDATE dhan_desk_v2.sessions SET selection=NULL")
               for sql in mutations)


def test_first_time_reset_clears_existing_session_before_reset_at():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    old_selection = [{"symbol": "ABC", "direction": "LONG"}]
    old_updated = datetime(2026, 12, 18, 19, 0, tzinfo=IST)
    state = _FakeResetStore(
        sessions={NEXT_DAY: (old_selection, True, old_updated)},
        now=datetime(2026, 12, 21, 7, 0, 30, tzinfo=IST))
    outcome = _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "RESET"
    selection, locked, updated_at = state.sessions[NEXT_DAY]
    assert selection is None and locked is False and updated_at == state.now
    assert state.markers[NEXT_DAY][0] == "RESET"
    assert state.events[-1]["event"] == "SELECTION_RESET"


def test_first_time_reset_skips_selection_newer_than_reset_marker():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    newer = [{"symbol": "ABC", "direction": "LONG"}]
    newer_updated = datetime(2026, 12, 21, 7, 30, tzinfo=IST)
    state = _FakeResetStore(
        sessions={NEXT_DAY: (newer, True, newer_updated)},
        now=datetime(2026, 12, 21, 7, 35, tzinfo=IST))
    outcome = _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "SKIPPED_NEWER_SELECTION"
    assert state.sessions[NEXT_DAY] == (newer, True, newer_updated)
    assert state.markers[NEXT_DAY][0] == "SKIPPED_NEWER_SELECTION"
    assert state.events[-1]["event"] == "SELECTION_RESET_SKIPPED"
    assert not any(sql.startswith(("INSERT INTO dhan_desk_v2.sessions",
                                   "UPDATE dhan_desk_v2.sessions"))
                   for sql in state.statements)
    assert not any("SELECT EXISTS(SELECT 1 FROM dhan_desk_v2.order_intents" in sql
                   for sql in state.statements)


def test_repeat_reset_marker_returns_already_reset_without_mutation():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    marker_updated = datetime(2026, 12, 21, 7, 0, 1, tzinfo=IST)
    session_updated = datetime(2026, 12, 21, 7, 0, 1, tzinfo=IST)
    state = _FakeResetStore(
        markers={NEXT_DAY: ("RESET", reset_at, marker_updated)},
        sessions={NEXT_DAY: (None, False, session_updated)})
    ledger = _ledger_with_state(state)
    outcome = ledger.scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "ALREADY_RESET"
    assert state.markers[NEXT_DAY] == ("RESET", reset_at, marker_updated)
    assert state.sessions[NEXT_DAY] == (None, False, session_updated)
    assert state.events == []
    assert _mutations(state) == []


def test_reset_marker_protects_selection_saved_after_marker():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    marker_updated = datetime(2026, 12, 21, 7, 0, 1, tzinfo=IST)
    marker = ("RESET", reset_at, marker_updated)
    for newer_session in (
        ([{"symbol": "XYZ", "direction": "SHORT"}], True,
         marker_updated + timedelta(minutes=5)),
        (None, True, marker_updated + timedelta(minutes=5)),
    ):
        state = _FakeResetStore(
            markers={NEXT_DAY: marker},
            sessions={NEXT_DAY: newer_session})
        outcome = _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
        assert outcome == "SKIPPED_NEWER_SELECTION"
        assert state.sessions[NEXT_DAY] == newer_session
        assert state.events == []
        assert _mutations(state) == []


def test_old_marker_with_empty_newer_session_row_is_already_reset():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    marker_updated = datetime(2026, 12, 21, 7, 0, 1, tzinfo=IST)
    state = _FakeResetStore(
        markers={NEXT_DAY: ("RESET", reset_at, marker_updated)},
        sessions={NEXT_DAY: (None, False, marker_updated + timedelta(minutes=5))})
    outcome = _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "ALREADY_RESET"
    assert _mutations(state) == []


def test_stored_skipped_marker_is_reported_without_clearing():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    marker_updated = datetime(2026, 12, 21, 7, 0, 1, tzinfo=IST)
    session = ([{"symbol": "ABC", "direction": "LONG"}], True,
               datetime(2026, 12, 21, 6, 0, tzinfo=IST))
    state = _FakeResetStore(
        markers={NEXT_DAY: ("SKIPPED_NEWER_SELECTION", reset_at, marker_updated)},
        sessions={NEXT_DAY: session})
    outcome = _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert outcome == "SKIPPED_NEWER_SELECTION"
    assert state.sessions[NEXT_DAY] == session
    assert _mutations(state) == []


def test_scheduled_reset_blocked_by_live_switch_before_any_mutation():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    state = _FakeResetStore(live=True)
    with pytest.raises(ValueError, match="live switch OFF"):
        _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert state.markers == {} and state.events == [] and _mutations(state) == []


def test_scheduled_reset_blocked_by_order_activity_or_open_position():
    reset_at = datetime(2026, 12, 21, 7, 0, tzinfo=IST)
    state = _FakeResetStore(order_activity=True)
    with pytest.raises(ValueError, match="order activity or an open position"):
        _ledger_with_state(state).scheduled_reset_selection(NEXT_DAY, reset_at)
    assert NEXT_DAY not in state.sessions
    assert state.markers == {} and state.events == [] and _mutations(state) == []


# ---------------------------------------------------------------------------
# _has_order_activity against a real SQLite schema (ATTACH as dhan_desk_v2)
# ---------------------------------------------------------------------------

class _SQLiteResult:
    def __init__(self, cursor):
        self._cursor = cursor

    def scalar(self):
        return self._cursor.fetchone()[0]


class _SQLiteConnection:
    def __init__(self, raw: sqlite3.Connection):
        self.raw = raw

    def execute(self, statement, params=None):
        values = {}
        for key, value in (params or {}).items():
            values[key] = value.isoformat() if isinstance(value, date) else value
        return _SQLiteResult(self.raw.execute(str(statement), values))


def test_has_order_activity_checks_today_positions_and_all_active_statuses():
    raw = sqlite3.connect(":memory:")
    raw.execute("ATTACH DATABASE ':memory:' AS dhan_desk_v2")
    raw.execute("CREATE TABLE dhan_desk_v2.order_intents "
                "(session_date DATE, symbol TEXT, status TEXT)")
    raw.execute("CREATE TABLE dhan_desk_v2.positions (position_id TEXT PRIMARY KEY)")
    raw.commit()
    conn = _SQLiteConnection(raw)
    other_day = date(2026, 12, 17)

    assert PostgresLedger._has_order_activity(conn, DAY) is False

    raw.execute("INSERT INTO dhan_desk_v2.positions (position_id) VALUES ('pos-1')")
    assert PostgresLedger._has_order_activity(conn, DAY) is True
    raw.execute("DELETE FROM dhan_desk_v2.positions")

    # Any intent for the day protects the list regardless of its status.
    for status in ("BLOCKED_BEFORE_SEND", "FILLED", "REJECTED"):
        raw.execute("DELETE FROM dhan_desk_v2.order_intents")
        raw.execute("INSERT INTO dhan_desk_v2.order_intents VALUES (?,?,?)",
                    (DAY.isoformat(), "S000", status))
        assert PostgresLedger._has_order_activity(conn, DAY) is True, status

    # Intents from earlier days only protect when still active.
    for status in ACTIVE_ORDER_STATUSES:
        raw.execute("DELETE FROM dhan_desk_v2.order_intents")
        raw.execute("INSERT INTO dhan_desk_v2.order_intents VALUES (?,?,?)",
                    (other_day.isoformat(), "S000", status))
        assert PostgresLedger._has_order_activity(conn, DAY) is True, status

    for status in ("FILLED", "REJECTED", "CANCELLED", "EXIT_FAILED",
                   "BLOCKED_BEFORE_SEND", "PART_TRADED"):
        raw.execute("DELETE FROM dhan_desk_v2.order_intents")
        raw.execute("INSERT INTO dhan_desk_v2.order_intents VALUES (?,?,?)",
                    (other_day.isoformat(), "S000", status))
        assert PostgresLedger._has_order_activity(conn, DAY) is False, status
    raw.close()


# ---------------------------------------------------------------------------
# scheduled_reset_target calendar / phase behavior
# ---------------------------------------------------------------------------

def test_evening_targets_next_regular_session_skipping_weekend_and_holiday():
    # Friday 19:00 -> Monday.
    target = service.scheduled_reset_target(datetime(2026, 12, 18, 19, 0, tzinfo=IST))
    assert target == (NEXT_DAY,
                      datetime(2026, 12, 21, 7, 0, tzinfo=IST), "EVENING")
    # Thursday 24 Dec 19:00 -> Friday 25 Dec is a holiday, so Monday 28 Dec.
    target = service.scheduled_reset_target(datetime(2026, 12, 24, 19, 0, tzinfo=IST))
    assert target == (date(2026, 12, 28),
                      datetime(2026, 12, 28, 7, 0, tzinfo=IST), "EVENING")
    # Saturday 19:00 -> Monday.
    target = service.scheduled_reset_target(datetime(2026, 12, 19, 19, 0, tzinfo=IST))
    assert target == (NEXT_DAY,
                      datetime(2026, 12, 21, 7, 0, tzinfo=IST), "EVENING")
    # Timezone input is converted to IST before deciding the phase.
    target = service.scheduled_reset_target(
        datetime(2026, 12, 18, 13, 30, tzinfo=timezone.utc))
    assert target is not None and target[2] == "EVENING"
    assert service.scheduled_reset_target(
        datetime(2026, 12, 18, 18, 59, 59, tzinfo=IST)) is None


def test_morning_fallback_only_on_regular_weekdays_between_07_and_0915(monkeypatch):
    monkeypatch.delenv("NSE_HOLIDAYS", raising=False)
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 7, 0, tzinfo=IST)) == (
        DAY, datetime(2026, 12, 18, 7, 0, tzinfo=IST), "MORNING_FALLBACK")
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 9, 14, 59, tzinfo=IST)) == (
        DAY, datetime(2026, 12, 18, 7, 0, tzinfo=IST), "MORNING_FALLBACK")
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 6, 59, 59, tzinfo=IST)) is None
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 9, 15, tzinfo=IST)) is None
    # Weekend morning and exchange holiday morning never produce a reset.
    assert service.scheduled_reset_target(datetime(2026, 12, 19, 7, 30, tzinfo=IST)) is None
    assert service.scheduled_reset_target(datetime(2026, 12, 20, 8, 0, tzinfo=IST)) is None
    assert service.scheduled_reset_target(datetime(2026, 12, 25, 8, 0, tzinfo=IST)) is None


def test_nse_holidays_override_extends_session_calendar(monkeypatch):
    monkeypatch.setenv("NSE_HOLIDAYS", "2026-12-18")
    # Friday 18 Dec is now an exchange holiday.
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 8, 0, tzinfo=IST)) is None
    assert service.scheduled_reset_target(datetime(2026, 12, 18, 19, 0, tzinfo=IST)) == (
        NEXT_DAY, datetime(2026, 12, 21, 7, 0, tzinfo=IST), "EVENING")
    # Thursday evening skips the Friday holiday and weekend.
    assert service.scheduled_reset_target(datetime(2026, 12, 17, 19, 0, tzinfo=IST)) == (
        NEXT_DAY, datetime(2026, 12, 21, 7, 0, tzinfo=IST), "EVENING")


# ---------------------------------------------------------------------------
# app._process_scheduled_reset orchestration
# ---------------------------------------------------------------------------

class ScriptedResetLedger:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls: list[tuple[date, datetime]] = []

    def scheduled_reset_selection(self, day, reset_at):
        self.calls.append((day, reset_at))
        item = self.responses[0] if len(self.responses) == 1 else self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class ClearRecorder:
    def __init__(self, fail_times: int = 0):
        self.calls = 0
        self.fail_times = fail_times

    def clear_selection(self):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("feed clear failed token=clear-secret")


class ResetRecorder:
    def __init__(self, fail_times: int = 0):
        self.targets: list[date] = []
        self.fail_times = fail_times
        self.calls = 0

    def reset_session(self, target):
        self.calls += 1
        self.targets.append(target)
        if self.calls <= self.fail_times:
            raise RuntimeError("runtime reset failed token=reset-secret")


def _install_reset_components(monkeypatch, ledger, coordinator=None, runtime=None,
                              cleared=None):
    monkeypatch.setattr(service, "ledger", ledger)
    monkeypatch.setattr(service, "session_coordinator", coordinator)
    monkeypatch.setattr(service, "execution_runtime", runtime)
    target_set = cleared if cleared is not None else set()
    monkeypatch.setattr(service, "cleared_reset_targets", target_set)
    return target_set


def test_process_reset_no_ledger_or_no_target_is_noop(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    ledger = ScriptedResetLedger("RESET")
    _install_reset_components(monkeypatch, None)
    assert service._process_scheduled_reset(
        datetime(2026, 12, 18, 19, 0, tzinfo=IST), today=DAY) is None

    _install_reset_components(monkeypatch, ledger)
    assert service._process_scheduled_reset(
        datetime(2026, 12, 18, 12, 0, tzinfo=IST), today=DAY) is None
    assert ledger.calls == []
    assert caplog.records == []


def test_evening_reset_stores_marker_without_clearing_current_session(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    ledger = ScriptedResetLedger("RESET")
    coordinator = ClearRecorder()
    runtime = ResetRecorder()
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)
    result = service._process_scheduled_reset(
        datetime(2026, 12, 18, 19, 0, tzinfo=IST), today=DAY)
    assert result == "RESET"
    assert ledger.calls == [
        (NEXT_DAY, datetime(2026, 12, 21, 7, 0, tzinfo=IST))]
    assert coordinator.calls == 0
    assert runtime.calls == 0
    assert cleared == set()
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows and rows[-1]["final_outcome"] == "RESET"
    assert rows[-1]["ledger_outcome"] == "RESET"
    assert rows[-1]["phase"] == "EVENING"
    assert rows[-1]["target"] == "2026-12-21"


def test_morning_fallback_clears_runtime_and_feed_once_per_target(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(service, "current_day", lambda: NEXT_DAY)
    ledger = ScriptedResetLedger("RESET", "ALREADY_RESET")
    coordinator = ClearRecorder()
    runtime = ResetRecorder()
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)

    # Evening marker first (target != current day): nothing cleared yet.
    assert service._process_scheduled_reset(
        datetime(2026, 12, 18, 19, 0, tzinfo=IST), today=DAY) == "RESET"
    assert coordinator.calls == 0 and runtime.calls == 0

    # 07:00 fallback for the stored target clears both components once.
    first = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 30, tzinfo=IST), today=NEXT_DAY)
    assert first == "ALREADY_RESET"
    assert coordinator.calls == 1
    assert runtime.targets == [NEXT_DAY]
    assert cleared == {NEXT_DAY}
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "RESET_AND_CLEARED"
    assert rows[-1]["ledger_outcome"] == "ALREADY_RESET"
    assert rows[-1]["phase"] == "MORNING_FALLBACK"

    # Subsequent maintenance ticks are idempotent and never clear again.
    second = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 31, tzinfo=IST), today=NEXT_DAY)
    assert second == "ALREADY_RESET"
    assert coordinator.calls == 1 and runtime.calls == 1
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "ALREADY_CLEARED_IN_MEMORY"


def test_morning_first_reset_without_evening_marker_clears_and_marks(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(service, "current_day", lambda: NEXT_DAY)
    ledger = ScriptedResetLedger("RESET")
    coordinator = ClearRecorder()
    runtime = ResetRecorder()
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)
    result = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 5, tzinfo=IST), today=NEXT_DAY)
    assert result == "RESET"
    assert coordinator.calls == 1 and runtime.targets == [NEXT_DAY]
    assert cleared == {NEXT_DAY}
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "RESET_AND_CLEARED"
    assert rows[-1]["ledger_outcome"] == "RESET"


def test_newer_selection_outcome_is_never_cleared(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(service, "current_day", lambda: NEXT_DAY)
    ledger = ScriptedResetLedger("SKIPPED_NEWER_SELECTION")
    coordinator = ClearRecorder()
    runtime = ResetRecorder()
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)
    result = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 30, tzinfo=IST), today=NEXT_DAY)
    assert result == "SKIPPED_NEWER_SELECTION"
    assert coordinator.calls == 0 and runtime.calls == 0 and cleared == set()
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "SKIPPED_NEWER_SELECTION"
    assert rows[-1]["ledger_outcome"] == "SKIPPED_NEWER_SELECTION"


def test_reset_database_failure_returns_none_and_next_call_recovers(
        monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    ledger = ScriptedResetLedger(RuntimeError("db failed token=db-secret"), "RESET")
    coordinator = ClearRecorder()
    runtime = ResetRecorder()
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)

    assert service._process_scheduled_reset(
        datetime(2026, 12, 18, 19, 0, tzinfo=IST), today=DAY) is None
    assert coordinator.calls == 0 and runtime.calls == 0 and cleared == set()
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["error"] == "RuntimeError"
    assert rows[-1]["final_outcome"] == "RESET_FAILED_RETRY"
    assert rows[-1]["phase"] == "EVENING"
    assert_no_secret_in_logs(caplog, "db-secret", "db failed")

    assert service._process_scheduled_reset(
        datetime(2026, 12, 18, 19, 1, tzinfo=IST), today=DAY) == "RESET"
    assert len(ledger.calls) == 2


@pytest.mark.parametrize("fail_coordinator,fail_runtime", [
    (True, False), (False, True), (True, True),
])
def test_clear_failures_are_logged_and_retried_idempotently(
        monkeypatch, caplog, fail_coordinator, fail_runtime):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(service, "current_day", lambda: NEXT_DAY)
    ledger = ScriptedResetLedger("RESET", "ALREADY_RESET")
    coordinator = ClearRecorder(fail_times=1 if fail_coordinator else 0)
    runtime = ResetRecorder(fail_times=1 if fail_runtime else 0)
    cleared = _install_reset_components(monkeypatch, ledger, coordinator, runtime)

    first = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 15, tzinfo=IST), today=NEXT_DAY)
    assert first == "RESET"
    assert cleared == set(), "failed in-memory clear must be retried, not marked done"
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "RESET_CLEAR_FAILED_RETRY"
    failure_stages = {
        row["stage"] for row in structured_records(caplog)
        if row.get("final_outcome") == "CLEAR_FAILED"}
    expected_failure_stages = set()
    if fail_coordinator:
        expected_failure_stages.add("scheduled_reset_clear_feed")
    if fail_runtime:
        expected_failure_stages.add("scheduled_reset_clear_runtime")
    assert expected_failure_stages <= failure_stages
    assert_no_secret_in_logs(caplog, "clear-secret", "reset-secret")

    second = service._process_scheduled_reset(
        datetime(2026, 12, 21, 7, 16, tzinfo=IST), today=NEXT_DAY)
    assert second == "ALREADY_RESET"
    assert cleared == {NEXT_DAY}
    rows = stage_rows(caplog, "scheduled_reset")
    assert rows[-1]["final_outcome"] == "RESET_AND_CLEARED"
    assert coordinator.calls == 2
    assert runtime.calls == 2 and runtime.targets == [NEXT_DAY, NEXT_DAY]


# ---------------------------------------------------------------------------
# runtime.reset_session protects positions and newer sessions
# ---------------------------------------------------------------------------

def _ready() -> dict[str, bool]:
    return {key: True for key in (
        "dhan_authenticated", "ledger_healthy", "mapping_fresh",
        "opening_candle_complete", "market_feed_fresh", "market_window",
        "live_switch")}


class RuntimeStore:
    def __init__(self, positions=None):
        self.positions = list(positions or [])
        self.intents: dict[str, dict] = {}
        self.lock = threading.RLock()

    def reserve_intent(self, record):
        with self.lock:
            if record["intent_id"] in self.intents:
                return False
            self.intents[record["intent_id"]] = {**record, "status": "RESERVED"}
            return True

    def update_intent(self, intent_id, status, detail):
        with self.lock:
            self.intents[intent_id].update(status=status, **detail)

    def open_positions(self, _day):
        with self.lock:
            return list(self.positions)

    def confirm_position(self, intent_id, position):
        with self.lock:
            self.positions.append(position)


class RuntimeBroker:
    def __init__(self):
        self.calls: list[dict] = []

    def market_order(self, **payload):
        self.calls.append(dict(payload))
        return {"orderId": f"order-{len(self.calls)}"}


def _runtime_for(store, broker, clock=lambda: NOW):
    return DhanExecutionRuntime(
        broker=broker, store=store, readiness=_ready,
        settings=lambda: DeskSettings(quantity=1), clock=clock)


def test_runtime_reset_preserves_open_positions_and_their_exits(caplog):
    caplog.set_level(logging.INFO)
    symbols = ["S000", "S001", "S002"]
    mapping = {symbol: {"security_id": str(1000 + index)}
               for index, symbol in enumerate(symbols)}
    signals = [{"symbol": symbol, "direction": "LONG"} for symbol in symbols]
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    position = Position("pos-1", DAY, "S001", "1001", "LONG", 1,
                        Decimal("100"), Decimal("101"), Decimal("99"), Decimal("99"))
    store = RuntimeStore([position])
    broker = RuntimeBroker()
    runtime = _runtime_for(store, broker)
    runtime.load_session(DAY, signals, mapping, ranges)
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("1000", Decimal("100"), stamp, 1, stamp))
    runtime.on_tick(Tick("1001", Decimal("105"), stamp, 1, stamp))
    assert runtime._previous and runtime._last_tick_meta
    assert broker.calls == []

    runtime.reset_session(DAY)

    assert runtime._positions == {"S001": position}
    assert runtime._mappings == {"S001": mapping["S001"]}
    assert runtime._mapping_by_id == {"1001": "S001"}
    assert runtime._signals == {}
    assert runtime._ranges == {}
    assert runtime._previous == {}
    assert runtime._last_tick_meta == {}
    assert runtime._session_date == DAY
    rows = stage_rows(caplog, "session_reset")
    assert rows and rows[-1]["final_outcome"] == "RESET_WITH_PROTECTED_POSITIONS"
    assert rows[-1]["protected_positions"] == 1

    # New entries are impossible after reset, but the protected stop still exits.
    runtime.on_tick(Tick("1000", Decimal("100"), stamp, 1, stamp))
    runtime.on_tick(Tick("1000", Decimal("102"), stamp, 1, stamp))
    assert broker.calls == []

    result = runtime.on_tick(Tick("1001", Decimal("98"), stamp, 1, stamp))
    assert result and result[0]["status"] == "ACKNOWLEDGED"
    assert result[0]["reason"] == "STOP_LOSS"
    assert len(broker.calls) == 1
    call = broker.calls[0]
    assert call["security_id"] == "1001"
    assert call["direction"] == "SHORT"
    assert call["quantity"] == 1
    assert len(store.intents) == 1
    intent = next(iter(store.intents.values()))
    assert intent["intent_type"] == "EXIT" and intent["position_id"] == "pos-1"


def test_runtime_reset_without_positions_clears_all_session_state(caplog):
    caplog.set_level(logging.INFO)
    symbols = ["S000", "S001"]
    mapping = {symbol: {"security_id": str(1000 + index)}
               for index, symbol in enumerate(symbols)}
    signals = [{"symbol": symbol, "direction": "LONG"} for symbol in symbols]
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    store = RuntimeStore()
    broker = RuntimeBroker()
    runtime = _runtime_for(store, broker)
    runtime.load_session(DAY, signals, mapping, ranges)
    stamp = NOW.astimezone(timezone.utc)
    runtime.on_tick(Tick("1000", Decimal("100"), stamp, 1, stamp))

    runtime.reset_session(DAY)

    assert runtime._positions == {}
    assert runtime._mappings == {}
    assert runtime._mapping_by_id == {}
    assert runtime._signals == {}
    assert runtime._ranges == {}
    assert runtime._previous == {}
    assert runtime._last_tick_meta == {}
    assert runtime._session_date == DAY
    rows = stage_rows(caplog, "session_reset")
    assert rows and rows[-1]["final_outcome"] == "RESET"
    assert rows[-1]["protected_positions"] == 0

    runtime.on_tick(Tick("1000", Decimal("100"), stamp, 1, stamp))
    runtime.on_tick(Tick("1000", Decimal("102"), stamp, 1, stamp))
    assert broker.calls == []


def test_old_reset_does_not_clear_newer_in_memory_session(caplog):
    caplog.set_level(logging.INFO)
    symbols = ["S010", "S011"]
    mapping = {symbol: {"security_id": str(2000 + index)}
               for index, symbol in enumerate(symbols)}
    signals = [{"symbol": symbol, "direction": "SHORT"} for symbol in symbols]
    ranges = {symbol: {"high": "101", "low": "99"} for symbol in symbols}
    store = RuntimeStore()
    runtime = _runtime_for(store, RuntimeBroker())
    runtime.load_session(NEXT_DAY, signals, mapping, ranges)

    runtime.reset_session(DAY)

    assert runtime._session_date == NEXT_DAY
    assert runtime._mappings == mapping
    assert runtime._signals == {row["symbol"]: row for row in signals}
    assert runtime._ranges == ranges
    rows = stage_rows(caplog, "session_reset")
    assert rows and rows[-1]["final_outcome"] == "SKIPPED_NEWER_SESSION"
    assert runtime._mappings and runtime._signals and runtime._ranges


# ---------------------------------------------------------------------------
# coordinator / feed reset and malformed tick isolation
# ---------------------------------------------------------------------------

class RecordingFeed:
    instances: list["RecordingFeed"] = []

    def __init__(self, client_id, token_provider, on_tick, on_state):
        self.client_id = client_id
        self.token_provider = token_provider
        self.on_tick = on_tick
        self.on_state = on_state
        self.configured: list[list[str]] = []
        self.clear_calls = 0
        self.stop_calls = 0
        RecordingFeed.instances.append(self)

    def configure(self, security_ids):
        self.configured.append(list(security_ids))

    def clear(self):
        self.clear_calls += 1

    def stop(self):
        self.stop_calls += 1


class QuietLedger:
    def opening_ranges(self, _day):
        return {}

    def save_opening_range(self, *args):
        pass


class QuietApi:
    client_id = "fixture-client"

    def feed_token(self):
        return "fixture-token"

    def opening_candle(self, *_args):
        raise AssertionError("opening candle must not be fetches at 08:30")


def test_clear_selection_resets_feed_counters_and_stops_old_workers(caplog):
    caplog.set_level(logging.INFO)
    RecordingFeed.instances.clear()
    clock_time = datetime(2026, 12, 18, 8, 30, tzinfo=IST)
    received: list[Tick] = []
    coordinator = DhanSessionCoordinator(
        api=QuietApi(), ledger=QuietLedger(), clock=lambda: clock_time,
        feed_factory=RecordingFeed, on_tick_callback=received.append)
    feed = coordinator.feed
    symbols = ["S000", "S001", "S002"]
    mapping = {symbol: {"security_id": str(1000 + index)}
               for index, symbol in enumerate(symbols)}
    selection = [{"symbol": symbol, "direction": "LONG"} for symbol in symbols]
    try:
        coordinator.configure(DAY, selection, mapping)
        assert feed.configured == [["1000", "1001", "1002"]]
        old_thread = coordinator._candle_thread
        old_pool = coordinator._candle_pool
        assert old_thread is not None and old_thread.is_alive()

        exchange_time = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
        old_tick = Tick("1000", 100.5, exchange_time, 1, clock_time)
        coordinator.on_tick(old_tick)
        assert received == [old_tick]
        coordinator.feed_state = "CONNECTED"
        coordinator._last_tick_at = exchange_time.astimezone(timezone.utc)
        coordinator.stale_ticks = 4
        coordinator.callback_errors = 2

        coordinator.clear_selection()

        assert feed.clear_calls == 1 and feed.stop_calls == 0
        assert coordinator.feed_state == "WAITING_FOR_MAPPING"
        assert coordinator._session_date is None
        assert coordinator._selection == []
        assert coordinator._mapping == {}
        assert coordinator._mapping_by_id == {}
        assert coordinator._last_tick_at is None
        assert coordinator.stale_ticks == 0
        assert coordinator.callback_errors == 0
        assert coordinator._candle_thread is None
        assert not old_thread.is_alive()
        assert coordinator._candle_pool is not old_pool
        with pytest.raises(RuntimeError):
            old_pool.submit(lambda: None)
        snapshot = coordinator.snapshot()
        assert snapshot["state"] == "WAITING_FOR_MAPPING"
        assert snapshot["subscribed_symbols"] == 0
        assert snapshot["last_tick"] is None

        # A tick already queued for the old subscription is rejected.
        coordinator.on_tick(old_tick)
        assert received == [old_tick]

        # A new selection starts a fresh subscription with the new IDs only.
        new_symbols = ["S010", "S011"]
        new_mapping = {symbol: {"security_id": str(2000 + index)}
                       for index, symbol in enumerate(new_symbols)}
        coordinator.configure(
            DAY, [{"symbol": symbol, "direction": "SHORT"} for symbol in new_symbols],
            new_mapping)
        assert feed.configured[-1] == ["2000", "2001"]
        assert coordinator._mapping == new_mapping
        assert coordinator._mapping_by_id == {"2000": "S010", "2001": "S011"}
        new_tick = Tick("2000", 101.0, exchange_time, 2, clock_time)
        coordinator.on_tick(new_tick)
        assert received[-1] is new_tick
        coordinator.on_tick(old_tick)
        assert received.count(old_tick) == 1
    finally:
        coordinator.stop()


def test_coordinator_malformed_timestamps_stale_and_callback_are_isolated(caplog):
    caplog.set_level(logging.INFO)
    clock_now = datetime(2026, 12, 18, 9, 20, tzinfo=IST)
    received: list[Tick] = []

    def callback(tick):
        if tick.price == 123.0:
            raise RuntimeError("callback failed token=callback-secret")
        received.append(tick)

    coordinator = DhanSessionCoordinator(
        api=QuietApi(), ledger=QuietLedger(), feed_factory=RecordingFeed,
        clock=lambda: clock_now, on_tick_callback=callback)
    coordinator._session_date = DAY
    coordinator._mapping = {"ABC": {"security_id": "12345"}}
    coordinator._accept_ticks = True
    exchange_time = datetime(2026, 12, 18, 9, 20, tzinfo=IST)

    # Malformed exchange_time is rejected without raising.
    assert coordinator.on_tick(Tick("12345", 100.0, "not-a-datetime", 1, clock_now)) is None
    # Malformed received_at is rejected after symbol resolution.
    assert coordinator.on_tick(Tick("12345", 100.0, exchange_time, 1, "not-a-datetime")) is None
    assert received == []
    validate_rows = stage_rows(caplog, "tick_validate")
    assert len(validate_rows) == 2
    assert all(row["final_outcome"] == "IGNORED_INVALID_TIMESTAMP" for row in validate_rows)
    assert validate_rows[1]["symbol"] == "ABC"
    assert validate_rows[1]["error"] == "TypeError"

    # Stale and far-future ticks are counted and isolated.
    stale_received = clock_now - timedelta(seconds=120)
    assert coordinator.on_tick(Tick("12345", 100.0, exchange_time, 1, stale_received)) is None
    future_received = clock_now + timedelta(seconds=10)
    assert coordinator.on_tick(Tick("12345", 100.0, exchange_time, 1, future_received)) is None
    assert coordinator.stale_ticks == 2
    stale_rows = stage_rows(caplog, "tick_stale")
    assert len(stale_rows) == 2
    assert all(row["final_outcome"] == "IGNORED_STALE" for row in stale_rows)

    # A callback exception is isolated and later ticks still flow.
    valid = Tick("12345", 100.0, exchange_time, 1, clock_now)
    coordinator.on_tick(valid)
    bad_callback = Tick("12345", 123.0, exchange_time, 1, clock_now)
    coordinator.on_tick(bad_callback)
    later = Tick("12345", 101.0, exchange_time, 1, clock_now)
    coordinator.on_tick(later)
    assert received == [valid, later]
    assert coordinator.callback_errors == 1
    callback_rows = stage_rows(caplog, "tick_callback")
    assert len(callback_rows) == 1
    assert callback_rows[0]["symbol"] == "ABC"
    assert callback_rows[0]["error"] == "RuntimeError"
    assert callback_rows[0]["final_outcome"] == "CALLBACK_ISOLATED"
    assert_no_secret_in_logs(caplog, "callback-secret")
    coordinator.stop()
