from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import pytest

from scripts.database import alphadb_mirror_maintenance as maintenance
from scripts.database import alphadb_nas_mirror as mirror


def test_due_rules_and_catchup(tmp_path):
    now = datetime(2026, 12, 27, 20, tzinfo=timezone.utc)
    for kind in ("daily", "weekly", "monthly"):
        assert maintenance.due(tmp_path, kind, now, "a")
        mirror.publish_file(
            tmp_path / (kind + ".json"),
            dict(status="verified", ended=now.isoformat(), generation="a", path=str(tmp_path)),
        )
    assert not maintenance.due(tmp_path, "daily", now, "a")
    assert maintenance.due(tmp_path, "daily", now, "b")
    assert maintenance.due(tmp_path, "daily", now + timedelta(days=1), "a")
    assert not maintenance.due(tmp_path, "weekly", now + timedelta(days=6))
    assert maintenance.due(tmp_path, "weekly", now + timedelta(days=7))
    assert maintenance.due(tmp_path, "monthly", now)
    (tmp_path / "dump").mkdir()
    (tmp_path / "dump" / "toc.dat").touch()
    (tmp_path / "verified.json").touch()
    assert not maintenance.due(tmp_path, "monthly", now)
    assert maintenance.due(tmp_path, "monthly", now + timedelta(days=7))


def test_daily_task_only_uses_enrolled_writer(tmp_path, monkeypatch):
    from alphahome.gui.services import daily_update_service as gui

    monkeypatch.setattr(gui, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(gui.Path, "home", lambda: tmp_path)
    monkeypatch.setenv("SystemRoot", "C:\\Windows")
    monkeypatch.setattr(gui.subprocess, "CREATE_NO_WINDOW", 0, raising=False)
    attempts = []
    monkeypatch.setattr(gui.subprocess, "run", lambda cmd, **kw: attempts.append(cmd))
    url = "postgresql://user:secret@127.0.0.1:5432/mirror_source"
    assert not gui._request_nas_sync(url)
    path = tmp_path / ".alphahome" / "nas_mirror.json"
    path.parent.mkdir()
    path.write_text(
        json.dumps(dict(source=dict(host="localhost", port=5432, database="mirror_source")))
    )
    for bad in (None, url + "2", url.replace("5432", "5555"), url.replace("127.0.0.1", "other")):
        assert not gui._request_nas_sync(bad)
    assert gui._request_nas_sync(url)
    assert len(attempts) == 1 and attempts[0][1:] == ["/Run", "/TN", "AlphaHome-NAS-Mirror"]
    assert "secret" not in str(attempts)

    def unavailable(*args, **kwargs):
        raise OSError()

    monkeypatch.setattr(gui.subprocess, "run", unavailable)
    assert not gui._request_nas_sync(url)


def test_failed_maintenance_cannot_advance_watermark(tmp_path, monkeypatch):
    monkeypatch.setattr(mirror, "inspect", lambda *args, **kwargs: dict(status="difference"))
    with pytest.raises(mirror.Blocked):
        maintenance.check({"spool": str(tmp_path)}, "weekly")
    assert not (tmp_path / "weekly.json").exists()


def test_cli_records_failure_with_no_driver_details(tmp_path, monkeypatch):
    monkeypatch.setattr(mirror, "PROFILE", tmp_path / "profile.json")
    mirror.publish_file(mirror.PROFILE, dict(spool=str(tmp_path)))
    monkeypatch.setattr(mirror.sys, "argv", ["mirror", "scheduled"])

    def disconnect(*args, **kwargs):
        raise mirror.psycopg2.OperationalError("secret")

    monkeypatch.setattr(maintenance, "scheduled", disconnect)
    assert mirror.main() == 3
    assert mirror.read(tmp_path / "alert.json")["active"]
    assert "secret" not in (tmp_path / "history.jsonl").read_text()
    monkeypatch.setattr(maintenance, "scheduled", lambda p: dict(status="current"))
    assert mirror.main() == 0
    assert not mirror.read(tmp_path / "alert.json")["active"]


def test_scheduled_rechecks_once_owner_finishes(tmp_path, monkeypatch):
    events = []

    def sync(profile):
        events.append("sync")
        if len(events) == 1:
            raise mirror.MirrorBusy("another mirror run is active")
        return dict(status="current", generation="b")

    monkeypatch.setattr(mirror, "sync", sync)
    monkeypatch.setattr(maintenance.time, "sleep", events.append)
    monkeypatch.setattr(maintenance, "due", lambda *a: False)
    result = maintenance.scheduled(dict(spool=str(tmp_path)))
    assert events == ["sync", 30, "sync"]
    assert result["generation"] == "b" and result["lock_retries"] == 1


@pytest.mark.parametrize("exception,waits", [(mirror.Blocked, 0), (mirror.MirrorBusy, 120)])
def test_scheduled_lock_wait_is_bounded_and_other_blocks_propagate(tmp_path, monkeypatch, exception, waits):
    delayed = []

    def blocked(profile):
        raise exception("blocked")

    monkeypatch.setattr(mirror, "sync", blocked)
    monkeypatch.setattr(maintenance.time, "sleep", delayed.append)
    with pytest.raises(exception):
        maintenance.scheduled(dict(spool=str(tmp_path)))
    assert delayed == [30] * waits


def test_new_journal_accepts_published_deletes():
    statements = []
    mirror.delta.install_source(SimpleNamespace(execute=statements.append), {})
    assert "ALTER TABLE ah_mirror.dirty REPLICA IDENTITY FULL" in statements[0]
