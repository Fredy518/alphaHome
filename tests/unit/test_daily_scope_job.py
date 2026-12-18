from datetime import datetime, date
from decimal import Decimal

from scripts.maintenance.daily_scope_job import closed_date, CN
from scripts.maintenance.reconcile_block_scope import matched


def test_early_logon_uses_previous_close():
    assert closed_date(datetime(2027, 1, 1, 7, tzinfo=CN)) == date(2026, 12, 31)
    assert closed_date(datetime(2026, 12, 17, 23, 30, tzinfo=CN)) == date(2026, 12, 17)


def test_same_broker_prints_must_not_collapse():
    trade = dict(buyer="A", seller="B", vol="10", price="9.24")
    prints = [trade, trade]
    assert matched(prints, 200000, 1848000) == (200000, 1848000)
    assert not matched([trade], 200000, 1848000)
    assert matched(prints, -200000, -1848000)
    assert not matched(prints, -200000, 1848000)
    assert not matched(prints, 200000, Decimal("1848001.01"))
    assert not matched([], 0, 0)


def test_precision_for_small_block():
    assert matched([dict(vol="0.0001", price="3.01")], 1, Decimal("3.01")) == (
        1,
        Decimal("3.01"),
    )


def test_calendar_gap_stops_before_collecting():
    from unittest.mock import Mock
    import pytest
    from scripts.maintenance.daily_scope_job import pending

    q = Mock()
    q.fetchone.return_value = (15,)
    with pytest.raises(ValueError, match="Incomplete SSE calendar"):
        pending(q, date(2026, 12, 16))


def test_collection_failure_still_triggers_quality(tmp_path, monkeypatch):
    import json
    from unittest.mock import MagicMock
    from scripts.maintenance import daily_scope_job as job

    monkeypatch.setattr(job, "OUT", tmp_path)
    monkeypatch.setattr(job, "closed_date", lambda now: date(2026, 12, 17))
    monkeypatch.setattr(job, "get_database_url", lambda: "")
    monkeypatch.setattr(job.psycopg2, "connect", MagicMock())
    monkeypatch.setattr(job, "pending", lambda q, end: [(end, 5000, 0)])
    monkeypatch.setattr(job.sys, "argv", ["daily_scope_job", "--apply"])
    calls = []

    def invoke(module, args, log):
        calls.append(module)
        return 1 if module == "collect_daily_scope" else 0

    monkeypatch.setattr(job, "invoke", invoke)
    assert job.main() == 1
    assert calls == ["collect_daily_scope", "alpha_quality", "verify_statement_features"]
    receipt = json.loads((tmp_path / "latest.json").read_text(encoding="utf8"))
    assert receipt["status"] == "failed"
    assert receipt["days"][0]["code"] == 1
