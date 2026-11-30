from datetime import date
from pathlib import Path

import pytest

from alphahome.curation import etf_usable_pool_monthly as monthly
from alphahome.curation.offfund import maintenance as off
from alphahome.gui.services import daily_update_service as gui


def test_offfund_wrong_plan_rejected_before_database(monkeypatch):
    monkeypatch.setattr(off.psycopg2, "connect", lambda *_: pytest.fail("must not connect"))
    with pytest.raises(ValueError, match="plan_hash_mismatch"):
        off.execute_plan("test", {"payload": {}, "plan_hash": "wrong"}, expected_plan_hash="wrong")


@pytest.mark.parametrize("hole", [False, True])
def test_monthly_recovers_tail_but_requires_repair_for_baseline_hole(monkeypatch, hole):
    existing = monthly.month_range(monthly.START_MONTH, date(2026, 8, 1))
    if hole:
        existing.remove(date(2025, 2, 1))
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, *args): pass
        def fetchall(self): return [(m,) for m in existing]
    class Conn:
        def set_session(self, **kwargs): pass
        def cursor(self): return Cursor()
        def close(self): pass
    monkeypatch.setattr(monthly.psycopg2, "connect", lambda *_: Conn())
    monkeypatch.setattr(monthly, "schema_plan", lambda *_: {"missing_objects": []})
    monkeypatch.setattr(monthly, "_sessions", lambda *_: [])
    monkeypatch.setattr(monthly, "schedule", lambda *_: {"decision_cutoff": "2026-11-02T09:00:00+08:00"})
    result = monthly.preview_monthly("test", run_date=date(2026, 11, 5))
    assert result["status"] == ("backfill_required" if hole else "ready")
    if not hole:
        assert result["missing_months"] == ["2026-09-01", "2026-10-01"]


@pytest.mark.asyncio
async def test_stale_nav_preview_waits_for_collection_instead_of_permanent_skip(monkeypatch):
    monkeypatch.setattr(gui, "_database_url", lambda *_: "test")
    def stale(*args, **kwargs):
        raise RuntimeError("offfund_nav_not_ready:2026-11-02:2026-11-04")
    monkeypatch.setattr(off, "preview", stale)
    group = await gui._build_offfund_group(None, date(2026, 11, 5), order=8)
    assert group["status"] == "ready"
    assert group["depends_on"] == ["collection"]


@pytest.mark.asyncio
async def test_daily_plan_retries_pending_monitor_for_committed_snapshot(monkeypatch):
    monkeypatch.setattr(gui, "_database_url", lambda *_: "test")
    monkeypatch.setattr(off, "preview", lambda *args, **kwargs: {
        "status": "monitor_pending", "payload": {"cutoff": "2026-11-04"},
    })
    group = await gui._build_offfund_group(None, date(2026, 11, 5), order=8)
    assert group["status"] == "ready"
    assert group["task_names"] == [off.TASK_NAME]
    assert "补跑" in group["action"]


def test_migrated_modules_are_package_owned_and_require_explicit_dates():
    root = Path(off.__file__).parent
    for name in off.STAGES:
        source = (root / (name + ".py")).read_text(encoding="utf-8")
        assert "8-InvestLab" not in source
        assert "from shared." not in source
        assert "        execute_schema_sql(conn," not in source
    for filename, variable in (("build_offfund_r2_outputs.py", "OFFFUND_RETURN_END"),
                               ("build_offfund_r3_r5_outputs.py", "OFFFUND_SCORE_END")):
        assert f'os.environ["{variable}"]' in (root / filename).read_text(encoding="utf-8")


def test_monthly_acquires_session_lock_before_repeatable_read(monkeypatch):
    calls = []
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, sql, *args): calls.append(sql)
    class Conn:
        def cursor(self, *args, **kwargs): return Cursor()
        def rollback(self): calls.append("ROLLBACK")
    plan = monthly.MonthlyPlan({"executable": True}, [])
    monkeypatch.setattr(monthly, "schema_plan", lambda *_: {"missing_objects": ["test"]})
    with pytest.raises(monthly.MonthlyPoolError, match="migration_required"):
        monthly.execute_monthly_plan(Conn(), plan, expected_plan_hash=plan.plan_hash)
    lock = next(i for i, sql in enumerate(calls) if "pg_advisory_lock(" in sql)
    snapshot = next(i for i, sql in enumerate(calls) if "REPEATABLE READ" in sql)
    assert lock < calls.index("ROLLBACK") < snapshot
    assert any("pg_advisory_unlock(" in sql for sql in calls)


def test_group_correlation_optimization_preserves_missing_value_semantics(monkeypatch):
    import importlib
    import numpy as np
    import pandas as pd
    monkeypatch.setenv("ALPHADB_URL", "postgresql://test")
    monkeypatch.setenv("OFFFUND_RETURN_END", "2026-11-04")
    engine = importlib.import_module("alphahome.curation.offfund.build_offfund_r2_outputs")
    values = pd.DataFrame({"a": [1., 2., 3., np.nan], "b": [2., 1., 5., 4.],
                           "constant": [2., 2., 2., 2.], "missing": [np.nan] * 4})
    expected = pd.Series({c: engine.average_corr_to_group(values, c) for c in values})
    pd.testing.assert_series_equal(engine.average_group_correlations(values), expected)
    assert engine.average_group_correlations(values[["a"]]).isna().all()


def test_offfund_count_mismatch_rolls_back_entire_publication(monkeypatch, tmp_path):
    import importlib
    from types import SimpleNamespace
    monkeypatch.setenv("ALPHADB_URL", "postgresql://test")
    loader = importlib.import_module("alphahome.curation.offfund.load_standard_snapshots_to_db")
    config = {**loader.CONFIG, "tables": loader.CONFIG["tables"][:2]}
    monkeypatch.setattr(loader, "CONFIG", config)
    monkeypatch.setattr(loader, "parse_args", lambda: SimpleNamespace(tables=None, snapshot_id=None, update_cycle="daily"))
    monkeypatch.setattr(loader, "resolve_paths", lambda *_: (tmp_path, tmp_path / "snapshots"))
    monkeypatch.setattr(loader, "load_pipeline_manifest", lambda *_: {"run_label": "unit"})
    monkeypatch.setattr(loader, "load_json", lambda *_: {
        "snapshot_id": "unit", "tables": [{"table": t["table"], "row_count": 5} for t in config["tables"]]})
    monkeypatch.setattr(loader, "ensure_exists", lambda *_: None)
    monkeypatch.setattr(loader, "upsert_pipeline_run", lambda **_: None)
    monkeypatch.setattr(loader, "upsert_load_audit", lambda **_: None)
    states = []
    monkeypatch.setattr(loader, "upsert_snapshot_batch", lambda **kw: states.append(kw["load_status"]))
    counts = iter([5, 4])
    monkeypatch.setattr(loader, "load_one_table", lambda *_: next(counts))
    class Connection:
        rolled_back = False
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def rollback(self): self.rolled_back = True
        def commit(self): pytest.fail("must not commit a partial snapshot")
    conn = Connection()
    monkeypatch.setattr(loader.psycopg2, "connect", lambda *_: conn)
    with pytest.raises(ValueError, match="row count mismatch"):
        loader.main()
    assert conn.rolled_back
    assert states == ["loading"]


def test_monitor_handles_added_removed_and_status_changes(monkeypatch):
    import importlib
    import pandas as pd
    monkeypatch.setenv("ALPHADB_URL", "postgresql://test")
    monitor = importlib.import_module("alphahome.curation.offfund.run_monitor")
    columns = ["pool_name", "recommended_share_code", "recommended_share_name",
               "member_status", "master_fund_code", "master_fund_name"]
    previous = pd.DataFrame([['pool', 'a', 'A', 'primary', 'a', 'A'],
                             ['pool', 'b', 'B', 'primary', 'b', 'B']], columns=columns)
    current = pd.DataFrame([['pool', 'a', 'A', 'backup', 'a', 'A'],
                            ['pool', 'c', 'C', 'primary', 'c', 'C']], columns=columns)
    result = monitor.build_pool_changes(current, previous)
    assert dict(zip(result.recommended_share_code, result.change_type)) == {
        'a': 'status_changed', 'b': 'removed', 'c': 'added'}
