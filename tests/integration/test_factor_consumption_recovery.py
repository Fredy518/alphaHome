from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest
import psycopg2

from alphahome.common.db_manager import DBManager
from alphahome.common.run_models import RunRequest, RunUnit, RunPlan, fingerprint, target_fingerprint
from alphahome.factors.coordinator import FactorCoordinator
from alphahome.factors.consumption_recovery import FactorConsumptionRecovery
from alphahome.factors.date_policy import FactorDatePolicy
from alphahome.factors.governance import FactorGovernanceStore
from alphahome.factors.persistence import P_FACTOR_COLUMNS, factor_frame_checksum

pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


def test_reconciliation_checks_live_output_and_preserves_execution(isolated_database_url, monkeypatch):
    import alphahome.factors.consumption_recovery as recovery_module

    validate = recovery_module.validate_replay_evidence

    def validate_with_writer_exclusion(*args, **kwargs):
        with psycopg2.connect(isolated_database_url) as other:
            with other.cursor() as cursor:
                cursor.execute("SELECT pg_try_advisory_xact_lock_shared(hashtext(%s),hashtext(%s))",
                               ("alphahome.factors", "snapshots"))
                assert cursor.fetchone()[0] is False
        return validate(*args, **kwargs)

    monkeypatch.setattr(recovery_module, "validate_replay_evidence", validate_with_writer_exclusion)
    db = DBManager(isolated_database_url, mode="sync")
    if db.fetch_val_sync("SELECT to_regnamespace('factors') IS NOT NULL"):
        db.close_sync()
        pytest.skip("requires an unused factors schema")
    try:
        store = FactorGovernanceStore(db)
        store.ensure_schema()
        definitions = []
        for name in P_FACTOR_COLUMNS:
            kind = "date" if name in {"calc_date", "ann_date", "source_available_date", "end_date"} else "text"
            if name == "p_score": kind = "numeric(20,6)"
            if name == "p_rank": kind = "integer"
            definitions.append(f'"{name}" {kind}')
        db.execute_sync("CREATE TABLE factors.p_factor (" + ",".join(definitions) + ")")
        target = target_fingerprint(isolated_database_url)
        cutoff = date(2026, 10, 16)
        dates = FactorDatePolicy.fridays(cutoff - timedelta(days=730), cutoff)
        source = "pit.pit_financial_indicators"
        contracts = {"factor_p": SimpleNamespace(formula_version="v2.0", source_tables=(source,))}
        monkeypatch.setattr(FactorCoordinator, "contracts", staticmethod(lambda: contracts))
        plan = RunPlan.build(RunRequest("factors", ("factor_p",), "manual", target,
                            dates[0], cutoff, as_of_date=date(2026, 10, 21)),
                            [RunUnit("factor_p", tuple(dates))], cutoff, schema={}, sources={}, config={})
        watermarks = {source: "2026-10-22T16:00:00+08:00"}
        snapshot = {"consistent": True, "xmin": 100, "watermarks": watermarks,
                    "boundary": {"isolation": "repeatable_read", "target_fingerprint": target,
                                 "snapshot_xmin": 100, "watermark_fingerprint": fingerprint(watermarks)}}
        run_id = store.start_run(["factor_p"], "manual", cutoff, formula_versions={"factor_p": "v2.0"},
                                 details={"plan": {"immutable_plan": plan.to_dict()}})
        connection = db._get_sync_connection()
        with connection.cursor() as cursor:
            for day in dates:
                cursor.execute("INSERT INTO factors.p_factor(ts_code,calc_date,p_score,p_rank) VALUES ('A',%s,50,1)", (day,))
                row = {name: None for name in P_FACTOR_COLUMNS}
                row.update(ts_code="A", calc_date=day, p_score=50, p_rank=1)
                checksum = factor_frame_checksum(pd.DataFrame([row]), P_FACTOR_COLUMNS)
                FactorGovernanceStore.record_date_cursor(cursor, run_id, "factor_p", day, "success",
                    input_count=1, output_count=1, output_checksum=checksum, is_current=True,
                    details={"checksum_contract": "postgres_numeric_v1", "formula_version": "v2.0", "source_snapshot": snapshot})
        connection.commit()
        task = {"status": "success", "source_snapshot": snapshot,
                "dates": {day.isoformat(): {"status": "success"} for day in dates}}
        store.finish_run(run_id, "success", details={"details": {"tasks": {"factor_p": task}}})
        before = db.fetch_one_sync("SELECT status,finished_at,details_json FROM factors.factor_run WHERE run_id=%s", (str(run_id),))
        recovery = FactorConsumptionRecovery(db)
        preview = recovery.reconcile(run_id, expected_plan_hash=plan.plan_hash)
        db.execute_sync("UPDATE factors.p_factor SET p_score=51 WHERE calc_date=%s", (dates[0],))
        with pytest.raises(ValueError, match="transactional receipt"):
            recovery.reconcile(run_id, expected_plan_hash=plan.plan_hash, expected_evidence_hash=preview["evidence_hash"])
        assert db.fetch_val_sync("SELECT source_watermarks FROM factors.factor_run WHERE run_id=%s", (str(run_id),)) == {}
        db.execute_sync("UPDATE factors.p_factor SET p_score=50 WHERE calc_date=%s", (dates[0],))
        result = recovery.reconcile(run_id, expected_plan_hash=plan.plan_hash, expected_evidence_hash=preview["evidence_hash"])
        assert result["status"] == "applied"
        after = db.fetch_one_sync("SELECT status,finished_at,details_json,source_watermarks FROM factors.factor_run WHERE run_id=%s", (str(run_id),))
        assert (after["status"], after["finished_at"]) == (before["status"], before["finished_at"])
        assert after["details_json"]["plan"] == before["details_json"]["plan"]
        assert after["details_json"]["details"] == before["details_json"]["details"]
        assert after["source_watermarks"]["factor_p"]["_snapshot_xmin"] == 100
        assert not db.fetch_val_sync("SELECT to_regnamespace('pit') IS NOT NULL")
        db.execute_sync("CREATE SCHEMA pit; CREATE TABLE pit.pit_financial_indicators(ann_date date,updated_at timestamptz)")
        try:
            db.execute_sync("UPDATE factors.factor_run SET status='cancelled' WHERE run_id=%s", (str(run_id),))
            preview = recovery.reconcile_window([str(run_id)], cutoff=cutoff)
            result = recovery.reconcile_window([str(run_id)], cutoff=cutoff, expected_evidence_hash=preview['evidence_hash'])
            assert result['status'] == 'applied'
            assert result['reconciliation_run_id'] != str(run_id)
            assert db.fetch_val_sync("SELECT status FROM factors.factor_run WHERE run_id=%s", (str(run_id),)) == 'cancelled'
            assert db.fetch_val_sync("SELECT run_mode FROM factors.factor_run WHERE run_id=%s", (result['reconciliation_run_id'],)) == 'consumption_reconciliation'
            assert db.fetch_val_sync("SELECT COUNT(*) FROM factors.factor_run_date WHERE run_id=%s AND is_current", (str(run_id),)) == 105
        finally:
            db.execute_sync("DROP SCHEMA pit CASCADE")
    finally:
        db.execute_sync("DROP SCHEMA factors CASCADE; DROP TABLE IF EXISTS public.task_status")
        db.close_sync()
