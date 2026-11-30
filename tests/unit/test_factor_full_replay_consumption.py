import copy
from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from alphahome.common.run_models import RunRequest, RunUnit, RunPlan, fingerprint
from alphahome.factors.consumption_recovery import validate_replay_evidence, validate_window_receipts
from alphahome.factors.date_policy import FactorDatePolicy
from alphahome.factors.persistence import P_FACTOR_COLUMNS, factor_frame_checksum
from alphahome.factors.source_boundary import full_replay_watermarks


CUTOFF = date(2026, 10, 16)
DATES = FactorDatePolicy.fridays(CUTOFF - timedelta(days=730), CUTOFF)
TARGET = "a" * 64
SOURCE = "pit.pit_financial_indicators"


def fixture():
    watermarks = {SOURCE: "2026-10-22T16:00:00+08:00"}
    snapshot = {"consistent": True, "xmin": 100, "watermarks": watermarks,
                "boundary": {"isolation": "repeatable_read", "target_fingerprint": TARGET,
                             "snapshot_xmin": 100, "watermark_fingerprint": fingerprint(watermarks)}}
    task = {"status": "success", "source_snapshot": snapshot,
            "dates": {day.isoformat(): {"status": "success"} for day in DATES}}
    plan = RunPlan.build(RunRequest("factors", ("factor_p",), "manual", TARGET,
                         DATES[0], CUTOFF, as_of_date=date(2026, 10, 21)),
                         [RunUnit("factor_p", tuple(DATES))], CUTOFF,
                         schema={}, sources={}, config={})
    frames = {}
    receipts = []
    for day in DATES:
        row = {key: None for key in P_FACTOR_COLUMNS}
        row.update(ts_code="A", calc_date=day, p_score=50, p_rank=1)
        frame = pd.DataFrame([row])
        frames[day] = frame
        receipts.append({"run_id": "run-1", "task_name": "factor_p", "calc_date": day,
                         "is_current": True, "status": "success", "output_count": 1,
                         "output_checksum": factor_frame_checksum(frame, P_FACTOR_COLUMNS),
                         "details_json": {"checksum_contract": "postgres_numeric_v1",
                                          "formula_version": "v2.0", "source_snapshot": snapshot}})
    run = {"run_id": "run-1", "status": "success", "finished_at": "2026-10-22T17:30:00+08:00",
           "effective_cutoff_date": CUTOFF, "task_names": ["factor_p"], "source_watermarks": {},
           "formula_versions": {"factor_p": "v2.0"},
           "details_json": {"plan": {"immutable_plan": plan.to_dict()}, "details": {"tasks": {"factor_p": task}}}}
    contracts = {"factor_p": SimpleNamespace(formula_version="v2.0", source_tables=(SOURCE,))}
    return run, contracts, plan.plan_hash, receipts, lambda name, day, columns: frames[day]


def test_full_replay_certifies_actual_dependency_snapshot_after_plan():
    run, contracts, plan_hash, receipts, reader = fixture()
    evidence = validate_replay_evidence(run, contracts, TARGET, plan_hash, receipts, reader)
    assert DATES[0] == date(2024, 10, 18)  # the 730-day boundary is Wednesday
    assert len(evidence["verified_outputs"]["factor_p"]) == 105
    assert evidence["source_watermarks"]["factor_p"]["_snapshot_xmin"] == 100
    assert run["source_watermarks"] == {}  # validation itself never mutates the ledger


@pytest.mark.parametrize("fault", ["unfinished", "partial_scope", "failed_date", "wrong_target", "wrong_snapshot",
                                  "changed_formula", "missing_receipt", "stale_receipt", "wrong_checksum",
                                  "receipt_snapshot", "wrong_plan_hash", "extra_receipt"])
def test_recovery_fails_closed(fault):
    run, contracts, plan_hash, receipts, reader = fixture()
    task = run["details_json"]["details"]["tasks"]["factor_p"]
    if fault == "unfinished": run["status"] = "running"
    elif fault == "partial_scope": task["dates"].pop(DATES[0].isoformat())
    elif fault == "failed_date": task["dates"][DATES[0].isoformat()]["status"] = "error"
    elif fault == "wrong_target": task["source_snapshot"]["boundary"]["target_fingerprint"] = "b" * 64
    elif fault == "wrong_snapshot": task["source_snapshot"]["consistent"] = False
    elif fault == "changed_formula": contracts["factor_p"].formula_version = "v3"
    elif fault == "missing_receipt": receipts.pop()
    elif fault == "stale_receipt": receipts[0]["is_current"] = False
    elif fault == "wrong_checksum": receipts[0]["output_checksum"] = "bad"
    elif fault == "receipt_snapshot":
        receipts[0] = copy.deepcopy(receipts[0]); receipts[0]["details_json"]["source_snapshot"]["xmin"] = 99
    elif fault == "wrong_plan_hash": plan_hash = "b" * 64
    elif fault == "extra_receipt": receipts.append(copy.deepcopy(receipts[0]))
    with pytest.raises((ValueError, RuntimeError)):
        validate_replay_evidence(run, contracts, TARGET, plan_hash, receipts, reader)


def test_partial_replay_cannot_use_actual_snapshot_ceiling():
    task = fixture()[0]["details_json"]["details"]["tasks"]["factor_p"]
    assert full_replay_watermarks(task, DATES[1:], CUTOFF) == {}
    task["source_snapshot"]["consistent"] = False
    assert full_replay_watermarks(task, DATES, CUTOFF) == {}


def split_fixture():
    run, contracts, _, receipts, reader = fixture()
    old = copy.deepcopy(run); old['status'] = 'cancelled'
    resumed = copy.deepcopy(run); resumed['run_id'] = 'run-2'
    for receipt in receipts[50:]:
        receipt['run_id'] = 'run-2'
        receipt['details_json'] = copy.deepcopy(receipt['details_json'])
        receipt['details_json']['source_snapshot']['xmin'] = 110
        receipt['details_json']['source_snapshot']['boundary']['snapshot_xmin'] = 110
    return [old, resumed], contracts, receipts, reader


def test_split_run_receipts_certify_only_an_unchanged_complete_window():
    runs, contracts, receipts, reader = split_fixture()
    observed = []
    result = validate_window_receipts(runs, contracts, TARGET, CUTOFF, receipts, reader,
                                     lambda contract, watermark: observed.append(watermark))
    assert len(observed) == 2
    assert result['source_watermarks']['factor_p']['_snapshot_xmin'] == 100
    assert result['original_runs']['run-1']['status'] == 'cancelled'
    assert len(result['verified_outputs']['factor_p']) == 105


@pytest.mark.parametrize('fault', ['source_changed', 'different_watermarks', 'missing_date', 'wrong_checksum', 'running'])
def test_split_run_reconciliation_rejects_unverified_evidence(fault):
    runs, contracts, receipts, reader = split_fixture()
    def unchanged(contract, watermark):
        if fault == 'source_changed':
            raise ValueError('source changed')
    if fault == 'different_watermarks':
        for receipt in receipts[50:]:
            snapshot = receipt['details_json']['source_snapshot']
            snapshot['watermarks'][SOURCE] = '2026-10-22T17:00:00+08:00'
            snapshot['boundary']['watermark_fingerprint'] = fingerprint(snapshot['watermarks'])
    elif fault == 'missing_date': receipts.pop()
    elif fault == 'wrong_checksum': receipts[-1]['output_checksum'] = 'bad'
    elif fault == 'running': runs[0]['status'] = 'running'
    with pytest.raises(ValueError):
        validate_window_receipts(runs, contracts, TARGET, CUTOFF, receipts, reader, unchanged)
