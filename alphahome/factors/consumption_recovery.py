"""Evidence-checked finalization for an already completed full factor replay.

This never reconstructs a baseline from existing business rows alone: an
immutable execution plan, one consistent read snapshot and matching current
transactional receipts for every planned date are all mandatory.
"""

from datetime import datetime, timedelta

import pandas as pd
from psycopg2.extras import Json, RealDictCursor

from alphahome.common.run_models import RunPlan, fingerprint, target_fingerprint
from .date_policy import FACTOR_TIMEZONE, FactorDatePolicy, coerce_date
from .governance import FactorGovernanceStore, json_ready
from .locks import repair_session
from .persistence import (
    FACTOR_CHECKSUM_CONTRACT, P_FACTOR_COLUMNS, G_FACTOR_COLUMNS,
    factor_frame_checksum,
)
from .source_boundary import WATERMARK_CONTRACT, SNAPSHOT_XMIN_KEY, full_replay_watermarks


def validate_window_receipts(runs, contracts, target, cutoff, receipts, read_frame, assert_unchanged):
    """Attest a full window split by interruption, without promoting old runs.

    Each receipt must belong to its original immutable plan. Every distinct
    source snapshot must still be unchanged under the production timestamp/MVCC
    contract; unlike a single-snapshot replay, changed sources cannot be merged.
    """
    cutoff = FactorDatePolicy.require_valid(cutoff)
    required = set(FactorDatePolicy.fridays(cutoff - timedelta(days=730), cutoff))
    plans, by_id = {}, {}
    for run in runs:
        if run["status"] not in {"success", "cancelled", "partial_success"} or not run.get("finished_at"):
            raise ValueError("Interrupted run must first have a truthful terminal status")
        plan = RunPlan.from_dict(run["details_json"]["plan"]["immutable_plan"])
        plan.require_matching(plan.plan_hash)
        if plan.request.domain != "factors" or plan.request.target_fingerprint != target or plan.effective_cutoff != cutoff:
            raise ValueError("Original plan target or cutoff differs")
        if cutoff != FactorDatePolicy().automatic_cutoff(plan.request.as_of_date):
            raise ValueError("Original plan is not a complete current Friday cutoff")
        run_id = str(run["run_id"])
        if run_id in plans:
            raise ValueError("Duplicate original run")
        plans[run_id], by_id[run_id] = plan, run
    names = {r["task_name"] for r in receipts}
    if not names or not names <= {"factor_p", "factor_g"}:
        raise ValueError("Unsupported receipt scope")
    certified, checks, boundaries = {}, {}, {}
    for name in sorted(names):
        selected = [r for r in receipts if r["task_name"] == name]
        if len(selected) != len(required) or {coerce_date(r["calc_date"]) for r in selected} != required:
            raise ValueError("Receipts do not cover exactly one complete Friday window")
        contract = contracts[name]
        columns = P_FACTOR_COLUMNS if name == "factor_p" else G_FACTOR_COLUMNS
        snapshots, outputs = {}, []
        for receipt in sorted(selected, key=lambda item: str(item["calc_date"])):
            run_id = str(receipt["run_id"])
            if run_id not in plans or not receipt["is_current"] or receipt["status"] != "success":
                raise ValueError("Receipt is not a current successful commit of a selected run")
            unit = next((u for u in plans[run_id].units if u.task_name == name), None)
            day = coerce_date(receipt["calc_date"])
            if unit is None or day not in unit.dates:
                raise ValueError("Receipt is outside its original immutable plan")
            proof = receipt["details_json"]
            snapshot = proof.get("source_snapshot") or {}
            boundary = snapshot.get("boundary") or {}
            if (by_id[run_id]["formula_versions"].get(name) != contract.formula_version
                    or proof.get("formula_version") != contract.formula_version
                    or proof.get("checksum_contract") != FACTOR_CHECKSUM_CONTRACT
                    or not snapshot.get("consistent")
                    or boundary.get("isolation") != "repeatable_read"
                    or boundary.get("target_fingerprint") != target
                    or not isinstance(snapshot.get("xmin"), int)
                    or boundary.get("snapshot_xmin") != snapshot.get("xmin")
                    or boundary.get("watermark_fingerprint") != fingerprint(snapshot.get("watermarks"))
                    or set(snapshot.get("watermarks") or {}) != set(contract.source_tables)):
                raise ValueError("Receipt snapshot, formula or checksum contract is invalid")
            snapshot_key = fingerprint(snapshot)
            if snapshot_key not in snapshots:
                assert_unchanged(contract, {**snapshot["watermarks"], SNAPSHOT_XMIN_KEY: snapshot["xmin"]})
                snapshots[snapshot_key] = snapshot
            frame = read_frame(name, day, columns)
            checksum = factor_frame_checksum(frame, columns)
            if len(frame) != receipt["output_count"] or checksum != receipt["output_checksum"]:
                raise ValueError("Live output differs from its transactional receipt")
            outputs.append({"date": str(day), "run_id": run_id, "rows": len(frame), "checksum": checksum})
        values = list(snapshots.values())
        if any(s["watermarks"] != values[0]["watermarks"] for s in values):
            raise ValueError("Different source versions cannot be combined after interruption")
        certified[name] = {**values[0]["watermarks"], SNAPSHOT_XMIN_KEY: min(s["xmin"] for s in values)}
        boundaries[name], checks[name] = values, outputs
    return json_ready({"contract": "full_friday_multi_run_receipts_v1", "effective_cutoff": cutoff,
                       "original_runs": {key: {"plan_hash": plan.plan_hash, "status": by_id[key]["status"]}
                                         for key, plan in plans.items()},
                       "source_watermarks": certified, "source_snapshots": boundaries,
                       "verified_outputs": checks})


def validate_replay_evidence(run, contracts, target, expected_plan_hash, receipts, read_frame):
    """Return a certificate only when original execution and live output agree."""
    if run["status"] != "success" or not run.get("finished_at"):
        raise ValueError("Only a completed successful replay can be reconciled")
    recorded = run["details_json"]
    plan = RunPlan.from_dict(recorded["plan"]["immutable_plan"])
    plan.require_matching(expected_plan_hash)
    if plan.request.domain != "factors" or plan.request.target_fingerprint != target:
        raise ValueError("Replay database target differs from the original plan")
    if plan.effective_cutoff != FactorDatePolicy().automatic_cutoff(plan.request.as_of_date):
        raise ValueError("Historical partial cutoff cannot certify the smart window")
    if coerce_date(run["effective_cutoff_date"]) != plan.effective_cutoff:
        raise ValueError("Recorded cutoff differs from the immutable plan")
    details = recorded["details"]
    tasks = details["tasks"]
    names = {unit.task_name for unit in plan.units}
    if names != set(run["task_names"]) or names != set(tasks):
        raise ValueError("Recorded tasks differ from the immutable plan")
    certified, evidence = {}, {}
    for unit in plan.units:
        name = unit.task_name
        contract = contracts[name]
        if run["formula_versions"].get(name) != contract.formula_version:
            raise ValueError("Formula version has changed")
        task = tasks[name]
        snapshot = task.get("source_snapshot") or {}
        boundary = snapshot.get("boundary") or {}
        if (not snapshot.get("consistent") or boundary.get("isolation") != "repeatable_read"
                or boundary.get("target_fingerprint") != target
                or boundary.get("snapshot_xmin") != snapshot.get("xmin")
                or boundary.get("watermark_fingerprint") != fingerprint(snapshot.get("watermarks"))
                or set(snapshot.get("watermarks") or {}) != set(contract.source_tables)):
            raise ValueError("Missing or inconsistent source snapshot evidence")
        watermarks = full_replay_watermarks(task, unit.dates, plan.effective_cutoff)
        if not watermarks:
            raise ValueError("Replay did not successfully cover the complete smart window")
        task_receipts = [r for r in receipts if r["task_name"] == name]
        if (len(task_receipts) != len(unit.dates)
                or {coerce_date(r["calc_date"]) for r in task_receipts} != set(unit.dates)):
            raise ValueError("Missing or duplicate date receipts")
        columns = P_FACTOR_COLUMNS if name == "factor_p" else G_FACTOR_COLUMNS
        if name not in {"factor_p", "factor_g"}:
            raise ValueError("Unsupported factor output")
        checks = []
        for receipt in sorted(task_receipts, key=lambda r: str(r["calc_date"])):
            if (not receipt["is_current"] or receipt["status"] != "success"
                    or str(receipt["run_id"]) != str(run["run_id"])):
                raise ValueError("Date receipt is not a current successful commit")
            proof = receipt["details_json"]
            if (proof.get("checksum_contract") != FACTOR_CHECKSUM_CONTRACT
                    or proof.get("formula_version") != contract.formula_version
                    or proof.get("source_snapshot") != snapshot):
                raise ValueError("Date receipt lacks matching formula/snapshot/checksum evidence")
            frame = read_frame(name, coerce_date(receipt["calc_date"]), columns)
            checksum = factor_frame_checksum(frame, columns)
            if len(frame) != receipt["output_count"] or checksum != receipt["output_checksum"]:
                raise ValueError("Live output differs from its transactional receipt")
            checks.append({"date": str(receipt["calc_date"]), "rows": len(frame), "checksum": checksum})
        certified[name] = watermarks
        evidence[name] = checks
    if len(receipts) != sum(len(unit.dates) for unit in plan.units):
        raise ValueError("Unexpected date receipts")
    return json_ready({
        "contract": "full_friday_replay_receipts_v1", "run_id": str(run["run_id"]),
        "plan_hash": plan.plan_hash, "effective_cutoff": plan.effective_cutoff,
        "source_watermarks": certified, "verified_outputs": evidence,
        "previous_source_watermarks": run["source_watermarks"],
        "original_finished_at": run["finished_at"],
    })


class FactorConsumptionRecovery:
    """Preview/apply a receipt reconciliation under the factor writer locks."""

    def __init__(self, db):
        self.db = db

    def reconcile_window(self, run_ids, *, cutoff, expected_evidence_hash=None):
        """Create a separate verification run; never relabel interrupted runs."""
        from .coordinator import FactorCoordinator
        from .repository import FactorRepository

        with repair_session(self.db):
            connection = self.db._get_sync_connection()
            try:
                with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM factors.factor_run WHERE run_id=ANY(%s::uuid[])", (list(map(str, run_ids)),))
                    runs = cursor.fetchall()
                    if len(runs) != len(set(run_ids)):
                        raise ValueError("Missing original runs")
                    cursor.execute("SELECT * FROM factors.factor_run_date WHERE run_id=ANY(%s::uuid[]) AND is_current", (list(map(str, run_ids)),))
                    receipts = cursor.fetchall()

                    def read_frame(name, day, columns):
                        table = {"factor_p": "factors.p_factor", "factor_g": "factors.g_factor"}[name]
                        projection = ",".join('"' + column + '"' for column in columns)
                        cursor.execute(f"SELECT {projection} FROM {table} WHERE calc_date=%s ORDER BY ts_code", (day,))
                        return pd.DataFrame(cursor.fetchall(), columns=columns)

                    def assert_unchanged(contract, watermarks):
                        if FactorRepository(self.db).dirty_start_date(contract, watermarks) is not None:
                            raise ValueError("Source changed after the recorded snapshot; compute replay required")

                    evidence = validate_window_receipts(
                        runs, FactorCoordinator.contracts(), target_fingerprint(self.db.connection_string),
                        cutoff, receipts, read_frame, assert_unchanged,
                    )
                connection.commit()
                evidence_hash = fingerprint(evidence)
                result = {"status": "preview", "evidence_hash": evidence_hash, **evidence}
                if expected_evidence_hash is not None:
                    if evidence_hash != expected_evidence_hash:
                        raise ValueError("Reconciliation evidence changed; refresh preview")
                    names = sorted(evidence["source_watermarks"])
                    versions = {name: FactorCoordinator.contracts()[name].formula_version for name in names}
                    store = FactorGovernanceStore(self.db)
                    run_id = store.start_run(names, "consumption_reconciliation", coerce_date(cutoff),
                        formula_versions=versions, details={"consumption_reconciliation": evidence,
                        "evidence_hash": evidence_hash, "purpose": "Verify committed output receipts; no factor rows computed or rewritten"})
                    store.finish_run(run_id, "success", source_watermarks=evidence["source_watermarks"],
                        details={"watermark_contract": WATERMARK_CONTRACT, "consumption_scope_complete": True,
                                 "verified_at": datetime.now(FACTOR_TIMEZONE).isoformat()})
                    result.update(status="applied", reconciliation_run_id=str(run_id))
                return result
            except BaseException:
                connection.rollback()
                raise

    def reconcile(self, run_id, *, expected_plan_hash, expected_evidence_hash=None):
        from .coordinator import FactorCoordinator

        # Exclude direct date writers as well as coordinated pipelines while
        # checking checksums and recording their source-consumption evidence.
        with repair_session(self.db):
            connection = self.db._get_sync_connection()
            try:
                with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM factors.factor_run WHERE run_id=%s FOR UPDATE", (str(run_id),))
                    run = cursor.fetchone()
                    if run is None:
                        raise ValueError("Unknown factor run")
                    cursor.execute("SELECT * FROM factors.factor_run_date WHERE run_id=%s", (str(run_id),))
                    receipts = cursor.fetchall()

                    def read_frame(name, day, columns):
                        table = {"factor_p": "factors.p_factor", "factor_g": "factors.g_factor"}[name]
                        projection = ",".join('"' + column + '"' for column in columns)
                        cursor.execute(f"SELECT {projection} FROM {table} WHERE calc_date=%s ORDER BY ts_code", (day,))
                        return pd.DataFrame(cursor.fetchall(), columns=columns)

                    evidence = validate_replay_evidence(
                        run, FactorCoordinator.contracts(), target_fingerprint(self.db.connection_string),
                        expected_plan_hash, receipts, read_frame,
                    )
                    evidence_hash = fingerprint(evidence)
                    if expected_evidence_hash is not None:
                        if expected_evidence_hash != evidence_hash:
                            raise ValueError("Reconciliation evidence changed; refresh preview")
                        recovery = {**evidence, "evidence_hash": evidence_hash,
                                    "verified_at": datetime.now(FACTOR_TIMEZONE).isoformat()}
                        cursor.execute(
                            "UPDATE factors.factor_run SET source_watermarks=%s, "
                            "details_json=details_json || %s::jsonb WHERE run_id=%s",
                            (Json(evidence["source_watermarks"]), Json({
                                "watermark_contract": WATERMARK_CONTRACT,
                                "consumption_reconciliation": recovery,
                            }), str(run_id)),
                        )
                connection.commit()
                return {"status": "applied" if expected_evidence_hash is not None else "preview",
                        "evidence_hash": evidence_hash, **evidence}
            except BaseException:
                connection.rollback()
                raise
