"""Self-contained, dated off-exchange fund calculation and atomic publication."""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor

from .config_loader import ROOT, CONFIG_ROOT, load_json_config

TASK_NAME = "offfund_pool"
PACKAGE = Path(__file__).resolve().parent
POLICY = "alphahome_offfund_daily_v1"
STAGES = (
    "build_offfund_r0_samples", "build_offfund_r1_outputs",
    "build_offfund_r2_outputs", "build_offfund_r3_r5_outputs",
    "export_standard_snapshots", "load_standard_snapshots_to_db", "run_monitor",
)
SOURCES = (
    "tushare.fund_basic", "tushare.fund_nav", "tushare.fund_share",
    "tushare.fund_manager", "tushare.fund_portfolio", "tushare.stock_basic",
    "rawdata.fund_stock_holding_detail", "rawdata.fund_bond_holding_detail",
    "rawdata.stock_basic", "rawdata.fund_overview_em", "rawdata.fund_fee_em",
    "rawdata.fund_purchase_limit", "rawdata.fund_individual_detail_info_xq",
    "pgs_factors.pit_industry_classification",
)


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str,
                                     ensure_ascii=False).encode()).hexdigest()


def save(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    temp.replace(path)


def build_plan(url: str, *, run_date: date) -> dict:
    with psycopg2.connect(url) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor(cursor_factory=RealDictCursor) as q:
            q.execute("SELECT current_database() AS db, inet_server_addr()::text AS host, inet_server_port() AS port")
            target = digest(dict(q.fetchone()))
            q.execute("SELECT max(cal_date) AS day FROM rawdata.others_calendar "
                      "WHERE exchange='SSE' AND is_open=1 AND cal_date<%s", (run_date,))
            cutoff = q.fetchone()["day"]
            if not cutoff:
                raise RuntimeError("fund_pool_calendar_missing")
            sources = {}
            for relation in SOURCES:
                schema, table = relation.split(".")
                q.execute("SELECT column_name FROM information_schema.columns "
                          "WHERE table_schema=%s AND table_name=%s", (schema, table))
                columns = {r["column_name"] for r in q.fetchall()}
                if not columns:
                    raise RuntimeError("fund_pool_source_missing:" + relation)
                timestamp = next((c for c in ("update_time", "updated_at", "snapshot_date") if c in columns), None)
                expression = f"max({timestamp})::text" if timestamp else "NULL::text"
                # Relation names come exclusively from the package constant above.
                q.execute(f"SELECT count(*) AS rows,{expression} AS last_update FROM {relation}")
                sources[relation] = dict(q.fetchone())
            q.execute("SELECT max(nav_date) AS day FROM rawdata.fund_nav WHERE nav_date<=%s", (cutoff,))
            nav_date = q.fetchone()["day"]
            if nav_date != cutoff:
                raise RuntimeError(f"offfund_nav_not_ready:{nav_date}:{cutoff}")
            q.execute("SELECT table_name,column_name,data_type,is_nullable FROM information_schema.columns "
                      "WHERE table_schema='fund_pool_off' ORDER BY table_name,ordinal_position")
            schema_columns = [dict(r) for r in q.fetchall()]
            required = {x["table"] for x in load_json_config("db/landing.json")["tables"]}
            if not required <= {r["table_name"] for r in schema_columns}:
                raise RuntimeError("offfund_migration_required")
            q.execute("SELECT snapshot_id,snapshot_dir,snapshot_manifest FROM fund_pool_off.snapshot_batch "
                      "WHERE load_status='loaded' ORDER BY snapshot_created_at DESC LIMIT 1")
            latest = q.fetchone()
    files = {str(p.relative_to(PACKAGE)): hashlib.sha256(p.read_bytes()).hexdigest()
             for p in sorted(PACKAGE.rglob('*')) if p.suffix in ('.py', '.json', '.sql')}
    payload = {"policy": POLICY, "run_date": str(run_date), "cutoff": str(cutoff),
               "target": target, "sources": sources, "code": digest(files),
               "schema": digest(schema_columns), "source_consumption": "unverified",
               "historical_pit_safe": False, "stages": list(STAGES)}
    plan_hash = digest(payload)
    status = "ready"
    if latest and (latest["snapshot_manifest"] or {}).get("alphahome_plan_hash") == plan_hash:
        receipt = Path(latest["snapshot_dir"]).parent / "result.json"
        status = "no_op" if receipt.is_file() else "monitor_pending"
    return {"status": status,
            "plan_hash": plan_hash, "payload": payload,
            "latest_snapshot_id": (latest or {}).get("snapshot_id")}


def validate_snapshots(url: str, run_dir: Path, cutoff: str) -> dict:
    """Check actual CSV contents against database keys before publication."""
    result = {}
    with psycopg2.connect(url) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as q:
            for item in load_json_config("db/landing.json")["tables"]:
                table = item["table"]
                frame = pd.read_csv(run_dir / "snapshots" / item["file"], dtype=str)
                q.execute("SELECT a.attname FROM pg_index i JOIN pg_attribute a "
                          "ON a.attrelid=i.indrelid AND a.attnum=ANY(i.indkey) "
                          "WHERE i.indrelid=%s::regclass AND i.indisprimary", ("fund_pool_off." + table,))
                keys = [r[0] for r in q.fetchall()]
                if not keys or not set(keys) <= set(frame.columns):
                    raise RuntimeError("offfund_key_contract:" + table)
                if frame[keys].isna().any().any() or frame.duplicated(keys).any():
                    raise RuntimeError("offfund_invalid_keys:" + table)
                if table != "review_task" and frame.empty:
                    raise RuntimeError("offfund_empty_output:" + table)
                for column in ("as_of_date", "score_date", "snapshot_date"):
                    if column in frame and not frame[column].eq(cutoff).all():
                        raise RuntimeError("offfund_date_mismatch:" + table)
                q.execute("SELECT column_name FROM information_schema.columns "
                          "WHERE table_schema='fund_pool_off' AND table_name=%s", (table,))
                if not set(frame.columns) <= {r[0] for r in q.fetchall()}:
                    raise RuntimeError("offfund_column_migration_required:" + table)
                result[table] = {"rows": len(frame), "keys": keys, "sha256":
                                 hashlib.sha256((run_dir / "snapshots" / item["file"]).read_bytes()).hexdigest()}
    return result


def repair_monitor(url: str, snapshot_id: str, *, lock_held=False) -> dict:
    """Finish monitoring an already committed snapshot without recalculating it."""
    with psycopg2.connect(url) as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as q:
            if not lock_held:
                q.execute("SELECT pg_try_advisory_lock(hashtext('alphahome_offfund_pool')) AS acquired")
                if not q.fetchone()["acquired"]:
                    raise RuntimeError("offfund_maintenance_already_running")
            try:
                q.execute("SELECT snapshot_dir,snapshot_manifest,run_label FROM fund_pool_off.snapshot_batch "
                          "WHERE snapshot_id=%s AND load_status='loaded'", (snapshot_id,))
                row = q.fetchone()
                if not row:
                    raise RuntimeError("offfund_committed_snapshot_required")
                run_dir = Path(row["snapshot_dir"]).parent
                cutoff = row["snapshot_manifest"]["alphahome_plan"]["cutoff"]
                checks = validate_snapshots(url, run_dir, cutoff)
                for table, check in checks.items():
                    q.execute(f"SELECT count(*) AS n FROM fund_pool_off.{table} WHERE snapshot_id=%s", (snapshot_id,))
                    if q.fetchone()["n"] != check["rows"]:
                        raise RuntimeError("offfund_committed_count_mismatch:" + table)
                env = dict(os.environ, ALPHADB_URL=url, PYTHONIOENCODING="utf-8", PIPELINE_RUN_DIR=str(run_dir))
                with (run_dir / "logs" / "monitor_repair.log").open("w", encoding="utf-8") as log:
                    proc = subprocess.run([sys.executable, "-m", "alphahome.curation.offfund.run_monitor",
                                           "--run-dir", str(run_dir), "--snapshot-id", snapshot_id],
                                          cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
                if proc.returncode:
                    raise RuntimeError("offfund_monitor_repair_failed")
                manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
                if not any(s["stage"] == "run_monitor" for s in manifest["stages"]):
                    manifest["stages"].append({"stage": "run_monitor", "status": "success"})
                repair = {"repaired_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
                          "monitor_code_sha256": hashlib.sha256((PACKAGE / "run_monitor.py").read_bytes()).hexdigest(),
                          "calculation_plan_unchanged": row["snapshot_manifest"]["alphahome_plan_hash"]}
                manifest["monitor_repair"] = repair
                save(run_dir / "manifest.json", manifest)
                q.execute("UPDATE fund_pool_off.pipeline_run SET pipeline_manifest=%s::jsonb WHERE run_label=%s",
                          (json.dumps(manifest, ensure_ascii=False), row["run_label"]))
                conn.commit()
                result = {"status": "success", "snapshot_id": snapshot_id, "cutoff": cutoff,
                          "run_dir": str(run_dir), "tables": checks, "monitor_repair": repair}
                save(run_dir / "result.json", result)
                save(run_dir / "monitor_repair.json", repair)
                return result
            finally:
                if not lock_held:
                    conn.rollback()
                    q.execute("SELECT pg_advisory_unlock(hashtext('alphahome_offfund_pool'))")


def execute_plan(url: str, plan: dict, *, expected_plan_hash: str,
                 output_root: Path | None = None,
                 stop_requested: Callable[[], bool] = lambda: False) -> dict:
    if digest(plan["payload"]) != expected_plan_hash or plan["plan_hash"] != expected_plan_hash:
        raise ValueError("offfund_plan_hash_mismatch")
    run_date = date.fromisoformat(plan["payload"]["run_date"])
    with psycopg2.connect(url) as lock:
        with lock.cursor() as q:
            q.execute("SELECT pg_try_advisory_lock(hashtext('alphahome_offfund_pool'))")
            if not q.fetchone()[0]:
                raise RuntimeError("offfund_maintenance_already_running")
        try:
            fresh = build_plan(url, run_date=run_date)
            if fresh["plan_hash"] != expected_plan_hash:
                raise RuntimeError("offfund_sources_or_code_changed_replan_required")
            if fresh["status"] == "no_op":
                return {"status": "no_op", "snapshot_id": fresh["latest_snapshot_id"]}
            if fresh["status"] == "monitor_pending":
                return repair_monitor(url, fresh["latest_snapshot_id"], lock_held=True)
            snapshot_id = f"alphahome_offfund_{plan['payload']['cutoff'].replace('-', '')}_{expected_plan_hash[:16]}"
            root = (output_root or ROOT / "artifacts" / "fund_pool" / "offfund").resolve()
            run_dir = root / snapshot_id
            run_dir.mkdir(parents=True, exist_ok=True)
            save(run_dir / "plan.json", plan)
            manifest = {"root": str(ROOT), "run_label": snapshot_id, "created_at": datetime.now().isoformat(),
                        "stage_order": list(STAGES), "stages": [], "alphahome_plan_hash": expected_plan_hash}
            save(run_dir / "manifest.json", manifest)
            env = dict(os.environ)
            # Every stage uses the same explicit cutoff and isolated data directory.
            env.update(ALPHADB_URL=url, PYTHONIOENCODING="utf-8", OFFFUND_DATA_ROOT=str(run_dir / "data"),
                       OFFFUND_RETURN_END=plan["payload"]["cutoff"], OFFFUND_SCORE_END=plan["payload"]["cutoff"],
                       OFFFUND_SNAPSHOT_DATE=plan["payload"]["cutoff"], PIPELINE_RUN_DIR=str(run_dir),
                       PIPELINE_RUN_LABEL=snapshot_id, PIPELINE_UPDATE_CYCLE="daily_full")
            # Do not inherit ad-hoc experimental scoring overrides into production.
            for key in list(env):
                if key.startswith("OFFFUND_") and key not in {
                    "OFFFUND_DATA_ROOT", "OFFFUND_RETURN_END", "OFFFUND_SCORE_END", "OFFFUND_SNAPSHOT_DATE"
                }:
                    del env[key]
            try:
                for stage in STAGES:
                    if stop_requested():
                        raise RuntimeError("offfund_cancelled")
                    if stage == "load_standard_snapshots_to_db":
                        checks = validate_snapshots(url, run_dir, plan["payload"]["cutoff"])
                        save(run_dir / "validation.json", checks)
                        if build_plan(url, run_date=run_date)["plan_hash"] != expected_plan_hash:
                            raise RuntimeError("offfund_source_drift_before_publication")
                        path = run_dir / "snapshots" / "standard_snapshot_manifest.json"
                        value = json.loads(path.read_text(encoding="utf-8"))
                        value.update(alphahome_plan_hash=expected_plan_hash, alphahome_plan=plan["payload"])
                        save(path, value)
                    log_dir = run_dir / "logs"
                    log_dir.mkdir(exist_ok=True)
                    with (log_dir / f"{stage}.log").open("w", encoding="utf-8") as log:
                        proc = subprocess.Popen([sys.executable, "-m", f"alphahome.curation.offfund.{stage}"],
                                                cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
                        while True:
                            try:
                                code = proc.wait(timeout=1)
                                break
                            except subprocess.TimeoutExpired:
                                if stop_requested():
                                    proc.terminate()
                                    proc.wait()
                                    raise RuntimeError("offfund_cancelled")
                    if code:
                        raise RuntimeError(f"offfund_stage_failed:{stage}:see {log_dir}")
                    manifest["stages"].append({"stage": stage, "status": "success"})
                    save(run_dir / "manifest.json", manifest)
                checks = validate_snapshots(url, run_dir, plan["payload"]["cutoff"])
                with lock.cursor() as q:
                    for table, check in checks.items():
                        q.execute(f"SELECT count(*) FROM fund_pool_off.{table} WHERE snapshot_id=%s", (snapshot_id,))
                        if q.fetchone()[0] != check["rows"]:
                            raise RuntimeError("offfund_committed_count_mismatch:" + table)
                    q.execute("UPDATE fund_pool_off.pipeline_run SET pipeline_manifest=%s::jsonb WHERE run_label=%s",
                              (json.dumps(manifest, ensure_ascii=False), snapshot_id))
                lock.commit()
                result = {"status": "success", "snapshot_id": snapshot_id, "cutoff": plan["payload"]["cutoff"],
                          "run_dir": str(run_dir), "tables": checks}
                save(run_dir / "result.json", result)
                return result
            except Exception as exc:
                save(run_dir / "failure.json", {"status": "error", "error": str(exc)})
                raise
        finally:
            with lock.cursor() as q:
                q.execute("SELECT pg_advisory_unlock(hashtext('alphahome_offfund_pool'))")


def preview(url: str, *, run_date: date) -> dict:
    return build_plan(url, run_date=run_date)


def refresh(url: str, *, run_date: date, stop_requested=lambda: False) -> dict:
    plan = build_plan(url, run_date=run_date)
    return execute_plan(url, plan, expected_plan_hash=plan["plan_hash"], stop_requested=stop_requested)
