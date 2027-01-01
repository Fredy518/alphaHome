"""AlphaHome-owned collection → fund facts → on/off-exchange pools.

Run ``python -m alphahome.curation.fund_pools --execute`` for daily maintenance.
Without --execute, only a task manifest and live read-only status are produced.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2

from alphahome.common.config_manager import get_database_url
from alphahome.common.tinysoft_schedule import automatic_window, uses_tinysoft
from alphahome.common.constants import UpdateTypes
from alphahome.common.db_manager import DBManager
from alphahome.common.task_system import UnifiedTaskFactory
from alphahome.features.coordinator import FeatureCoordinator
from alphahome.fetchers.tasks import discover_tasks
from alphahome.fetchers.tasks.fund.adaptive_fund_pages import fund_page_collection_scope
from . import etf_usable_pool as daily
from . import etf_usable_pool_monthly as monthly
from .offfund import maintenance as off

TZ = ZoneInfo("Asia/Shanghai")
COLLECTION_TASKS = (
    "tushare_fund_daily", "tushare_fund_nav", "tushare_fund_share",
    "tushare_fund_basic", "tushare_fund_etf_basic", "tushare_fund_manager",
    "tushare_fund_adjfactor",
)
PERIODIC_COLLECTION_TASKS = (
    "tushare_fund_portfolio", "tinysoft_fund_stock_holding_detail",
    "tinysoft_fund_bond_holding_detail", "akshare_fund_overview_em",
    "akshare_fund_fee_em", "akshare_fund_purchase_em",
)
FACT_TASKS = ("etf_product_facts_current", "lof_product_facts_current")
GOOD = {"success", "no_op", "expected_no_data", "expected_skip"}


def required_month(connection, run_date: date, *, observed_at: datetime | None = None) -> date:
    """A closed month is due only after its first following SSE decision time."""
    month = monthly.last_complete_month(run_date)
    dates = monthly.schedule(month, monthly._sessions(connection, month, month))
    decision = datetime.fromisoformat(dates["decision_cutoff"])
    clock = observed_at or datetime.now(TZ)
    if clock.tzinfo is None:
        raise ValueError("monthly verification requires a timezone-aware clock")
    # A historical check must not apply a later decision to an earlier run day.
    if decision.astimezone(TZ).date() > run_date or clock <= decision:
        return monthly.last_complete_month(month)
    return month


def status(url: str, run_date: date) -> dict:
    with psycopg2.connect(url) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as q:
            q.execute("SELECT max(cal_date) FROM rawdata.others_calendar "
                      "WHERE exchange='SSE' AND is_open=1 AND cal_date<%s", (run_date,))
            cutoff = q.fetchone()[0]
            q.execute("SELECT max(facts_as_of) FROM fund_pool_on.etf_usable_pool_batch")
            daily_date = q.fetchone()[0]
            q.execute("SELECT max(maintenance_month) FROM fund_pool_on.etf_usable_pool_monthly_batch "
                      "WHERE policy->>'version'=%s", (monthly.POLICY["version"],))
            month = q.fetchone()[0]
            due_month = required_month(conn, run_date)
            q.execute("SELECT max(snapshot_date) FROM fund_pool_off.pool_membership_current")
            off_date = q.fetchone()[0]
    return {"run_date": str(run_date), "cutoff": str(cutoff), "collection_tasks": COLLECTION_TASKS,
            "periodic_collection_tasks": PERIODIC_COLLECTION_TASKS if run_date.weekday() >= 5 else (),
            "fact_tasks": FACT_TASKS, "on_daily_date": str(daily_date),
            "on_monthly_month": str(month), "required_month": str(due_month), "off_date": str(off_date)}


def verify(url: str, run_date: date) -> dict:
    """Independent post-write date, population and committed-audit checks."""
    state = status(url, run_date)
    checks = {
        "on_daily_latest": state["on_daily_date"] == state["cutoff"],
        "off_latest": state["off_date"] == state["cutoff"],
        "monthly_latest": state["on_monthly_month"] == state["required_month"],
    }
    with psycopg2.connect(url) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as q:
            q.execute("SELECT count(*) FROM fund_pool_on.etf_usable_pool_current")
            checks["on_current_nonempty"] = q.fetchone()[0] > 0
            # A future monthly batch may already exist while the preceding
            # published list is still in force. Check the actual member keys.
            q.execute("""
                WITH active AS (
                    SELECT snapshot_id FROM fund_pool_on.etf_usable_pool_monthly_batch
                    WHERE record_kind='OBSERVED' AND recorded_at<=now() AND effective_from<=now()
                    ORDER BY effective_from DESC,maintenance_month DESC,recorded_at DESC,snapshot_id DESC LIMIT 1
                ), expected AS (
                    SELECT s.snapshot_id,s.fund_code FROM fund_pool_on.etf_usable_pool_monthly_snapshot s
                    JOIN active USING(snapshot_id) WHERE selection_status IN ('PRIMARY','BACKUP','STANDALONE')
                      AND (delist_date IS NULL OR (now() AT TIME ZONE 'Asia/Shanghai')::date<delist_date)
                )
                SELECT NOT EXISTS (SELECT FROM active) OR NOT EXISTS (
                    SELECT FROM expected e FULL JOIN fund_pool_on.etf_usable_pool_monthly_current c
                    USING(snapshot_id,fund_code) WHERE e.fund_code IS NULL OR c.fund_code IS NULL
                )
            """)
            checks["monthly_current_matches_active_batch"] = q.fetchone()[0]
            q.execute("SELECT count(*) FROM fund_pool_off.pool_membership_current")
            checks["off_current_nonempty"] = q.fetchone()[0] > 0
            q.execute("SELECT count(*),bool_and(a.status='loaded' AND a.expected_row_count=a.loaded_row_count) "
                      "FROM fund_pool_off.snapshot_load_audit a JOIN fund_pool_off.latest_snapshot_batch b USING(snapshot_id)")
            n, valid = q.fetchone()
            checks["off_eight_tables_loaded"] = n == 8 and bool(valid)
            q.execute("SELECT r.pipeline_manifest FROM fund_pool_off.pipeline_run r "
                      "JOIN fund_pool_off.latest_snapshot_batch b USING(run_label)")
            row = q.fetchone()
            stages = (row[0] if row else {}).get("stages", [])
            checks["off_monitor_completed"] = any(s.get("stage") == "run_monitor" and s.get("status") == "success" for s in stages)
    return {"status": "success" if all(checks.values()) else "error", "checks": checks, "state": state}


async def collect(url: str, cutoff: str, output: Path, *, periodic=False, scheduled=False) -> dict:
    discover_tasks()
    await UnifiedTaskFactory.initialize(db_url=url)
    results = {}
    names = COLLECTION_TASKS + (PERIODIC_COLLECTION_TASKS if periodic else ())
    sem = asyncio.Semaphore(3)
    async def run(name):
        async with sem:
            if scheduled and uses_tinysoft(name) and not automatic_window():
                results[name] = {"status": "deferred", "reason": "outside_tinysoft_morning"}
                return
            task = await UnifiedTaskFactory.create_task_instance(
                name, update_type=UpdateTypes.SMART, smart_cutoff=date.fromisoformat(cutoff)
            )
            result = await task.execute(end_date=cutoff)
            results[name] = result
    try:
        with fund_page_collection_scope():
            await asyncio.gather(*(run(name) for name in names))
    finally:
        off.save(output / "collection_result.json", results)
        await UnifiedTaskFactory.shutdown()
    if any(r.get("status") not in GOOD for r in results.values()) or len(results) != len(names):
        raise RuntimeError("fund_pool_collection_failed:see collection_result.json")
    return {"status": "success", "tasks": len(results)}


async def refresh_facts(url: str, cutoff: str, output: Path) -> dict:
    db = DBManager(url, mode="async")
    try:
        coordinator = FeatureCoordinator(db)
        plan = await coordinator.plan(FACT_TASKS, as_of_date=cutoff)
        off.save(output / "facts_plan.json", plan.to_dict())
        result = await coordinator.run(plan, expected_plan_hash=plan.plan_hash)
        off.save(output / "facts_result.json", result)
        if result["status"] != "success":
            raise RuntimeError("fund_pool_facts_failed")
        return result
    finally:
        await db.close()


def maintain(url: str, run_date: date, output: Path, *, collect_sources=True, scheduled=False) -> dict:
    manifest = status(url, run_date)
    off.save(output / "task_manifest.json", manifest)
    results = {}
    # One scheduler/CLI maintenance run at a time, independently of GUI sublocks.
    with psycopg2.connect(url) as lock:
        with lock.cursor() as q:
            q.execute("SELECT pg_try_advisory_lock(hashtext('alphahome_fund_pools'))")
            if not q.fetchone()[0]:
                raise RuntimeError("fund_pool_maintenance_already_running")
        try:
            if collect_sources:
                results["collection"] = asyncio.run(collect(url, manifest["cutoff"], output,
                                                          periodic=run_date.weekday() >= 5,
                                                          **({"scheduled": True} if scheduled else {})))
            results["facts"] = asyncio.run(refresh_facts(url, manifest["cutoff"], output))
            # Independent product qualification continues if optional AI research
            # classification is pending; candidate labels are never overwritten.
            errors = {}
            for name in ("on_daily", "on_monthly", "offfund"):
                try:
                    if name == "on_daily":
                        with psycopg2.connect(url) as conn:
                            plan = daily.build_usable_pool_plan(conn, run_date=run_date)
                            conn.rollback()
                            off.save(output / "daily_plan.json", plan.payload)
                            results[name] = daily.execute_usable_pool_plan(conn, plan, expected_plan_hash=plan.plan_hash)
                    elif name == "on_monthly":
                        off.save(output / "monthly_plan.json", monthly.preview_monthly(url, run_date=run_date))
                        results[name] = monthly.refresh_monthly(url, run_date=run_date)
                    else:
                        plan = off.build_plan(url, run_date=run_date)
                        off.save(output / "offfund_plan.json", plan)
                        results[name] = off.execute_plan(url, plan, expected_plan_hash=plan["plan_hash"])
                except Exception as exc:
                    # Exceptions from a stage are reported without printing credentials.
                    errors[name] = str(exc).replace(url, "[database]")
                    results[name] = {"status": "error", "error_type": type(exc).__name__,
                                     "reason": errors[name]}
                off.save(output / "stage_results.json", results)
            after = status(url, run_date)
            for field in ("on_daily_date", "off_date"):
                if after[field] != manifest["cutoff"]:
                    errors[field] = "committed pool date differs from required cutoff"
            if after["on_monthly_month"] != after["required_month"]:
                errors["on_monthly_month"] = "monthly batch does not match the SSE decision window"
            final = {"status": "error" if errors else "success", "results": results,
                     "errors": errors, "after": after}
            off.save(output / "result.json", final)
            return final
        finally:
            with lock.cursor() as q:
                q.execute("SELECT pg_advisory_unlock(hashtext('alphahome_fund_pools'))")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-date", default=datetime.now(TZ).date().isoformat())
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--skip-collection", action="store_true", help="Use already refreshed source data")
    parser.add_argument("--scheduled", action="store_true", help="Apply the automatic provider window")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    run_date = date.fromisoformat(args.run_date)
    output = args.output_dir or Path.home() / ".alphahome" / "fund_pool_runs" / datetime.now(TZ).strftime("%Y%m%d_%H%M%S")
    url = get_database_url()
    try:
        if args.verify:
            result = verify(url, run_date)
            off.save(output / "verification.json", result)
        elif args.execute:
            result = maintain(url, run_date, output, collect_sources=not args.skip_collection,
                              scheduled=args.scheduled)
        else:
            result = {"status": "planned", **status(url, run_date)}
            off.save(output / "task_manifest.json", result)
        print(json.dumps(result, ensure_ascii=False, default=str))
        return int(result["status"] == "error")
    except Exception as exc:
        result = {"status": "error", "error_type": type(exc).__name__,
                  "reason": str(exc).replace(url, "[database]")}
        off.save(output / "failure.json", result)
        print(json.dumps(result))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
