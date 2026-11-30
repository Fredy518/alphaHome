import argparse
import json
import os
import sys
import warnings
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2 import sql

from .config_loader import ROOT, load_json_config


CONTROL_CONFIG = load_json_config("monitor/controls.json")
DB_CONFIG = load_json_config("db/landing.json")
ALPHADB_URL = os.environ["ALPHADB_URL"]


def parse_args():
    parser = argparse.ArgumentParser(
        description="Build post-load monitoring outputs and review workspace for off-exchange fund snapshots."
    )
    parser.add_argument(
        "--run-dir",
        default=os.environ.get("PIPELINE_RUN_DIR"),
        help="Pipeline run directory. Defaults to PIPELINE_RUN_DIR or latest run with db_load manifest.",
    )
    parser.add_argument(
        "--snapshot-id",
        default=None,
        help="Snapshot id override. Defaults to db_load manifest snapshot_id or latest loaded snapshot.",
    )
    return parser.parse_args()


def ensure_exists(path: Path, label: str) -> None:
    if not path.exists():
        raise FileNotFoundError(f"{label} not found: {path}")


def load_json(path: Path) -> dict:
    ensure_exists(path, "json file")
    return json.loads(path.read_text(encoding="utf-8"))


def find_latest_run_dir() -> Path:
    search_roots = [
        ROOT / "artifacts" / "offfund" / "pipeline_runs",
        ROOT / "artifacts" / "pipeline_runs",
    ]
    candidates = []
    for run_root in search_roots:
        if not run_root.exists():
            continue
        candidates.extend(
            path
            for path in run_root.iterdir()
            if path.is_dir() and (path / "db_load" / "db_load_manifest.json").exists()
        )
    if not candidates:
        raise FileNotFoundError(
            "no off-fund pipeline run with db_load manifest found under artifacts/offfund/pipeline_runs"
        )
    return max(candidates, key=lambda item: item.stat().st_mtime)


def resolve_run_dir(raw: str | None) -> Path:
    run_dir = Path(raw) if raw else find_latest_run_dir()
    ensure_exists(run_dir, "run_dir")
    return run_dir


def query_dataframe(conn, sql_text: str, params=None) -> pd.DataFrame:
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="pandas only supports SQLAlchemy connectable",
            category=UserWarning,
        )
        return pd.read_sql_query(sql_text, conn, params=params)


def execute_schema_sql(conn, path: Path) -> None:
    ensure_exists(path, "schema sql")
    with conn.cursor() as cur:
        cur.execute(path.read_text(encoding="utf-8"))


def resolve_snapshot_id(run_dir: Path, args_snapshot_id: str | None, schema_name: str) -> tuple[str, dict | None]:
    db_load_manifest_path = run_dir / "db_load" / "db_load_manifest.json"
    db_load_manifest = load_json(db_load_manifest_path) if db_load_manifest_path.exists() else None
    if args_snapshot_id:
        return args_snapshot_id, db_load_manifest
    if db_load_manifest and db_load_manifest.get("snapshot_id"):
        return db_load_manifest["snapshot_id"], db_load_manifest

    with psycopg2.connect(ALPHADB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    """
                    select snapshot_id
                    from {}.snapshot_batch
                    where load_status = 'loaded'
                    order by snapshot_created_at desc nulls last, db_loaded_at desc, snapshot_id desc
                    limit 1
                    """
                ).format(sql.Identifier(schema_name))
            )
            row = cur.fetchone()
    if not row:
        raise FileNotFoundError("no loaded snapshot found in database")
    return row[0], db_load_manifest


def fetch_previous_snapshot_id(conn, schema_name: str, snapshot_id: str) -> str | None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                """
                select snapshot_id
                from {}.snapshot_batch
                where load_status = 'loaded'
                  and snapshot_id <> %s
                order by snapshot_created_at desc nulls last, db_loaded_at desc, snapshot_id desc
                limit 1
                """
            ).format(sql.Identifier(schema_name)),
            (snapshot_id,),
        )
        row = cur.fetchone()
    return row[0] if row else None


def fetch_snapshot_meta(conn, schema_name: str, snapshot_id: str) -> dict:
    df = query_dataframe(
        conn,
        f"""
        select snapshot_id, run_label, snapshot_created_at, update_cycle, load_status, db_loaded_at
        from {schema_name}.snapshot_batch
        where snapshot_id = %(snapshot_id)s
        """,
        {"snapshot_id": snapshot_id},
    )
    if df.empty:
        raise FileNotFoundError(f"snapshot_id not found in {schema_name}.snapshot_batch: {snapshot_id}")
    row = df.iloc[0]
    return {
        "snapshot_id": row["snapshot_id"],
        "run_label": row["run_label"],
        "snapshot_created_at": "" if pd.isna(row["snapshot_created_at"]) else str(row["snapshot_created_at"]),
        "update_cycle": row["update_cycle"],
        "load_status": row["load_status"],
        "db_loaded_at": "" if pd.isna(row["db_loaded_at"]) else str(row["db_loaded_at"]),
    }


def fetch_table_counts(conn, schema_name: str, snapshot_id: str) -> dict:
    counts = {}
    for item in DB_CONFIG["tables"]:
        table_name = item["table"]
        df = query_dataframe(
            conn,
            f"select count(*)::bigint as row_count from {schema_name}.{table_name} where snapshot_id = %(snapshot_id)s",
            {"snapshot_id": snapshot_id},
        )
        counts[table_name] = int(df.iloc[0]["row_count"])
    return counts


def fetch_pool_totals(conn, schema_name: str, snapshot_id: str) -> pd.DataFrame:
    df = query_dataframe(
        conn,
        f"""
        select pool_name, count(*)::bigint as member_count
        from {schema_name}.pool_membership_history
        where snapshot_id = %(snapshot_id)s
        group by pool_name
        order by pool_name
        """,
        {"snapshot_id": snapshot_id},
    )
    if df.empty:
        return pd.DataFrame(columns=["pool_name", "member_count"])
    df["member_count"] = pd.to_numeric(df["member_count"], errors="coerce").fillna(0).astype(int)
    return df


def fetch_pool_members(conn, schema_name: str, snapshot_id: str) -> pd.DataFrame:
    df = query_dataframe(
        conn,
        f"""
        select
            pool_name,
            recommended_share_code,
            recommended_share_name,
            member_status,
            master_fund_code,
            master_fund_name
        from {schema_name}.pool_membership_history
        where snapshot_id = %(snapshot_id)s
        """,
        {"snapshot_id": snapshot_id},
    )
    return df.fillna("")


def fetch_review_summary(conn, schema_name: str, snapshot_id: str) -> tuple[pd.DataFrame, dict]:
    df = query_dataframe(
        conn,
        f"""
        select
            priority,
            source_stage,
            task_type,
            count(*)::bigint as task_count
        from {schema_name}.review_task
        where snapshot_id = %(snapshot_id)s
        group by priority, source_stage, task_type
        order by priority, source_stage, task_type
        """,
        {"snapshot_id": snapshot_id},
    )
    if df.empty:
        return pd.DataFrame(columns=["priority", "source_stage", "task_type", "task_count"]), {
            "total_tasks": 0,
            "high_priority_tasks": 0,
        }
    df["task_count"] = pd.to_numeric(df["task_count"], errors="coerce").fillna(0).astype(int)
    total_tasks = int(df["task_count"].sum())
    high_priority_tasks = int(df.loc[df["priority"] == "high", "task_count"].sum())
    return df, {
        "total_tasks": total_tasks,
        "high_priority_tasks": high_priority_tasks,
    }


def fetch_confidence_distribution(conn, schema_name: str, snapshot_id: str) -> pd.DataFrame:
    df = query_dataframe(
        conn,
        f"""
        select confidence_level, count(*)::bigint as object_count
        from {schema_name}.cluster_object_snapshot
        where snapshot_id = %(snapshot_id)s
        group by confidence_level
        order by object_count desc, confidence_level
        """,
        {"snapshot_id": snapshot_id},
    )
    if df.empty:
        return pd.DataFrame(columns=["confidence_level", "object_count"])
    df["object_count"] = pd.to_numeric(df["object_count"], errors="coerce").fillna(0).astype(int)
    return df


def fetch_review_template(conn, schema_name: str, snapshot_id: str) -> pd.DataFrame:
    df = query_dataframe(
        conn,
        f"""
        select
            r.snapshot_id,
            r.task_id,
            r.snapshot_date,
            r.task_type,
            r.task_status,
            r.priority,
            r.source_stage,
            r.object_id,
            r.object_label,
            r.object_family,
            r.object_subgroup,
            r.master_fund_code,
            r.master_fund_name,
            r.confidence_level,
            r.review_reason,
            d.decision_status,
            d.decision_action,
            d.decision_owner,
            d.decision_note,
            d.effective_snapshot_id,
            d.decided_at
        from {schema_name}.review_task r
        left join {schema_name}.review_task_resolution d
          on r.snapshot_id = d.snapshot_id
         and r.task_id = d.task_id
        where r.snapshot_id = %(snapshot_id)s
        order by
            case r.priority when 'high' then 0 when 'medium' then 1 else 2 end,
            r.source_stage,
            coalesce(r.object_id, ''),
            r.task_id
        """,
        {"snapshot_id": snapshot_id},
    )
    if df.empty:
        return pd.DataFrame(columns=CONTROL_CONFIG["review_decision"]["export_columns"])
    for col in ["decision_status", "decision_action", "decision_owner", "decision_note", "effective_snapshot_id"]:
        if col in df.columns:
            df[col] = df[col].fillna("")
    if "decided_at" in df.columns:
        df["decided_at"] = df["decided_at"].fillna("").astype(str).replace("NaT", "")
    return df[CONTROL_CONFIG["review_decision"]["export_columns"]].copy()


def build_pool_changes(current_df: pd.DataFrame, previous_df: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "pool_name",
        "recommended_share_code",
        "change_type",
        "current_recommended_share_name",
        "previous_recommended_share_name",
        "current_member_status",
        "previous_member_status",
        "current_master_fund_code",
        "previous_master_fund_code",
        "current_master_fund_name",
        "previous_master_fund_name",
    ]
    if previous_df.empty:
        return pd.DataFrame(columns=columns)

    merged = current_df.merge(
        previous_df,
        on=["pool_name", "recommended_share_code"],
        how="outer",
        suffixes=("_current", "_previous"),
        indicator=True,
    )
    merged["change_type"] = merged["_merge"].map(
        {
            "left_only": "added",
            "right_only": "removed",
            "both": "retained",
        }
    ).astype(object)
    both_mask = merged["_merge"] == "both"
    status_changed = both_mask & (
        (merged["member_status_current"].fillna("") != merged["member_status_previous"].fillna(""))
        | (merged["master_fund_code_current"].fillna("") != merged["master_fund_code_previous"].fillna(""))
    )
    merged.loc[status_changed, "change_type"] = "status_changed"
    merged = merged[merged["change_type"] != "retained"].copy()
    if merged.empty:
        return pd.DataFrame(columns=columns)
    out = pd.DataFrame(
        {
            "pool_name": merged["pool_name"].fillna(""),
            "recommended_share_code": merged["recommended_share_code"].fillna(""),
            "change_type": merged["change_type"].fillna(""),
            "current_recommended_share_name": merged["recommended_share_name_current"].fillna(""),
            "previous_recommended_share_name": merged["recommended_share_name_previous"].fillna(""),
            "current_member_status": merged["member_status_current"].fillna(""),
            "previous_member_status": merged["member_status_previous"].fillna(""),
            "current_master_fund_code": merged["master_fund_code_current"].fillna(""),
            "previous_master_fund_code": merged["master_fund_code_previous"].fillna(""),
            "current_master_fund_name": merged["master_fund_name_current"].fillna(""),
            "previous_master_fund_name": merged["master_fund_name_previous"].fillna(""),
        }
    )
    return out.sort_values(["pool_name", "change_type", "recommended_share_code"]).reset_index(drop=True)


def build_alert_rows(
    current_snapshot_id: str,
    current_review_summary: dict,
    current_pool_totals: pd.DataFrame,
    previous_review_summary: dict | None,
    previous_pool_totals: pd.DataFrame | None,
) -> pd.DataFrame:
    rows: list[dict] = []
    rules = CONTROL_CONFIG["alert_rules"]

    def add_alert(
        alert_code: str,
        alert_object: str,
        alert_severity: str,
        metric_name: str,
        current_value: float | int | None,
        previous_value: float | int | None,
        threshold_value: float | int | None,
        alert_message: str,
    ) -> None:
        delta_value = None
        if previous_value is not None and current_value is not None:
            delta_value = float(current_value) - float(previous_value)
        rows.append(
            {
                "snapshot_id": current_snapshot_id,
                "alert_code": alert_code,
                "alert_object": alert_object,
                "alert_severity": alert_severity,
                "alert_status": "open",
                "metric_name": metric_name,
                "current_value": None if current_value is None else float(current_value),
                "previous_value": None if previous_value is None else float(previous_value),
                "delta_value": delta_value,
                "threshold_value": None if threshold_value is None else float(threshold_value),
                "alert_message": alert_message,
            }
        )

    total_tasks = current_review_summary["total_tasks"]
    high_priority_tasks = current_review_summary["high_priority_tasks"]
    if total_tasks > rules["review_task_total_warn"]:
        add_alert(
            "review_task_total_warn",
            "__all__",
            "warn",
            "review_task_total",
            total_tasks,
            previous_review_summary["total_tasks"] if previous_review_summary else None,
            rules["review_task_total_warn"],
            f"待复核任务总数达到 {total_tasks}，超过阈值 {rules['review_task_total_warn']}。",
        )
    if high_priority_tasks > rules["high_priority_review_warn"]:
        add_alert(
            "review_task_high_priority_warn",
            "__all__",
            "warn",
            "high_priority_review_task_total",
            high_priority_tasks,
            previous_review_summary["high_priority_tasks"] if previous_review_summary else None,
            rules["high_priority_review_warn"],
            f"高优先级待复核任务达到 {high_priority_tasks}，超过阈值 {rules['high_priority_review_warn']}。",
        )

    if previous_review_summary:
        review_delta = total_tasks - previous_review_summary["total_tasks"]
        if abs(review_delta) > rules["review_task_delta_warn"]:
            add_alert(
                "review_task_delta_warn",
                "__all__",
                "warn",
                "review_task_delta",
                total_tasks,
                previous_review_summary["total_tasks"],
                rules["review_task_delta_warn"],
                f"待复核任务较上一期变动 {review_delta}，超过阈值 {rules['review_task_delta_warn']}。",
            )
    else:
        add_alert(
            "no_previous_snapshot_info",
            "__all__",
            "info",
            "previous_snapshot",
            None,
            None,
            None,
            "当前没有上一期已加载快照，监控先按基线模式输出。",
        )

    if previous_pool_totals is not None and not previous_pool_totals.empty:
        current_map = current_pool_totals.set_index("pool_name")["member_count"].to_dict()
        previous_map = previous_pool_totals.set_index("pool_name")["member_count"].to_dict()
        all_pools = sorted(set(current_map) | set(previous_map))
        for pool_name in all_pools:
            rule = rules["pool_member_change"].get(pool_name)
            if not rule:
                continue
            current_count = int(current_map.get(pool_name, 0))
            previous_count = int(previous_map.get(pool_name, 0))
            delta = current_count - previous_count
            ratio = abs(delta) / max(previous_count, 1)
            if abs(delta) > rule["absolute_warn"] or ratio > rule["ratio_warn"]:
                add_alert(
                    "pool_member_change_warn",
                    pool_name,
                    "warn",
                    "pool_member_count",
                    current_count,
                    previous_count,
                    rule["absolute_warn"],
                    (
                        f"{pool_name} 成员数由 {previous_count} 变为 {current_count}，"
                        f"变动 {delta}，相对变动 {ratio:.2%}。"
                    ),
                )

    columns = [
        "snapshot_id",
        "alert_code",
        "alert_object",
        "alert_severity",
        "alert_status",
        "metric_name",
        "current_value",
        "previous_value",
        "delta_value",
        "threshold_value",
        "alert_message",
    ]
    return pd.DataFrame(rows, columns=columns)


def write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")


def write_json(payload: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def upsert_monitor_alerts(conn, schema_name: str, snapshot_id: str, alerts_df: pd.DataFrame) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("delete from {}.monitor_alert_event where snapshot_id = %s").format(sql.Identifier(schema_name)),
            (snapshot_id,),
        )
        for _, row in alerts_df.iterrows():
            cur.execute(
                sql.SQL(
                    """
                    insert into {}.monitor_alert_event (
                        snapshot_id,
                        alert_code,
                        alert_object,
                        alert_severity,
                        alert_status,
                        metric_name,
                        current_value,
                        previous_value,
                        delta_value,
                        threshold_value,
                        alert_message
                    )
                    values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """
                ).format(sql.Identifier(schema_name)),
                (
                    row["snapshot_id"],
                    row["alert_code"],
                    row["alert_object"],
                    row["alert_severity"],
                    row["alert_status"],
                    row["metric_name"],
                    row["current_value"],
                    row["previous_value"],
                    row["delta_value"],
                    row["threshold_value"],
                    row["alert_message"],
                ),
            )


def main():
    args = parse_args()
    schema_name = DB_CONFIG["schema"]
    schema_sql_path = ROOT / DB_CONFIG["schema_sql"]
    run_dir = resolve_run_dir(args.run_dir)
    snapshot_id, db_load_manifest = resolve_snapshot_id(run_dir, args.snapshot_id, schema_name)

    monitor_dir = run_dir / "monitor"
    review_dir = run_dir / "review"
    output_files = CONTROL_CONFIG["output_files"]
    summary_path = monitor_dir / output_files["summary"]
    alerts_path = monitor_dir / output_files["alerts"]
    pool_changes_path = monitor_dir / output_files["pool_changes"]
    review_template_path = review_dir / output_files["review_template"]

    with psycopg2.connect(ALPHADB_URL) as conn:
        # Schema is checked by the maintenance planner; migrations are explicit.
        current_snapshot = fetch_snapshot_meta(conn, schema_name, snapshot_id)
        previous_snapshot_id = fetch_previous_snapshot_id(conn, schema_name, snapshot_id)
        previous_snapshot = (
            fetch_snapshot_meta(conn, schema_name, previous_snapshot_id) if previous_snapshot_id else None
        )

        table_counts = fetch_table_counts(conn, schema_name, snapshot_id)
        current_pool_totals = fetch_pool_totals(conn, schema_name, snapshot_id)
        current_pool_members = fetch_pool_members(conn, schema_name, snapshot_id)
        review_summary_df, review_summary = fetch_review_summary(conn, schema_name, snapshot_id)
        confidence_df = fetch_confidence_distribution(conn, schema_name, snapshot_id)
        review_template_df = fetch_review_template(conn, schema_name, snapshot_id)

        previous_pool_totals = pd.DataFrame(columns=["pool_name", "member_count"])
        previous_pool_members = pd.DataFrame(columns=current_pool_members.columns)
        previous_review_summary = None
        if previous_snapshot_id:
            previous_pool_totals = fetch_pool_totals(conn, schema_name, previous_snapshot_id)
            previous_pool_members = fetch_pool_members(conn, schema_name, previous_snapshot_id)
            _, previous_review_summary = fetch_review_summary(conn, schema_name, previous_snapshot_id)

        pool_changes_df = build_pool_changes(current_pool_members, previous_pool_members)
        alerts_df = build_alert_rows(
            current_snapshot_id=snapshot_id,
            current_review_summary=review_summary,
            current_pool_totals=current_pool_totals,
            previous_review_summary=previous_review_summary,
            previous_pool_totals=previous_pool_totals,
        )
        upsert_monitor_alerts(conn, schema_name, snapshot_id, alerts_df)
        conn.commit()

    summary_payload = {
        "generated_at": datetime.now().isoformat(),
        "schema": schema_name,
        "run_dir": str(run_dir),
        "snapshot": current_snapshot,
        "previous_snapshot": previous_snapshot,
        "db_load_manifest": db_load_manifest or {},
        "table_counts": table_counts,
        "review_summary": review_summary,
        "review_breakdown": review_summary_df.to_dict("records"),
        "confidence_distribution": confidence_df.to_dict("records"),
        "pool_totals": current_pool_totals.to_dict("records"),
        "pool_change_count": int(len(pool_changes_df)),
        "alert_count": int(len(alerts_df)),
    }

    write_json(summary_payload, summary_path)
    write_csv(alerts_df, alerts_path)
    write_csv(pool_changes_df, pool_changes_path)
    write_csv(review_template_df, review_template_path)

    print(f"snapshot_id={snapshot_id}")
    print(f"run_dir={run_dir}")
    print(f"summary={summary_path}")
    print(f"alerts={alerts_path}")
    print(f"pool_changes={pool_changes_path}")
    print(f"review_template={review_template_path}")
    print(f"alert_count={len(alerts_df)}")
    print(f"review_task_count={review_summary['total_tasks']}")


if __name__ == "__main__":
    main()
