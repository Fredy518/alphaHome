import argparse
import csv
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

from .config_loader import ROOT, load_json_config


CONFIG = load_json_config("db/landing.json")
ALPHADB_URL = os.environ["ALPHADB_URL"]


def parse_args():
    parser = argparse.ArgumentParser(description="Load off-exchange standardized snapshot CSVs into alphadb.")
    parser.add_argument(
        "--run-dir",
        default=os.environ.get("PIPELINE_RUN_DIR"),
        help="Pipeline run directory. Defaults to PIPELINE_RUN_DIR or the latest snapshotized run.",
    )
    parser.add_argument(
        "--snapshot-dir",
        default=None,
        help="Explicit snapshot directory. Defaults to <run-dir>/snapshots.",
    )
    parser.add_argument(
        "--snapshot-id",
        default=None,
        help="Snapshot id override. Defaults to manifest snapshot_id or run-dir name.",
    )
    parser.add_argument(
        "--update-cycle",
        default=os.environ.get("PIPELINE_UPDATE_CYCLE"),
        help="Optional cycle label such as monthly, quarterly, or full.",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of tables to load. Defaults to all configured tables.",
    )
    return parser.parse_args()


def ensure_exists(path: Path, label: str) -> None:
    if not path.exists():
        raise FileNotFoundError(f"{label} not found: {path}")


def load_json(path: Path) -> dict:
    ensure_exists(path, "json file")
    return json.loads(path.read_text(encoding="utf-8"))


def load_pipeline_manifest(path: Path, run_dir: Path) -> dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {
        "run_label": os.environ.get("PIPELINE_RUN_LABEL", run_dir.name),
        "root": str(ROOT),
        "created_at": datetime.now().isoformat(),
        "stage_order": [],
        "skip_copy": None,
        "stages": [],
        "manifest_pending": True,
    }


def find_latest_snapshot_run_dir() -> Path:
    search_roots = [ROOT / "artifacts" / "offfund" / "pipeline_runs"]
    candidates = []
    for run_root in search_roots:
        if not run_root.exists():
            continue
        candidates.extend(
            path
            for path in run_root.iterdir()
            if path.is_dir() and (path / "snapshots" / "standard_snapshot_manifest.json").exists()
        )
    if not candidates:
        raise FileNotFoundError(
            "no pipeline run with snapshots found under artifacts/offfund/pipeline_runs"
        )
    return max(candidates, key=lambda item: item.stat().st_mtime)


def resolve_paths(args) -> tuple[Path, Path]:
    run_dir = Path(args.run_dir) if args.run_dir else find_latest_snapshot_run_dir()
    snapshot_dir = Path(args.snapshot_dir) if args.snapshot_dir else run_dir / "snapshots"
    ensure_exists(run_dir, "run_dir")
    ensure_exists(snapshot_dir, "snapshot_dir")
    return run_dir, snapshot_dir


def read_csv_header(path: Path) -> list[str]:
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        return next(reader)


def execute_schema_sql(conn, path: Path) -> None:
    ensure_exists(path, "schema sql")
    with conn.cursor() as cur:
        cur.execute(path.read_text(encoding="utf-8"))


def upsert_pipeline_run(conn, schema_name: str, table_name: str, run_label: str, run_dir: Path, manifest: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.{} (
                    run_label,
                    root_path,
                    run_dir,
                    created_at,
                    stage_order,
                    skip_copy,
                    pipeline_manifest,
                    db_loaded_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (run_label) DO UPDATE SET
                    root_path = EXCLUDED.root_path,
                    run_dir = EXCLUDED.run_dir,
                    created_at = EXCLUDED.created_at,
                    stage_order = EXCLUDED.stage_order,
                    skip_copy = EXCLUDED.skip_copy,
                    pipeline_manifest = EXCLUDED.pipeline_manifest,
                    db_loaded_at = now()
                """
            ).format(sql.Identifier(schema_name), sql.Identifier(table_name)),
            (
                run_label,
                manifest.get("root", str(ROOT)),
                str(run_dir.absolute()),
                manifest.get("created_at", datetime.now().isoformat()),
                Json(manifest.get("stage_order", [])),
                bool(manifest.get("skip_copy", False)),
                Json(manifest),
            ),
        )


def upsert_snapshot_batch(
    conn,
    schema_name: str,
    table_name: str,
    snapshot_id: str,
    run_label: str,
    snapshot_dir: Path,
    manifest: dict,
    update_cycle: str | None,
    load_status: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.{} (
                    snapshot_id,
                    run_label,
                    snapshot_dir,
                    snapshot_created_at,
                    update_cycle,
                    source_files,
                    snapshot_manifest,
                    load_status,
                    db_loaded_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (snapshot_id) DO UPDATE SET
                    run_label = EXCLUDED.run_label,
                    snapshot_dir = EXCLUDED.snapshot_dir,
                    snapshot_created_at = EXCLUDED.snapshot_created_at,
                    update_cycle = EXCLUDED.update_cycle,
                    source_files = EXCLUDED.source_files,
                    snapshot_manifest = EXCLUDED.snapshot_manifest,
                    load_status = EXCLUDED.load_status,
                    db_loaded_at = now()
                """
            ).format(sql.Identifier(schema_name), sql.Identifier(table_name)),
            (
                snapshot_id,
                run_label,
                str(snapshot_dir.absolute()),
                manifest.get("created_at"),
                update_cycle,
                Json(manifest.get("source_files", {})),
                Json(manifest),
                load_status,
            ),
        )


def upsert_load_audit(
    conn,
    schema_name: str,
    table_name: str,
    snapshot_id: str,
    target_table: str,
    expected_row_count: int | None,
    loaded_row_count: int | None,
    load_strategy: str,
    status: str,
    started_at: datetime,
    error_message: str | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL(
                """
                INSERT INTO {}.{} (
                    snapshot_id,
                    table_name,
                    expected_row_count,
                    loaded_row_count,
                    load_strategy,
                    status,
                    error_message,
                    load_started_at,
                    load_finished_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (snapshot_id, table_name) DO UPDATE SET
                    expected_row_count = EXCLUDED.expected_row_count,
                    loaded_row_count = EXCLUDED.loaded_row_count,
                    load_strategy = EXCLUDED.load_strategy,
                    status = EXCLUDED.status,
                    error_message = EXCLUDED.error_message,
                    load_started_at = EXCLUDED.load_started_at,
                    load_finished_at = EXCLUDED.load_finished_at
                """
            ).format(sql.Identifier(schema_name), sql.Identifier(table_name)),
            (
                snapshot_id,
                target_table,
                expected_row_count,
                loaded_row_count,
                load_strategy,
                status,
                error_message,
                started_at,
                datetime.now(),
            ),
        )


def load_one_table(conn, schema_name: str, snapshot_id: str, table_spec: dict, file_path: Path) -> int:
    table_name = table_spec["table"]
    if table_spec["load_strategy"] != "delete_insert_by_snapshot":
        raise ValueError(f"unsupported load_strategy for {table_name}: {table_spec['load_strategy']}")

    columns = read_csv_header(file_path)
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("DELETE FROM {}.{} WHERE snapshot_id = %s").format(
                sql.Identifier(schema_name),
                sql.Identifier(table_name),
            ),
            (snapshot_id,),
        )
        copy_sql = sql.SQL("COPY {}.{} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
            sql.Identifier(schema_name),
            sql.Identifier(table_name),
            sql.SQL(", ").join(sql.Identifier(col) for col in columns),
        )
        with file_path.open("r", encoding="utf-8-sig", newline="") as fh:
            cur.copy_expert(copy_sql.as_string(conn), fh)
        cur.execute(
            sql.SQL("SELECT count(*) FROM {}.{} WHERE snapshot_id = %s").format(
                sql.Identifier(schema_name),
                sql.Identifier(table_name),
            ),
            (snapshot_id,),
        )
        return cur.fetchone()[0]


def write_manifest(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def main():
    args = parse_args()
    run_dir, snapshot_dir = resolve_paths(args)

    manifest_files = CONFIG["manifest_files"]
    pipeline_manifest_path = run_dir / manifest_files["pipeline"]
    snapshot_manifest_path = run_dir / manifest_files["snapshot"]
    db_load_manifest_path = run_dir / manifest_files["db_load"]
    schema_sql_path = ROOT / CONFIG["schema_sql"]
    schema_name = CONFIG["schema"]

    pipeline_manifest = load_pipeline_manifest(pipeline_manifest_path, run_dir)
    snapshot_manifest = load_json(snapshot_manifest_path)
    snapshot_id = args.snapshot_id or snapshot_manifest.get("snapshot_id") or run_dir.name
    run_label = pipeline_manifest.get("run_label", run_dir.name)
    table_manifest = {item["table"]: item for item in snapshot_manifest.get("tables", [])}
    metadata_tables = CONFIG["metadata_tables"]
    configured_tables = CONFIG["tables"]
    if args.tables:
        requested = set(args.tables)
        table_specs = [item for item in configured_tables if item["table"] in requested]
        missing = sorted(requested - {item["table"] for item in table_specs})
        if missing:
            raise ValueError(f"unknown tables requested: {missing}")
    else:
        table_specs = configured_tables

    load_results = []
    started_at = datetime.now()

    with psycopg2.connect(ALPHADB_URL) as conn:
        # Schema is checked by the maintenance planner; migrations are explicit.
        upsert_pipeline_run(
            conn=conn,
            schema_name=schema_name,
            table_name=metadata_tables["pipeline_run"],
            run_label=run_label,
            run_dir=run_dir,
            manifest=pipeline_manifest,
        )
        upsert_snapshot_batch(
            conn=conn,
            schema_name=schema_name,
            table_name=metadata_tables["snapshot_batch"],
            snapshot_id=snapshot_id,
            run_label=run_label,
            snapshot_dir=snapshot_dir,
            manifest=snapshot_manifest,
            update_cycle=args.update_cycle,
            load_status="loading",
        )

        # Publish the entire snapshot atomically.

        try:
            for table_spec in table_specs:
                table_name = table_spec["table"]
                file_path = snapshot_dir / table_spec["file"]
                ensure_exists(file_path, f"snapshot table file for {table_name}")
                table_started_at = datetime.now()
                expected_row_count = table_manifest.get(table_name, {}).get("row_count")
                row_count = load_one_table(conn, schema_name, snapshot_id, table_spec, file_path)
                upsert_load_audit(
                    conn=conn,
                    schema_name=schema_name,
                    table_name=metadata_tables["snapshot_load_audit"],
                    snapshot_id=snapshot_id,
                    target_table=table_name,
                    expected_row_count=expected_row_count,
                    loaded_row_count=row_count,
                    load_strategy=table_spec["load_strategy"],
                    status="loaded",
                    started_at=table_started_at,
                )
                if expected_row_count != row_count:
                    raise ValueError(f"row count mismatch: {table_name}")
                load_results.append(
                    {
                        "table": table_name,
                        "file": str(file_path),
                        "expected_row_count": expected_row_count,
                        "loaded_row_count": row_count,
                        "status": "loaded",
                    }
                )
        except Exception as exc:
            conn.rollback()
            # No partial metadata or data survive a failed publication.
            write_manifest(
                db_load_manifest_path,
                {
                    "snapshot_id": snapshot_id,
                    "schema": schema_name,
                    "run_label": run_label,
                    "started_at": started_at.isoformat(),
                    "finished_at": datetime.now().isoformat(),
                    "status": "failed",
                    "results": load_results,
                    "error": str(exc),
                },
            )
            raise

        upsert_snapshot_batch(
            conn=conn,
            schema_name=schema_name,
            table_name=metadata_tables["snapshot_batch"],
            snapshot_id=snapshot_id,
            run_label=run_label,
            snapshot_dir=snapshot_dir,
            manifest=snapshot_manifest,
            update_cycle=args.update_cycle,
            load_status="loaded",
        )
        conn.commit()

    payload = {
        "snapshot_id": snapshot_id,
        "schema": schema_name,
        "run_label": run_label,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now().isoformat(),
        "status": "loaded",
        "results": load_results,
    }
    write_manifest(db_load_manifest_path, payload)
    print(f"snapshot_id={snapshot_id}")
    print(f"schema={schema_name}")
    print(f"db_load_manifest={db_load_manifest_path}")
    for item in load_results:
        print(f"{item['table']}={item['loaded_row_count']}")


if __name__ == "__main__":
    main()
