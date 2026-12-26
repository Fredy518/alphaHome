"""Plan, apply and register the production SQL migration chain."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys

import psycopg2
from psycopg2 import sql as pg_sql

from alphahome.common.run_models import fingerprint, target_fingerprint

ROOT = Path(__file__).resolve().parent / "migrations"
LEDGER = "alphahome_admin.production_migration"
IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)?$")
LEDGER_SQL = """
CREATE SCHEMA IF NOT EXISTS alphahome_admin;
CREATE TABLE IF NOT EXISTS alphahome_admin.production_migration (
    migration_id text PRIMARY KEY,
    checksum text NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
    method text NOT NULL CHECK (method IN ('applied','adopted')),
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reference_hash text
);
"""
CHECKS = {
    "financial_key": """SELECT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conrelid='tinysoft.fina_pit_ext'::regclass AND contype='p'
          AND pg_get_constraintdef(oid) IN (
            'PRIMARY KEY (ts_code, trade_date, finance_source, metric_name)',
            'PRIMARY KEY (ts_code, trade_date, finance_source, metric_name, report_date)'))
        AND NOT EXISTS (SELECT 1 FROM tinysoft.fina_pit_ext WHERE report_date IS NULL)""",
    "financial_key_done": """SELECT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conrelid='tinysoft.fina_pit_ext'::regclass AND contype='p'
          AND pg_get_constraintdef(oid) =
              'PRIMARY KEY (ts_code, trade_date, finance_source, metric_name, report_date)')""",
    "issuer_balance_seed": """SELECT count(*) = 4 FROM pit.verified_issuer_balance
       WHERE (ts_code,end_date,ann_date) IN (
         ('000040.SZ', DATE '2024-03-31', DATE '2024-07-05'),
         ('000413.SZ', DATE '2024-03-31', DATE '2024-07-05'),
         ('300630.SZ', DATE '2024-03-31', DATE '2024-07-05'),
         ('600190.SH', DATE '2024-06-30', DATE '2024-11-01'))""",
    "fttm_materialized": """SELECT relkind='m' FROM pg_class
         WHERE oid='features.mv_industry_earnings_observation_monthly'::regclass""",
    "fttm_flags": """SELECT NOT EXISTS (
       SELECT 1 FROM (
         SELECT obs_date,revision_version,revision_rate,is_revision_eligible,revision_quality_reasons
         FROM pit.pit_index_fttm_monthly UNION ALL
         SELECT obs_date,revision_version,revision_rate,is_revision_eligible,revision_quality_reasons
         FROM pit.pit_industry_fttm_monthly) f
       WHERE revision_version='common_stock_org_decomp_v1'
         AND extract(month FROM obs_date)=1 AND revision_rate IS NOT NULL
         AND (is_revision_eligible IS DISTINCT FROM false
              OR NOT coalesce(revision_quality_reasons,'[]'::jsonb) ? 'year_roll_unobservable_v1'))""",
    "index_dates": """SELECT NOT EXISTS (
         SELECT 1 FROM wind.index_ftm_universe u LEFT JOIN rawdata.index_basic b USING(ts_code)
         GROUP BY u.ts_code HAVING count(b.ts_code)<>1 OR count(b.list_date)<>1)""",
    "index_dates_done": """SELECT EXISTS (SELECT 1 FROM wind.index_ftm_universe)
       AND NOT EXISTS (SELECT 1 FROM wind.index_ftm_universe WHERE published_on IS NULL)""",
    "mapping_conflict": "SELECT to_regclass('tushare.index_ftm_monthly') IS NULL",
    "shared_p0_constraints": """SELECT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conrelid='wind.p0_observation'::regclass
          AND conname='p0_observation_check2' AND contype='c' AND convalidated)""",
    "global_template": """SELECT (
        SELECT count(*)=3 FROM wind.p0_definition WHERE profile='global_value'
          AND code='SPX.GI' AND field IN ('pe_ttm','pb_lf','dividendyield2') AND api='WSS')
        AND EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='wind.p0_definition'::regclass
                    AND conname='p0_definition_profile_check' AND convalidated)
        AND (SELECT count(*)=2 FROM pg_constraint WHERE conrelid='wind.p0_request'::regclass
             AND conname IN ('p0_direct_only','p0_request_check1') AND convalidated)""",
    "p0_dictionary": """SELECT count(*) = 21 AND count(*) FILTER (WHERE profile='bond_risk')=4
       AND count(*) FILTER (WHERE profile='global_value')=6
       AND count(*) FILTER (WHERE profile='credit_curve')=6
       AND count(*) FILTER (WHERE profile='macro_month')=5
       FROM wind.p0_definition WHERE profile IN ('bond_risk','global_value','credit_curve','macro_month')""",
    "global_dictionary": """SELECT count(*) FILTER (WHERE profile='global_value_ext')=9
       AND count(*) FILTER (WHERE profile='global_value_jp')=3 FROM wind.p0_definition""",
    "credit_constraint": """SELECT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='wind.p0_observation'::regclass
        AND conname='p0_source_time' AND contype='c' AND convalidated)""",
    "pit_forecast_proxy_column": """SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema='pit' AND table_name='pit_income_quarterly'
          AND column_name='forecast_proxy_fields')""",
    "issuer_attempt_outcome_columns": """SELECT count(*) = 3 FROM information_schema.columns
        WHERE table_schema='issuer' AND table_name='valuation_attempt'
          AND column_name IN ('outcome', 'observed_as_of', 'completed_at')""",
}


class MigrationError(RuntimeError):
    """A migration plan or validated precondition failed."""


def load_registry(root=ROOT):
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if manifest["version"] != 1:
        raise MigrationError("Unsupported migration manifest")
    registry = {}
    files = set()
    for item in manifest["migrations"]:
        name, filename = item["id"], item["file"]
        if (
            name in registry
            or filename in files
            or not re.fullmatch(r"\d{8}_[a-z0-9_]+\.sql", filename)
        ):
            raise MigrationError("Duplicate migration or invalid SQL filename")
        files.add(filename)
        for ident in [name, *item["creates"], *item["touches"], *item["requires"]]:
            if not IDENTIFIER.fullmatch(ident):
                raise MigrationError(f"Invalid identifier in {name}")
        for key in (item["pre"], item["verify"]):
            if key is not None and key not in CHECKS:
                raise MigrationError(f"Unknown check in {name}")
        payload = (root / filename).read_bytes()
        item["checksum"] = fingerprint(
            {
                "manifest": item,
                "sql_sha256": hashlib.sha256(payload).hexdigest(),
                "checks": {
                    key: CHECKS[item[key]] for key in ("pre", "verify") if item[key]
                },
            }
        )
        item["sql"] = payload.decode("utf-8-sig")
        registry[name] = item
    if files != {path.name for path in root.glob("*.sql")}:
        raise MigrationError("SQL files and the registered manifest differ")
    ordered(registry)
    return registry


def ordered(registry, targets=None):
    completed = {}
    visiting = set()

    def visit(name):
        if name in completed:
            return
        if name in visiting:
            raise MigrationError(f"Cyclic migration dependency at {name}")
        if name not in registry:
            raise MigrationError(f"Unknown migration: {name}")
        visiting.add(name)
        for dependency in registry[name]["depends_on"]:
            visit(dependency)
        completed[name] = registry[name]
        visiting.remove(name)

    for name in targets or registry:
        visit(name)
    return list(completed.values())


def scalar(q, sql, args=None):
    q.execute(sql, args)
    row = q.fetchone()
    return row[0] if row else None


def exists(q, relation):
    return bool(scalar(q, "SELECT to_regclass(%s) IS NOT NULL", (relation,)))


def registry_state(q, registry):
    if not exists(q, LEDGER):
        return {}
    q.execute(f"SELECT migration_id,checksum FROM {LEDGER}")
    applied = dict(q.fetchall())
    for name, checksum in applied.items():
        if name not in registry or registry[name]["checksum"] != checksum:
            raise MigrationError(f"Unrecognized migration or checksum mismatch: {name}")
        if any(dep not in applied for dep in registry[name]["depends_on"]):
            raise MigrationError(
                f"Applied migration with missing recorded dependency: {name}"
            )
    return applied


def prerequisites(q, steps):
    blockers = []
    for item in steps:
        for relation, expected_columns in item["requires"].items():
            if not exists(q, relation):
                blockers.append(f"{item['id']}: missing relation {relation}")
                continue
            q.execute(
                """SELECT attname FROM pg_attribute
                         WHERE attrelid=to_regclass(%s) AND attnum>0 AND NOT attisdropped""",
                (relation,),
            )
            missing = set(expected_columns) - {row[0] for row in q.fetchall()}
            if missing:
                blockers.append(
                    f"{item['id']}: missing columns {relation}({','.join(sorted(missing))})"
                )
    return blockers


def shape(q, relation):
    """Hash relation shape, excluding row contents, owners and installation OIDs."""
    kind = scalar(
        q, "SELECT relkind FROM pg_class WHERE oid=to_regclass(%s)", (relation,)
    )
    if kind is None:
        raise MigrationError(f"Missing managed relation: {relation}")
    q.execute(
        """
        SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
               a.attidentity,a.attgenerated,pg_get_expr(d.adbin,d.adrelid)
        FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
        WHERE a.attrelid=to_regclass(%s) AND a.attnum>0 AND NOT a.attisdropped
        ORDER BY a.attnum
    """,
        (relation,),
    )
    columns = q.fetchall()
    q.execute(
        """SELECT conname,convalidated,pg_get_constraintdef(oid) FROM pg_constraint
                 WHERE conrelid=to_regclass(%s) ORDER BY conname""",
        (relation,),
    )
    constraints = q.fetchall()
    definition = (
        scalar(q, "SELECT pg_get_viewdef(to_regclass(%s))", (relation,))
        if kind in ("v", "m")
        else None
    )
    return fingerprint(
        {
            "kind": kind,
            "columns": columns,
            "constraints": constraints,
            "definition": definition,
        }
    )


def managed_shape(q, relation):
    # These views project columns from external domains. The foundation DDL
    # intentionally permits different source typmods, casts and extra G fields.
    if relation in {
        "factors.g_factor_quality", "wind.index_ftm_coverage",
        "wind.monthly_history", "wind.p0_credit_spread_bp",
    }:
        q.execute("""
            SELECT a.attname, t.typcategory FROM pg_attribute a
            JOIN pg_class c ON c.oid=a.attrelid
            JOIN pg_type t ON a.atttypid=t.oid
            WHERE c.oid=to_regclass(%s) AND c.relkind='v' AND a.attnum>0
                  AND NOT a.attisdropped ORDER BY a.attnum
        """, (relation,))
        columns = q.fetchall()
        return fingerprint(columns[-7:] if relation == "factors.g_factor_quality" else columns)
    return shape(q, relation)


def structural_blockers(q, registry, steps, applied, catalog):
    """Validate the last installed writer of each object, not historical data."""
    active = {item["id"] for item in steps} & set(applied)
    expected = {}
    for item in ordered(registry):
        name = item["id"]
        if name not in applied:
            continue
        if name not in catalog or not set(item["creates"]) <= catalog[name].keys():
            raise MigrationError(f"Missing structural contract for {name}")
        expected.update(catalog[name])
    blockers = []
    for relation in sorted(managed_relations(steps) & expected.keys()):
        if not exists(q, relation) or managed_shape(q, relation) != expected[relation]:
            blockers.append(f"Recorded structure differs: {relation}")
    # These two alterations are on source-domain tables. Check only the
    # contract owned by this runner, not unrelated columns in the host table.
    if "pit_forecast_proxy_fields" in active and not scalar(q, """
        SELECT EXISTS (SELECT 1 FROM pg_attribute
          WHERE attrelid=to_regclass('pit.pit_income_quarterly')
            AND attname='forecast_proxy_fields' AND NOT attisdropped
            AND format_type(atttypid,atttypmod)='character varying(32)')
    """):
        blockers.append("Recorded structure differs: pit.pit_income_quarterly.forecast_proxy_fields")
    if "tinysoft_financial_period" in active and (
        not exists(q, "tinysoft.fina_pit_ext") or not scalar(q, CHECKS["financial_key_done"])
    ):
        blockers.append("Recorded structure differs: tinysoft.fina_pit_ext primary key")
    return blockers


def check(q, item, phase):
    name = item[phase]
    if name and scalar(q, CHECKS[name]) is not True:
        raise MigrationError(f"{item['id']}: {phase} check {name} failed")


def reference_evidence(q, steps):
    version = int(scalar(q, "SHOW server_version_num")) // 10000
    for item in steps:
        check(q, item, "verify")
    relations = managed_relations(steps)
    return {
        "version": 1,
        "pg_major": version,
        "migrations": {m["id"]: m["checksum"] for m in steps},
        "relations": {relation: shape(q, relation) for relation in sorted(relations)},
    }


def managed_relations(steps):
    return {
        relation
        for item in steps
        for key in ("creates", "touches")
        for relation in item[key]
    }


def index_scope_has_dates(q, scope_sql):
    # The audited initial universe is a literal VALUES block. Read its codes
    # before running DDL, rather than waiting for the coverage ALTER TABLE.
    values = scope_sql.split("INSERT INTO wind.index_ftm_universe VALUES", 1)[1].split(
        ";", 1
    )[0]
    codes = re.findall(r"\('([0-9]{6}\.[A-Z]+)',", values)
    if len(codes) != 47 or len(set(codes)) != 47:
        raise MigrationError("Cannot validate the Wind FTM universe seed")
    return (
        scalar(
            q,
            """
        SELECT NOT EXISTS (
            SELECT 1 FROM unnest(%s::text[]) AS u(ts_code)
            LEFT JOIN rawdata.index_basic b USING(ts_code)
            GROUP BY u.ts_code HAVING count(b.ts_code)<>1 OR count(b.list_date)<>1
        )
    """,
            (codes,),
        )
        is True
    )


def plan(q, registry, steps, target, *, reference=None):
    applied = registry_state(q, registry)
    catalog = json.loads((ROOT / "managed_shapes.json").read_text(encoding="utf-8"))
    pending = [m for m in steps if m["id"] not in applied]
    blockers = prerequisites(q, steps)
    blockers.extend(structural_blockers(q, registry, steps, applied, catalog))
    q.execute("""
        SELECT current_database(), pg_is_in_recovery(),
               current_setting('server_version_num')::integer / 10000, oid::text
        FROM pg_database WHERE datname=current_database()
    """)
    database_name, in_recovery, server_major, database_oid = q.fetchone()
    if in_recovery:
        blockers.append("Target is a PostgreSQL replica")
    for item in steps:
        if item["id"] in applied:
            for relation in item["creates"]:
                if not exists(q, relation):
                    blockers.append(
                        f"{item['id']}: recorded object is missing: {relation}"
                    )
    if reference is None:
        for item in pending:
            for relation in item["creates"]:
                if exists(q, relation):
                    blockers.append(
                        f"{item['id']}: unrecorded object {relation}; review legacy baseline"
                    )
            # Check data predicates now when the predecessor is already installed.
            name = item["pre"]
            if (
                not blockers
                and name == "index_dates"
                and "wind_index_ftm_scope" not in applied
            ):
                if not index_scope_has_dates(
                    q, registry["wind_index_ftm_scope"]["sql"]
                ):
                    blockers.append(f"{item['id']}: pre check index_dates failed")
            if (
                not blockers
                and all(dep in applied for dep in item["depends_on"])
                and name
            ):
                if scalar(q, CHECKS[name]) is not True:
                    blockers.append(f"{item['id']}: pre check {name} failed")
    elif not blockers:
        if reference != reference_evidence(q, steps):
            blockers.append(
                "Legacy catalog or registered migration checksums differ from the reference"
            )
    payload = {
        "target": fingerprint({"connection": target, "database_oid": database_oid}),
        "database": database_name,
        "pg_major": server_major,
        "runner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "catalog_sha256": fingerprint(catalog),
        "mode": "adopt" if reference is not None else "apply",
        "status": "blocked" if blockers else "ready",
        "blockers": blockers,
        "steps": [
            {key: m[key] for key in ("id", "depends_on", "checksum", "pre", "verify")}
            for m in steps
        ],
        "applied": sorted(applied),
        "pending": [m["id"] for m in pending],
        "reference_hash": fingerprint(reference) if reference is not None else None,
    }
    payload["plan_hash"] = fingerprint(payload)
    return payload


def transact(conn, registry, targets, mode, target, *, expected=None, reference=None):
    """Serialize all writers and recheck the same plan inside the applying transaction."""
    steps = ordered(registry, targets)
    with conn:
        with conn.cursor() as q:
            q.execute(
                "SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '5min'; SET LOCAL search_path = pg_catalog, public"
            )
            if mode in ("apply", "adopt"):
                q.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('alphahome.production_migration'))"
                )
            if mode == "export":
                applied = registry_state(q, registry)
                if any(m["id"] not in applied for m in steps):
                    raise MigrationError("Reference database lacks recorded migrations")
                selected = {m["id"] for m in steps}
                outside = [registry[name] for name in applied.keys() - selected]
                later_touches = managed_relations(outside) & managed_relations(steps)
                if later_touches:
                    raise MigrationError(
                        "This reference already has out-of-scope changes to selected relations"
                    )
                return reference_evidence(q, steps)
            preview = plan(q, registry, steps, target, reference=reference)
            if mode == "plan":
                return preview
            if preview["status"] != "ready":
                raise MigrationError("; ".join(preview["blockers"]))
            if not expected:
                raise MigrationError("An explicit reviewed plan hash is required")
            if not preview["pending"]:
                return {**preview, "status": "no_op"}
            if expected != preview["plan_hash"]:
                raise MigrationError("Migration plan has changed")
            q.execute(LEDGER_SQL)
            if mode == "apply":
                schemas = {
                    relation.split(".", 1)[0]
                    for item in steps
                    if item["id"] in preview["pending"]
                    for relation in item["creates"]
                }
                for schema in sorted(schemas):
                    if not scalar(
                        q, "SELECT to_regnamespace(%s) IS NOT NULL", (schema,)
                    ):
                        q.execute(
                            pg_sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                                pg_sql.Identifier(schema)
                            )
                        )
            completed = []
            for item in steps:
                name = item["id"]
                if name not in preview["pending"]:
                    continue
                if mode == "apply":
                    try:
                        check(q, item, "pre")
                        q.execute(item["sql"])
                        check(q, item, "verify")
                    except psycopg2.Error as error:
                        raise MigrationError(
                            f"{name}: SQL failed ({error.pgcode or type(error).__name__})"
                        ) from None
                q.execute(
                    f"INSERT INTO {LEDGER}(migration_id,checksum,method,reference_hash) VALUES(%s,%s,%s,%s)",
                    (
                        name,
                        item["checksum"],
                        "applied" if mode == "apply" else "adopted",
                        preview["reference_hash"],
                    ),
                )
                completed.append(name)
            catalog = json.loads((ROOT / "managed_shapes.json").read_text(encoding="utf-8"))
            if fingerprint(catalog) != preview["catalog_sha256"]:
                raise MigrationError("Managed structural contract changed")
            issues = structural_blockers(q, registry, steps, registry_state(q, registry), catalog)
            if issues:
                raise MigrationError("; ".join(issues))
            return {**preview, "status": "success", "completed": completed}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("plan", "apply", "export", "adopt"))
    parser.add_argument(
        "--to",
        action="append",
        help="Select this migration and its dependencies. Repeat to select multiple targets.",
    )
    parser.add_argument("--expected-plan-hash")
    parser.add_argument(
        "--reference",
        type=Path,
        help="Catalog evidence exported by a separately verified reference database.",
    )
    args = parser.parse_args(argv)
    if (args.mode == "adopt" and not args.reference) or (
        args.reference and args.mode not in ("adopt", "plan")
    ):
        parser.error("--reference is required for adopt and can also be used with plan")
    dsn = os.environ.get("ALPHAHOME_MIGRATION_DATABASE_URL")
    if not dsn:
        parser.error("Set ALPHAHOME_MIGRATION_DATABASE_URL to the explicit target")
    try:
        version_fingerprint = target_fingerprint(dsn)
        registry = load_registry()
        reference = (
            json.loads(args.reference.read_text(encoding="utf-8"))
            if args.reference
            else None
        )
        conn = psycopg2.connect(
            dsn, application_name="alphahome_production_migration", connect_timeout=10
        )
        try:
            conn.set_session(readonly=args.mode in ("plan", "export"))
            result = transact(
                conn,
                registry,
                args.to,
                args.mode,
                version_fingerprint,
                expected=args.expected_plan_hash,
                reference=reference,
            )
        finally:
            conn.close()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 1 if result.get("status") == "blocked" else 0
    except (MigrationError, psycopg2.Error, ValueError, OSError) as error:
        message = (
            str(error) if isinstance(error, MigrationError) else type(error).__name__
        )
        print(
            json.dumps({"status": "error", "error": message}, ensure_ascii=False),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
