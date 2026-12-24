"""Install the approved December 2026 P0 package without any Wind requests."""

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from alphahome.common.config_manager import get_database_url  # noqa: E402
from alphahome.fetchers.sources.wind.wind_excel import snapshot_plan  # noqa: E402

DDL = Path(__file__).with_name("migrations") / "20261224_wind_p0.sql"
SEED_HASH = "750221b913605eb5653f54ee97725a95a96e1c5265c4057f1f8162a2834fbafa"
COLUMNS = {
    "definition": "profile,code,field,title,unit,api",
    "observation": "profile,obs_date,code,field,value,unit,source,observed_at",
    "issuer_check": (
        "code,obs_date,wealth,cf_duration,mv_duration,cf_convexity,mv_convexity,"
        "cf_ytm_pct,mv_ytm_pct,term_years,source"
    ),
}
COUNTS = {"bond_risk": 12, "global_value": 21, "credit_curve": 4350, "macro_month": 175}
OBJECTS = [
    f"wind.p0_{t}"
    for t in (*COLUMNS, "request", "coverage", "credit_spread_bp", "macro_vintages")
]
OBJECTS += ["rawdata.p0_observation", "rawdata.p0_definition"]


def read_seed(path):
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != SEED_HASH:
        raise ValueError(
            "Unrecognized release. Only the verified P0 seed is supported."
        )
    with closing(sqlite3.connect(":memory:")) as db:
        db.deserialize(payload)
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        data = {
            t: db.execute(f"SELECT {cols} FROM {t}").fetchall()
            for t, cols in COLUMNS.items()
        }
        for t in ("spread_bp", "macro_vintages"):
            data[t] = db.execute(f"SELECT * FROM {t} ORDER BY obs_date").fetchall()
    expected = {}
    for group in COUNTS:
        plan = snapshot_plan(group, "2026-11-30")
        for c in plan["cells"]:
            expected[(group, c["code"], c["field"])] = (c["unit"], plan["api"])
    found = {(g, c, f): (u, a) for g, c, f, _, u, a in data["definition"]}
    if found != expected or len(found) != 21 or len(data["issuer_check"]) != 10:
        raise ValueError("P0 dictionary or independent control sample mismatch")
    if any(expected[g, c, f][0] != u for g, _, c, f, _, u, _, _ in data["observation"]):
        raise ValueError("P0 unit mismatch")
    return data


def stage_and_insert(cur, table, rows):
    cols = COLUMNS[table]
    target = f"wind.p0_{table}"
    stage = f"seed_{table}"
    cur.execute(
        f"CREATE TEMP TABLE {stage} ON COMMIT DROP AS SELECT {cols} FROM {target} WITH NO DATA"
    )
    execute_values(cur, f"INSERT INTO {stage} VALUES %s", rows, page_size=500)
    cur.execute(
        f"INSERT INTO {target} ({cols}) SELECT * FROM {stage} ON CONFLICT DO NOTHING"
    )
    added = cur.rowcount
    cur.execute(f"SELECT * FROM {stage} EXCEPT SELECT {cols} FROM {target} LIMIT 1")
    if cur.fetchone():
        raise ValueError(f"Conflict in {target}, refusing to change existing data")
    return added


def verify_views(cur, seed):
    checked = {}
    for name, view in (
        ("spread_bp", "credit_spread_bp"),
        ("macro_vintages", "macro_vintages"),
    ):
        cur.execute(f"SELECT * FROM wind.p0_{view}")
        actual = {d.isoformat(): row for d, *row in cur.fetchall()}
        for d, *values in seed[name]:
            if d not in actual or any(
                a is None or abs(float(a) - v) > 1e-7
                for a, v in zip(actual[d], values, strict=True)
            ):
                raise ValueError(
                    f"{view} has a missing or changed benchmark/value on {d}"
                )
        checked[view] = len(seed[name])
    return checked


def install(path, apply_hash=None):
    data = read_seed(path)
    sql = DDL.read_bytes()
    with closing(psycopg2.connect(get_database_url())) as db, db.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout='5s'")
        cur.execute("SET LOCAL statement_timeout='60s'")
        cur.execute(
            "SELECT current_database(),pg_is_in_recovery(),inet_server_addr()::text,inet_server_port()"
        )
        target, replica, address, port = cur.fetchone()
        if target != "alphadb" or replica:
            raise RuntimeError("Expected AlphaDB primary")
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('wind.p0.install'))")
        cur.execute(
            "SELECT to_regclass(n) IS NOT NULL FROM unnest(%s::text[]) n", (OBJECTS,)
        )
        present = [r[0] for r in cur.fetchall()]
        if any(present) and not all(present):
            raise RuntimeError(
                "Incomplete installation or conflicting names, no changes made"
            )
        plan = dict(
            database=target,
            seed=SEED_HASH,
            migration=hashlib.sha256(sql).hexdigest(),
            new_install=not any(present),
            rows=COUNTS,
        )
        digest = hashlib.sha256(
            json.dumps([address, port, plan], sort_keys=True).encode()
        ).hexdigest()
        if apply_hash is not None and apply_hash != digest:
            raise ValueError("Plan changed, rerun the preview")
        if plan["new_install"]:
            cur.execute(sql.decode("utf8"))
        added = {name: stage_and_insert(cur, name, data[name]) for name in COLUMNS}
        cur.execute("SELECT profile,count(*) FROM seed_observation GROUP BY profile")
        if dict(cur.fetchall()) != COUNTS:
            raise ValueError("Unexpected P0 seed size")
        cur.execute("SELECT count(*) FROM seed_observation WHERE observed_at IS NULL")
        unknown = cur.fetchone()[0]
        checked = verify_views(cur, data)
        cur.execute("SELECT count(*) FROM wind.p0_request")
        claims = cur.fetchone()[0]
        if apply_hash is not None:
            db.commit()
        else:
            db.rollback()
        return dict(
            **plan,
            plan_hash=digest,
            committed=apply_hash is not None,
            added=added,
            unknown_time=unknown,
            verified_views=checked,
            request_rows=claims,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite", type=Path)
    parser.add_argument(
        "--apply-plan-hash", help="Commit the exact preview. Otherwise roll back."
    )
    args = parser.parse_args()
    print(
        json.dumps(
            install(args.sqlite, args.apply_plan_hash), ensure_ascii=False, indent=2
        )
    )
