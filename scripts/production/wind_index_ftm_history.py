"""One-off 2025-12 to 2026-11 expansion. Preview by default. Explicit hash for sends and commit."""

from contextlib import closing
from datetime import date
import hashlib
import json
from pathlib import Path
import sys
import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind.index_ftm import (
    CODES,
    BROAD,
    FIELDS,
    get_cells,
    keys_for,
    assemble,
    fingerprint,
    record,
)

ROOT = Path(__file__).resolve().parents[2]
D = ROOT / "artifacts/wind_index_47_20261224"
PILOT = ROOT / "artifacts/wind_index_scope_20261224/Wind_WSS_150.json"
SQL = ROOT / "scripts/production/migrations/20261224_wind_index_ftm_scope.sql"
BASE = {"000300.SH", "801120.SI"}
EXPECTED = set(CODES) - BASE
RAW = "trade_date,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at"
SOURCE_HASH = "bd31d640001c8f5b6d6240f159666a76a3aa8c17362f9461f949fdbd77a9044c"
CAL = """SELECT max(cal_date) FILTER(WHERE is_open=1) AS d FROM rawdata.others_calendar
 WHERE exchange='SSE' AND cal_date BETWEEN '20251201' AND '20261130'
 GROUP BY date_trunc('month',cal_date)
 HAVING count(DISTINCT cal_date)=extract(day from max(cal_date)) ORDER BY 1"""


def guard(ok, reason):
    if not ok:
        raise ValueError(str(reason))


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def retain(name, value):
    path = D / name
    if path.exists():
        guard(read(path) == value, "Changed receipt " + name)
    else:
        record(path, value)


def serial(data):
    return json.loads(json.dumps(data, default=str, allow_nan=False))


def sample():
    obj = read(PILOT)
    rows = obj["rows"]
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    guard(digest == obj["sha256"] == SOURCE_HASH, "changed scope sample")
    cells = [
        dict(r, status="value", error="")
        for r in rows
        if r["trade_date"] == "2026-11-30"
    ]
    guard(len(cells) == 135 and all(r["api"] == "WSS" for r in cells), "cached sample")
    return cells


def baseline(cur):
    cur.execute("""select current_database(),pg_is_in_recovery(),to_regclass('rawdata.index_ftm_monthly') is not null,
        to_regclass('wind.index_ftm_universe') is not null, (select count(*) from wind.index_ftm_monthly_request)""")
    guard(
        cur.fetchone() == ("alphadb", False, True, False, 0),
        "unexpected production state",
    )
    cur.execute(CAL)
    ds = [d for (d,) in cur.fetchall()]
    guard(
        len(ds) == 12 and ds[0] == date(2025, 12, 31) and ds[-1] == date(2026, 11, 30),
        "calendar",
    )
    cur.execute(f"select {RAW},update_time from rawdata.index_ftm_monthly order by 1,2")
    original = cur.fetchall()
    guard(len(original) == 142 and {r[1] for r in original} == BASE, "initial facts")
    keys = {(z[0], z[1]) for z in original}
    guard(all((d, c) in keys for d in ds for c in BASE), "anchor gap")
    retain("original_142.json", serial(original))
    cached = sample()
    sampled, issues = assemble(ds[-1], sorted(EXPECTED), cached)
    guard(len(sampled) == 45 and not issues, issues)
    plan = dict(
        dates=[str(d) for d in ds],
        codes=list(CODES),
        fields=list(FIELDS),
        existing=fingerprint(serial(original)),
        cached=SOURCE_HASH,
        migration=hashlib.sha256(SQL.read_bytes()).hexdigest(),
        jobs={
            str(d): [list(k) for k in keys_for(d, sorted(EXPECTED))] for d in ds[:-1]
        },
    )
    all_keys = [tuple(k) for items in plan["jobs"].values() for k in items]
    guard(len(set(all_keys)) == len(all_keys) == 1485, "quota")
    retain("plan.json", plan)
    return plan, ds, sampled


def prepare_schema(cur):
    cur.execute(SQL.read_text(encoding="utf-8-sig"))
    cur.execute("select ts_code,category from wind.index_ftm_universe")
    guard(
        dict(cur.fetchall())
        == {c: ("broad" if c in BROAD else "sw_l1") for c in CODES},
        "universe",
    )
    cur.execute("select count(*) from wind.index_ftm_monthly_request")
    guard(cur.fetchone() == (0,), "unexpected claims")


def insert(cur, rows):
    execute_values(
        cur,
        f"INSERT INTO wind.index_ftm_monthly ({RAW}) VALUES %s",
        rows,
        page_size=150,
    )


def snapshot(d, items, live=False):
    keys = [tuple(k) for k in items]
    cells = get_cells(D / (str(d) + ".json"), keys, send=live)
    rows, issues = assemble(d, sorted(EXPECTED), cells)
    guard(len(rows) == 45 and not issues, (d, issues))
    return rows, cells


def collect(db, mode, token):
    with db.cursor() as cur:
        cur.execute(
            "select pg_try_advisory_lock(hashtext('wind.index_ftm_47_history'))"
        )
        guard(cur.fetchone()[0], "history collector running")
        plan, ds, _ = baseline(cur)
        guard(
            token == fingerprint(plan) == read(D / "preflight.json")["hash"],
            "plan changed",
        )
        db.rollback()
        if mode == "remaining":
            snapshot(ds[0], plan["jobs"][str(ds[0])])
        for d in ds[:1] if mode == "first" else ds[1:-1]:
            items = plan["jobs"][str(d)]
            cur.execute(
                "select ts_code from rawdata.index_ftm_monthly where trade_date=%s",
                (d,),
            )
            guard({c for (c,) in cur.fetchall()} == BASE, "target changed")
            db.rollback()
            rows, cells = snapshot(d, items, True)
            print(
                d,
                len(cells),
                len(rows),
                "losses",
                sum(z[5] is None for z in rows),
                flush=True,
            )


def main(mode="plan", token=None):
    guard(mode in ("plan", "first", "remaining", "preview", "apply", "verify"), mode)
    with closing(psycopg2.connect(get_database_url())) as db:
        if mode in ("first", "remaining"):
            db.set_session(readonly=True)
            return collect(db, mode, token)
        if mode == "verify":
            db.set_session(readonly=True)
            with db.cursor() as cur:
                return verify_commit(cur)
        with db.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout='5s'")
            cur.execute("SET LOCAL statement_timeout='30s'")
            cur.execute(
                "select pg_advisory_xact_lock(hashtext('wind.index_ftm_47_history'))"
            )
            plan, ds, sampled = baseline(cur)
            prepare_schema(cur)
            if mode == "plan":
                insert(cur, sampled)
                cur.execute(
                    "select expected_indices,actual_indices,positive_pe,complete from wind.index_ftm_coverage where trade_date=%s",
                    (ds[-1],),
                )
                guard(cur.fetchone() == (47, 47, 44, True), "pilot migration")
                db.rollback()
                info = dict(
                    hash=fingerprint(plan),
                    reused_db=72,
                    reused_samples=135,
                    new=1485,
                    pilot_rolled_back=True,
                )
                retain("preflight.json", info)
                print(info)
                return
            publish(db, cur, plan, ds, mode, token)


def materialize(plan, ds):
    records = []
    receipts = {}
    for d in ds[:-1]:
        batch, cells = snapshot(d, plan["jobs"][str(d)])
        receipts[str(d)] = fingerprint(cells)
        records.extend(batch)
    from_cache, issues = assemble(ds[-1], sorted(EXPECTED), sample())
    guard(not issues, issues)
    records.extend(from_cache)
    original = read(D / "original_142.json")
    guard(
        len(records) == len({r[:2] for r in records}) == 540
        and fingerprint(original) == plan["existing"],
        "changed input",
    )
    full = {(str(r[0]), r[1]): r[2:6] for r in records}
    for r in original:
        if r[0] in plan["dates"]:
            full[r[0], r[1]] = r[2:6]
    guard(set(full) == {(str(d), c) for d in ds for c in CODES}, "coverage")
    identities = {}
    losses = []
    for day in plan["dates"]:
        identities[day] = [
            round(
                full[day, "000300.SH"][j]
                + full[day, "000905.SH"][j]
                - full[day, "000906.SH"][j],
                4,
            )
            for j in [1, 2]
        ]
        for c in CODES:
            pe, y, n, w = full[day, c]
            guard(
                0 < pe * y < 1e16 and abs(n) < 1e14 and abs(y) < 1e14,
                (day, c, pe, y, n),
            )
            if min(pe, y, n) < 0:
                guard(w is None, (day, c))
                losses.append([day, c, y, n])
            else:
                guard(abs((pe * y / n) / w - 1) < 1e-10, (day, c, w))
    report = dict(
        source=fingerprint(plan),
        receipts=receipts,
        rows=fingerprint(serial(records)),
        prior_db_values=72,
        reused_samples=135,
        new_requested=1485,
        entries=564,
        new_rows=540,
        formula_verified=564 - len(losses),
        losses=losses,
        csi300_plus_csi500_minus_csi800=identities,
    )
    return records, report


def compare(cur, rows, ds):
    cur.execute("SET LOCAL TIME ZONE 'Asia/Shanghai'")
    cur.execute(f"SELECT {RAW},update_time FROM rawdata.index_ftm_monthly ORDER BY 1,2")
    all_rows = cur.fetchall()
    guard(len(all_rows) == 682, len(all_rows))
    db = {(r[0], r[1]): r for r in all_rows}
    guard(len(db) == 682, "duplicate keys")
    for r in rows:
        guard(db[r[:2]][:7] == r, ("new row mismatch", r[:2]))
    prior = [r for r in all_rows if r[1] in BASE]
    guard(serial(prior) == read(D / "original_142.json"), "old rows changed")
    cur.execute("""select trade_date,expected_indices,actual_indices,positive_pe,complete,missing_codes
      from wind.index_ftm_coverage order by 1""")
    cover = cur.fetchall()
    guard(len(cover) == 71 and all(z[4] and z[5] is None for z in cover), "coverage")
    guard(
        [z[0] for z in cover[-12:]] == ds
        and all(z[1:3] == (47, 47) for z in cover[-12:]),
        "target",
    )
    cur.execute(
        """SELECT obs_date,code,field,value FROM wind.monthly_history
       WHERE profile='ftm' AND obs_date BETWEEN %s AND %s""",
        (ds[0], ds[-1]),
    )
    values = cur.fetchall()
    long_keys = {(d, c, f): v for d, c, f, v in values}
    guard(len(values) == len(long_keys) == 2256, "long keys")
    for d in ds:
        for c in CODES:
            for field, number in zip((*FIELDS, "ftm_pe"), db[d, c][2:6], strict=True):
                guard(long_keys[d, c, field] == number, (d, c, field))
    cur.execute("select count(*) from wind.index_ftm_monthly_request")
    guard(cur.fetchone() == (0,), "production calls")
    return dict(
        months=serial(cover[-12:]),
        original_rows_unchanged=len(prior),
        total_rows=len(all_rows),
        raw_values=1692,
        positive_pe=sum(z[3] for z in cover[-12:]),
        long_keys=len(values),
        scheduled_claims=0,
        matching_new_rows=len(rows),
    )


def publish(db, cur, plan, ds, mode, token):
    rows, audit = materialize(plan, ds)
    insert(cur, rows)
    cur.execute("SET CONSTRAINTS ALL IMMEDIATE")
    check = compare(cur, rows, ds)
    report = dict(audit=audit, check=check)
    expected = fingerprint(report)
    report["hash"] = expected
    if mode == "apply":
        guard(
            token == expected and report == read(D / "preview.json"),
            "wrong preview or changed evidence",
        )
        db.commit()
    else:
        db.rollback()
    retain(mode + ".json", report)
    print(mode, expected, check["positive_pe"], "pe", len(audit["losses"]), "losses")
    print(audit["csi300_plus_csi500_minus_csi800"])


def verify_commit(cur):
    cur.execute(CAL)
    ds = [d for (d,) in cur.fetchall()]
    plan = read(D / "plan.json")
    guard(fingerprint(plan) == read(D / "preflight.json")["hash"], "plan")
    rows, audit = materialize(plan, ds)
    check = compare(cur, rows, ds)
    report = read(D / "apply.json")
    guard(report["check"] == check and audit == report["audit"], "post commit")
    retain("verified.json", check)
    print("Committed rows verified:", check)


if __name__ == "__main__":
    main(*sys.argv[1:])
