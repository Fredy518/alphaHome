"""Frozen historical acquisition only. No scheduled requests and no implicit retry."""

from collections import defaultdict
from contextlib import closing
from datetime import date, datetime
import hashlib
import json
import math
from pathlib import Path
import sys
from psycopg2 import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind import wind_excel
from alphahome.fetchers.sources.wind.index_ftm import (
    CODES,
    FIELDS,
    BROAD,
    SH,
    assemble,
    fingerprint,
    record,
    check_cell,
)

ROOT = Path(__file__).resolve().parents[2]
D = ROOT / "artifacts/wind_index_history_2021_20261224"
SCOPE = ROOT / "artifacts/wind_index_scope_20261224"
CAT = ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json"
SQL = ROOT / "scripts/production/migrations/20261224_wind_index_ftm_coverage.sql"
BUDGET = 7419
YEARS = ["2025", "2024", "2023", "2022", "2021"]
RAW = "trade_date,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at"
HIST = "trade_date between '2021-01-01' and '2026-11-30'"
LOCK = "hashtext('wind.index_ftm_47_history')"
SAMPLE_HASH = "bd31d640001c8f5b6d6240f159666a76a3aa8c17362f9461f949fdbd77a9044c"


def guard(ok, why):
    if not ok:
        raise ValueError(str(why))


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def plain(x):
    return json.loads(json.dumps(x, default=str, allow_nan=False))


def retain(p, obj):
    if p.exists():
        guard(read(p) == obj, ("drift", p.name))
    else:
        record(p, obj)


def now():
    return datetime.now(SH).isoformat()


def fetch(cur, sql, args=()):
    cur.execute(sql, args)
    return cur.fetchall()


def key(r):
    return r["trade_date"], r["ts_code"], r["field"]


def snapshot(cur):
    guard(
        fetch(
            cur,
            "select current_database(),pg_is_in_recovery(),to_regclass('rawdata.index_ftm_monthly') is not null",
        )
        == [("alphadb", False, True)],
        "database",
    )
    return plain(
        fetch(
            cur,
            f"select {RAW},update_time from rawdata.index_ftm_monthly where {HIST} order by 1,2",
        )
    )


def early():
    rows = read(SCOPE / "Wind_WSS_150.json")["rows"]
    guard(
        hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
        == SAMPLE_HASH,
        "scope receipt",
    )
    results = {}
    for r in rows:
        if r["trade_date"] >= "2025-12-01":
            continue
        k = key(r)
        guard(k not in results and r["api"] == "WSS", k)
        check_cell(k, r)
        results[k] = dict(r, status="value", error="")
    guard(len(results) == 15, "early observations")
    return results


def roster(cur):
    meta = fetch(
        cur,
        """select u.ts_code,u.name,u.category,b.list_date::text from wind.index_ftm_universe u
       join rawdata.index_basic b using(ts_code) order by 1""",
    )
    guard(len(meta) == 47 and {c for c, _, _, _ in meta} == set(CODES), "scope")
    ref = read(SCOPE / "plan.json")["universe"]
    for c, n, g, t in meta:
        guard(
            (n, g, t) == tuple(ref[c][f] for f in ["name", "group", "listed"])
            and (c in BROAD) == (g == "broad"),
            c,
        )
    days = [
        d
        for (d,) in fetch(
            cur,
            """select max(cal_date) filter(where is_open=1)::text from rawdata.others_calendar
       where exchange='SSE' and cal_date between '20210101' and '20261130'
       group by date_trunc('month',cal_date) having count(distinct cal_date)=extract(day from max(cal_date)) order by 1""",
        )
    ]
    guard(len(days) == 71 and days == read(SCOPE / "plan.json")["dates"], "calendar")
    return plain(meta), days


def freeze(cur):
    prior = snapshot(cur)
    meta, days = roster(cur)
    all_pairs = {(d, c) for c, n, g, t in meta for d in days if d >= t}
    have = {(r[0], r[1]) for r in prior}
    guard(len(have) == len(prior) == 682 and have <= all_pairs, "baseline")
    guard(
        all(
            (d, c) in have
            for d, c in all_pairs
            if d >= "2025-12-01" or c in ("000300.SH", "801120.SI")
        ),
        "gap in prior coverage",
    )
    guard(len(all_pairs) == 3160, "expected coverage")
    cached = early()
    desired = {(d, c, f) for d, c in all_pairs - have for f in FIELDS}
    guard(set(cached) <= desired, "pilot")
    needed = desired - set(cached)
    for r in read(CAT)["rows"]:
        if r["api"] == "WSS" and r["status"] == "样本可取":
            k = r["period"], r["code"], r["field"]
            guard(k not in needed, "additional local observation detected")
    guard(len(needed) == BUDGET, "unplanned count")
    jobs = {}
    for year in YEARS:
        months = sorted({d for d, c, f in needed if d.startswith(year)}, reverse=True)
        for q in [4, 3, 2, 1]:
            batch = [d for d in months if (int(d[5:7]) - 1) // 3 + 1 == q]
            ks = [
                [d, c, f]
                for d in batch
                for c in CODES
                for f in FIELDS
                if (d, c, f) in needed
            ]
            guard(0 < len(ks) <= 405 and len(ks) % 3 == 0, year)
            jobs[year + "Q" + str(q)] = ks
    guard(
        len(jobs) == 20
        and set(tuple(k) for group in jobs.values() for k in group) == needed,
        "jobs",
    )
    pre = dict(
        meta=meta,
        days=days,
        baseline=fingerprint(prior),
        early=SAMPLE_HASH,
        jobs=jobs,
        year_counts={
            yr: sum(len(ks) for b, ks in jobs.items() if b.startswith(yr))
            for yr in YEARS
        },
    )
    retain(D / "original_682.json", prior)
    retain(D / "plan.json", pre)
    return pre


def assess(cells):
    byday = defaultdict(list)
    for r in cells:
        byday[r["trade_date"]].append(r)
    rows = []
    issues = {}
    for d, group in sorted(byday.items()):
        values, bad = assemble(
            date.fromisoformat(d), sorted({r["ts_code"] for r in group}), group
        )
        rows += values
        if bad:
            issues[d] = bad
    return rows, issues


def batch(cur, plan, b, *, send=False):
    keys = [tuple(x) for x in plan["jobs"][b]]
    path = D / (b + ".json")
    sent = D / (b + ".sent")
    pid = fingerprint(plan)
    if not path.exists():
        guard(send and not sent.exists(), ("no reissue", b))
        claimed = [tuple(k) for z in D.glob("*.sent") for k in read(z)["keys"]]
        guard(
            len(set(claimed + keys)) == len(claimed) + len(keys) <= BUDGET,
            "duplicate requests",
        )
        current = {(r[0], r[1]) for r in snapshot(cur)}
        guard(not any(k[:2] in current for k in keys), "existing keys")
        cur.connection.rollback()
        record(sent, dict(at=now(), keys=keys, plan=pid))
        frame = wind_excel.wss_jobs(
            [dict(trade_date=d, code=c, field=f) for d, c, f in keys],
            batch_size=len(keys),
            timeout=240,
        )
        ts = now()
        cells = []
        for k, r in zip(keys, frame.to_dict("records"), strict=True):
            v = r["value"]
            if isinstance(v, float) and not math.isfinite(v):
                v = None
            cells.append(
                dict(
                    trade_date=k[0],
                    ts_code=r["code"],
                    field=r["field"],
                    status=r["status"],
                    error=r["error"],
                    formula=r["formula"],
                    value=v,
                    observed_at=ts,
                )
            )
        record(path, dict(rows=cells, sha256=fingerprint(cells)))
    memo = read(sent)
    result = read(path)
    cells = result["rows"]
    guard(
        memo["plan"] == pid
        and memo["keys"] == plan["jobs"][b]
        and [key(r) for r in cells] == keys
        and fingerprint(cells) == result["sha256"],
        b,
    )
    for k, r in zip(keys, cells, strict=True):
        guard(check_cell(k, r) >= datetime.fromisoformat(memo["at"]), k)
    return cells


def collect(mode, token=None):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            guard(
                fetch(cur, f"select pg_try_advisory_lock({LOCK})") == [(True,)],
                "running",
            )
            plan = freeze(cur)
            pid = fingerprint(plan)
            print(plan["year_counts"], pid, flush=True)
            if mode == "plan":
                return
            guard(
                token == pid and mode in ("pilot", "remaining"), "mode or changed plan"
            )
            for b in plan["jobs"]:
                cells = batch(cur, plan, b, send=mode == "pilot" or b != "2025Q4")
                rows, issues = assess(cells)
                print(
                    b,
                    len(cells),
                    len(rows),
                    "loss",
                    sum(z[5] is None for z in rows),
                    "issues",
                    str(issues)[:250],
                    flush=True,
                )
                guard(not issues and len(rows) * 3 == len(cells), b)
                if mode == "pilot":
                    break


if __name__ == "__main__":
    collect(*sys.argv[1:])
