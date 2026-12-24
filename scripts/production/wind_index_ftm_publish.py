"""Reconcile the approved receipts without Wind access, then atomically publish all years."""

from collections import Counter, defaultdict
from contextlib import closing
import hashlib
import math
from pathlib import Path
import sys

from psycopg2 import connect
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.production.wind_index_ftm_years import (
    D,
    SQL,
    LOCK,
    HIST,
    RAW,
    FIELDS,
    YEARS,
    BUDGET,
    guard,
    read,
    retain,
    fetch,
    plain,
    snapshot,
    roster,
    key,
    fingerprint,
    early,
    assess,
    batch,
    get_database_url,
)

PLAN = "bd790ea13a15ee841482b91fdd5181a7223952b5d371081b2f0382691ee70dfd"


def load_plan():
    p = read(D / "plan.json")
    prior = read(D / "original_682.json")
    guard(
        fingerprint(p) == PLAN and fingerprint(prior) == p["baseline"],
        "plan/files changed",
    )
    return p, prior


def receipt_year(p, year):
    expected = {
        tuple(k)
        for name, group in p["jobs"].items()
        if name.startswith(year)
        for k in group
    }
    values = {}
    for b in p["jobs"]:
        if not b.startswith(year):
            continue
        # send=False will fail closed on any missing or inconsistent batch.
        for r in batch(None, p, b):
            k = key(r)
            guard(k in expected and k not in values, k)
            values[k] = r
    guard(len(values) == len(expected) == p["year_counts"][year], year)
    cached = {k: r for k, r in early().items() if k[0].startswith(year)}
    guard(not set(cached).intersection(values), "reused key resent")
    values.update(cached)
    rows, issues = assess(list(values.values()))
    guard(not issues and len(rows) * 3 == len(values), (year, issues))
    return rows, len(cached), fingerprint([values[k] for k in sorted(values)])


def check_year(p, prior, year):
    start = {
        (d, c)
        for d in p["days"]
        if d.startswith(year)
        for c, _, _, t in p["meta"]
        if d >= t
    }
    old = {(r[0], r[1]): r[2:6] for r in prior if r[0].startswith(year)}
    if year in YEARS:
        insert, cached, digest = receipt_year(p, year)
    else:
        insert, cached, digest = [], 0, None
    added = {(str(z[0]), z[1]): z[2:6] for z in insert}
    guard(len(insert) == len(added) and not set(old) & set(added), year)
    combined = old | added
    guard(set(combined) == start, ("coverage", year, sorted(set(combined) ^ start)[:8]))
    losses = Counter()
    series = defaultdict(list)
    for (d, c), (pe, y, n, w) in sorted(combined.items()):
        guard(
            all(math.isfinite(z) and z not in (0, -999999) for z in (pe, y, n)), (d, c)
        )
        guard(0 < pe * y < 1e16 and abs(y) < 1e14 and abs(n) < 1e14, (d, c, pe, y, n))
        if min(pe, y, n) > 0:
            guard(
                w is not None
                and w > 0
                and math.isclose(w, pe * (y / n), rel_tol=1e-11),
                (d, c, w),
            )
        else:
            guard(w is None, (d, c, "negative"))
            losses["FTM_negative" if n < 0 else "FY1_only_negative"] += 1
        for i, val in enumerate((pe, y, n)):
            series[c, i].append(val)
    static = [
        (c, FIELDS[i])
        for (c, i), seq in series.items()
        if len(seq) >= 4 and len(set(seq)) == 1
    ]
    comparisons = {}
    for d in sorted({d for d, c in start}):
        comps = []
        for i in (1, 2):
            a, b, t = [
                combined[d, c][i] for c in ("000300.SH", "000905.SH", "000906.SH")
            ]
            comps.append(round(a + b - t, 4))
        comparisons[d] = comps
    max_delta = max(abs(v) for a in comparisons.values() for v in a)
    result = dict(
        year=year,
        expected=len(start),
        old=len(old),
        inserted=len(insert),
        new_values=len(insert) * 3 - cached,
        early_values=cached,
        positive_pe=len(start) - sum(losses.values()),
        losses=dict(losses),
        flat_series=plain(static),
        profit_deltas_CNY=comparisons,
        max_abs_delta=max_delta,
        source_hash=digest,
        year_hash=fingerprint(plain(insert)),
    )
    return insert, result


def reconcile(p, prior):
    yearly = []
    rows = []
    for year in YEARS + ["2026"]:
        data, stats = check_year(p, prior, year)
        retain(D / f"checked_{year}.json", stats)
        rows.extend(data)
        yearly.append(stats)
    guard(
        len(rows) == 2478
        and sum(z["new_values"] for z in yearly) == BUDGET
        and sum(z["early_values"] for z in yearly) == 15,
        "unexpected volume",
    )
    guard(set(b.stem for b in D.glob("*.sent")) == set(p["jobs"]), "batch ledger")
    return rows, yearly


def schema(cur, p):
    cur.execute(SQL.read_text(encoding="utf-8-sig"))
    meta = plain(
        fetch(
            cur,
            "select ts_code,name,category,published_on::text from wind.index_ftm_universe order by 1",
        )
    )
    guard(meta == p["meta"], "publication dates")
    guard(
        fetch(cur, "select count(*) from wind.index_ftm_monthly_request") == [(0,)],
        "unexpected claim",
    )


def compare(cur, p, prior, rows):
    after = snapshot(cur)
    guard(len(after) == 3160, "wrong count")
    keyed = {(r[0], r[1]): r for r in after}
    guard(len(keyed) == len(after), "duplicate")
    for r in prior:
        guard(keyed[tuple(r[:2])] == r, ("prior row changed", r[:2]))
    for r in plain(rows):
        guard(keyed[tuple(r[:2])][:7] == r, ("inserted row mismatch", r[:2]))
    cov = fetch(
        cur,
        f"""select trade_date::text,expected_indices,actual_indices,positive_pe,
           complete,missing_codes from wind.index_ftm_coverage where {HIST} order by 1""",
    )
    guard([z[0] for z in cov] == p["days"], "calendar mismatch")
    for d, e, a, n, ok, missing in cov:
        guard(
            ok
            and missing is None
            and e == a == sum(t <= d for _, _, _, t in p["meta"]),
            d,
        )
        guard(n == sum(r[5] is not None for r in after if r[0] == d), "PE " + d)
    melted = fetch(
        cur,
        """select obs_date::text,code,field,value,observed_at from wind.monthly_history
            where profile='ftm' and obs_date between '20210101' and '20261130'""",
    )
    values = {(d, c, f): (v, str(t)) for d, c, f, v, t in melted}
    guard(len(values) == len(melted) == 12640, "long view")
    for d, c, pe, y, n, w, t, _ in after:
        for f, v in zip((*FIELDS, "ftm_pe"), (pe, y, n, w), strict=True):
            guard(values[d, c, f] == (v, t), ("long", d, c, f))
    req = fetch(cur, "select count(*) from wind.index_ftm_monthly_request")[0][0]
    guard(req == 0, "scheduled quota")
    guard(
        fetch(cur, "select count(*) from wind.index_ftm_monthly where " + HIST)
        == [(3160,)],
        "physical",
    )
    return dict(
        previous_unchanged=len(prior),
        new_rows=len(rows),
        series=47 * 3,
        raw_values=len(after) * 3,
        months=len(cov),
        total_rows=len(after),
        positive_pe=sum(z[3] for z in cov),
        long_view_keys=len(melted),
        scheduled_requests=req,
        first_month=cov[0][0],
        last_month=cov[-1][0],
        coverage=plain(cov),
    )


def run(mode="audit", arg=None):
    guard(
        mode in ("preflight", "year", "audit", "preview", "apply", "verify"),
        "invalid mode",
    )
    p, prior = load_plan()
    if mode == "year":
        guard(arg in YEARS + ["2026"], "invalid year")
        _, stats = check_year(p, prior, arg)
        retain(D / f"checked_{arg}.json", stats)
        print(stats)
        return
    migration = hashlib.sha256(SQL.read_bytes()).hexdigest()
    if mode != "preflight":
        rows, stats = reconcile(p, prior)
        if mode == "audit":
            print(
                [
                    (
                        s["year"],
                        s["expected"],
                        s["inserted"],
                        s["positive_pe"],
                        s["flat_series"],
                        s["max_abs_delta"],
                    )
                    for s in stats
                ]
            )
            return
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=mode == "verify", isolation_level="REPEATABLE READ")
        with db.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout='5s'")
            cur.execute("SET LOCAL statement_timeout='30s'")
            cur.execute("SET LOCAL TIME ZONE 'Asia/Shanghai'")
            if mode in ("preview", "apply"):
                guard(
                    fetch(cur, f"select pg_try_advisory_xact_lock({LOCK})")
                    == [(True,)],
                    "collection in progress",
                )
            if mode != "verify":
                guard(
                    snapshot(cur) == prior and roster(cur) == (p["meta"], p["days"]),
                    "baseline drift",
                )
                schema(cur, p)
                if mode == "preflight":
                    probe = fetch(
                        cur,
                        f"select count(*),sum(expected_indices),sum(actual_indices) from wind.index_ftm_coverage where {HIST}",
                    )
                    guard(probe == [(71, 3160, 682)], probe)
                    db.rollback()
                    retain(
                        D / "schema_preview.json",
                        dict(plan=PLAN, sql=migration, rolled_back=True),
                    )
                    print("Coverage preflight rolled back", probe)
                    return
                guard(
                    read(D / "schema_preview.json")
                    == dict(plan=PLAN, sql=migration, rolled_back=True),
                    "migration drift",
                )
                for year in YEARS:
                    group = [r for r in rows if str(r[0].year) == year]
                    execute_values(
                        cur,
                        f"INSERT INTO wind.index_ftm_monthly ({RAW}) VALUES %s",
                        group,
                        page_size=150,
                    )
                cur.execute("SET CONSTRAINTS ALL IMMEDIATE")
            result = compare(cur, p, prior, rows)
            bundle = dict(plan=PLAN, migration=migration, years=stats, result=result)
            token = fingerprint(bundle)
            bundle["hash"] = token
            if mode == "apply":
                guard(
                    arg == token and read(D / "preview.json") == bundle, "input changed"
                )
                db.commit()
            else:
                if mode == "verify":
                    guard(
                        read(D / "apply.json") == bundle, "transaction output changed"
                    )
                db.rollback()
            retain(D / (mode + ".json"), bundle)
            print(mode, token, {k: v for k, v in result.items() if k != "coverage"})


if __name__ == "__main__":
    run(*sys.argv[1:])
