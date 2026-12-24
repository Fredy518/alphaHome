"""Read archived failures, then screen the last pre-2021 close. Never a full backfill."""

from collections import Counter
from monthly_edb import D, ROOT, q, sha, ensure, read, save, sys
from alphahome.fetchers.sources.wind.index_ftm import CODES, FIELDS, get_cells
from pathlib import Path
import math

OLD = D.parent / "wind_monthly_history_20261224"


def earlier():
    rows = []
    plan = read(OLD / "plan_hash.json")
    for name in ["pilot", "boundary01", "boundary02", "boundary_wsd"]:
        submitted = read(OLD / (name + ".sent"))
        result = read(OLD / (name + ".json"))
        ensure(
            submitted["plan"] == plan
            and submitted["keys"] == [r["key"] for r in result],
            name,
        )
        for r in result:
            g, d, c, f = r["key"]
            if g != "ftm" or d >= "2021":
                continue
            ensure(r["status"] == "blank" and r["value"] is None and not r["error"], r)
            rows.append(
                [
                    d,
                    c,
                    f,
                    "WSD" if name == "boundary_wsd" else "WSS",
                    r["observed_at"],
                    name,
                ]
            )
    ensure(len({tuple(i[:3]) for i in rows}) == len(rows) == 56, "old receipts")
    return rows


def setup():
    dates = [
        r[0]
        for r in q("""select max(cal_date) filter(where is_open=1)::text from rawdata.others_calendar
       where exchange='SSE' and cal_date between '20100101' and '20201231' group by date_trunc('month',cal_date)
       having count(distinct cal_date)=extract(day from date_trunc('month',max(cal_date))+interval '1 month - 1 day') order by 1""")
    ]
    universe = q("""select u.ts_code,u.name,u.category,u.published_on::text,min(o.trade_date)::text,max(o.trade_date)::text,count(o.trade_date)
        from wind.index_ftm_universe u left join rawdata.index_ftm_monthly o using(ts_code) group by 1,2,3,4 order by 1""")
    ensure(
        len(dates) == 132
        and len(universe) == 47
        and set(CODES) == {r[0] for r in universe},
        "calendar",
    )
    ensure(
        all(row[4] >= "2021" and row[5] == "2026-11-30" for row in universe),
        "current coverage",
    )
    ensure(
        q(
            "select count(*) from wind.index_ftm_monthly_request where trade_date<'2021-01-01'"
        )
        == [(0,)],
        "claim",
    )
    potential = {
        (d, c, f)
        for c, n, g, start, *_ in universe
        for d in dates
        if d >= start
        for f in FIELDS
    }
    old = earlier()
    used = {tuple(r[:3]) for r in old}
    ensure(used <= potential and len(potential) == 13056, "budget")
    cat = read(ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json")[
        "rows"
    ]
    for r in cat:
        ensure(
            (r.get("period"), r.get("code"), r.get("field")) not in potential - used,
            "catalog duplicate",
        )
    for p in D.parent.glob("wind*/*.sent"):
        if p.parent in (D, OLD):
            continue
        if p.parent.name == "wind_p0_20261224":
            prior = (p.parent / "requests.json").read_text(encoding="utf-8-sig")
            ensure(
                not any(f in prior for f in FIELDS)
                or not any(d in prior for d in dates),
                "p0",
            )
            continue
        j = read(p)
        if isinstance(j, dict):
            for key in j.get("keys", []):
                if isinstance(key, list) and len(key) == 3:
                    ensure(
                        tuple(key) not in potential - used
                        and (key[1], key[0], key[2]) not in potential - used,
                        p,
                    )
    for p in (Path.home() / ".alphahome").glob("wind*/*/*"):
        ensure(not any(d in p.name for d in dates), "check stored archive")
    last = dates[-1]
    both = {
        "000001.SH",
        "000905.SH",
        "399006.SZ",
        "801080.SI",
        "801150.SI",
        "801780.SI",
    }
    batches = {
        "dec20": sorted(
            k
            for k in potential - used
            if k[0] == last and (k[1] in both or k[2] == "west_netprofit_ftm")
        )
    }
    for name, day, codes in [
        ("dec15", dates[71], ["000852.SH", "399001.SZ", "801040.SI", "801750.SI"]),
        ("dec10", dates[11], ["000016.SH", "801010.SI", "801150.SI"]),
    ]:
        batches[name] = sorted(
            k for k in potential - used if k[0] == day and k[1] in codes
        )
    ensure(list(map(len, batches.values())) == [49, 12, 9], batches)
    ensure(len({k[1] for k in potential if k[0] == last}) == 39, "published")
    return dict(
        dates=dates, universe=universe, batches=batches, old=old, prior=sha(old), cap=70
    )


def run(token):
    plan = setup()
    ensure(sha(plan) == token == sha(read(D / "probe_plan.json")), "scope drift")
    for name, keys in plan["batches"].items():
        path = D / (name + ".json")
        data = get_cells(path, keys, send=not path.with_suffix(".sent").exists())
        print(
            name,
            Counter(v["status"] for v in data),
            [
                (v["ts_code"], v["field"], v["value"])
                for v in data
                if v["status"] != "blank"
            ][:4],
            flush=True,
        )
        ensure(
            all(
                (
                    v["status"] == "blank"
                    and v["value"] is None
                    or v["status"] == "value"
                    and math.isfinite(v["value"])
                    and v["value"] not in (0, -999999)
                )
                and not v["error"]
                for v in data
            ),
            "unknown status",
        )


if __name__ == "__main__":
    if sys.argv[1] == "plan":
        p = setup()
        save(D / "probe_plan.json", p)
        print(sha(p), [(n, len(v), v[0][0]) for n, v in p["batches"].items()])
    elif sys.argv[1] == "sample":
        run(sys.argv[2])
