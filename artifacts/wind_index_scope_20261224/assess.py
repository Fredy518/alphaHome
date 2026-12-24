"""Frozen 2026-11 cross section. No database writes. Never relaunch a sent batch."""

from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from contextlib import closing
from collections import Counter
import sys
import hashlib
import json
import math
from psycopg2 import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind import wind_excel as wind
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
CAT = ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json"
F = ("estpe_fy1", "west_netprofit_fy1", "west_netprofit_ftm")
LATEST = "2026-11-30"
BASE = {"000300.SH", "801120.SI"}
PILOT = {"000905.SH", "932000.CSI", "000510.SH", "899050.BJ", "801780.SI", "801980.SI"}
EXTRA = {"000985.CSI", "399001.SZ", "899050.BJ", "000903.SH", "930050.CSI"}


def now():
    return datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()


def query(sql, params=()):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def guard(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def save(p, data):
    with p.open("x", encoding="utf8") as fp:
        json.dump(data, fp, indent=1, ensure_ascii=False, allow_nan=False, default=str)


def digest(data):
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, default=str).encode()
    ).hexdigest()


def dates():
    ds = query("""SELECT max(cal_date) FILTER(WHERE is_open=1)::text FROM rawdata.others_calendar
      WHERE exchange='SSE' AND cal_date BETWEEN '20210101' AND '20261130'
      GROUP BY date_trunc('month',cal_date)
      HAVING count(distinct cal_date)=extract(day from max(cal_date)) order by 1""")
    guard(len(ds) == 71 and ds[-1][0] == LATEST, "calendar")
    return [d for (d,) in ds]


def universe():
    guard(
        query("select current_database(),pg_is_in_recovery()") == [("alphadb", False)],
        "source",
    )
    broad = {
        c
        for (
            c,
        ) in query("""select distinct r.universe_code from pit.pit_earnings_revision_monthly r
       join rawdata.index_basic b on b.ts_code=r.universe_code where r.universe_type='index'
       and b.category in ('综合指数','规模指数')""")
    }
    guard(len(broad) == 11 and not broad & EXTRA, broad)
    sw = dict(
        query(
            """select industry_code,industry_name from pit.pit_industry_fttm_monthly
            where classification_source='sw' and industry_level='L1' and obs_date=%s""",
            (LATEST,),
        )
    )
    guard(
        len(sw) == 31
        and set(sw)
        == {
            z[0]
            for z in query(
                """select distinct universe_code from
        pit.pit_earnings_revision_monthly where universe_type='sw_l1' and obs_date=%s""",
                (LATEST,),
            )
        },
        "industry",
    )
    all_codes = sorted(broad | EXTRA | set(sw))
    meta = query(
        "select ts_code,name,list_date::text from rawdata.index_basic where ts_code=any(%s) order by 1",
        (all_codes,),
    )
    prices = dict(
        query(
            """select ts_code,close from rawdata.index_swdaily where ts_code=any(%s) and trade_date=%s
          union all select ts_code,close from rawdata.index_factor_pro where ts_code=any(%s) and trade_date=%s""",
            (sorted(sw), LATEST, sorted(broad | EXTRA), LATEST),
        )
    )
    guard(
        len(meta) == len(prices) == 47 and all(prices[c] > 0 for c in all_codes),
        set(all_codes) - set(prices),
    )
    return {
        c: dict(
            name=sw.get(c, n),
            listed=d,
            group="sw_l1" if c in sw else "broad",
            extra=c in EXTRA,
        )
        for c, n, d in meta
    }


def cached():
    data = {}
    for d, c, pe, y, n, t in query(
        "select trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,observed_at from rawdata.index_ftm_monthly"
    ):
        for f, v in zip(F, (pe, y, n)):
            data[d, c, f] = [v, t.isoformat(), "AlphaDB"]
    for r in read(CAT)["rows"]:
        if r["api"] == "WSS" and r["field"] in F and r["status"] == "样本可取":
            k = (r["period"], r["code"], r["field"])
            if r["formula"] == fx(k):
                data.setdefault(k, [r["sample"], r["checked_at"], "catalog"])
    return data


def fx(k):
    d, c, f = k
    return formula("WSS", c, f, options="tradeDate=" + d)


def build():
    u = universe()
    ds = dates()
    store = cached()
    targets = [
        (d, c, f) for c, r in u.items() for d in ds if d >= r["listed"] for f in F
    ]
    hits = [[k, store[k]] for k in targets if k in store]
    missing = [k for k in targets if k not in store]
    early = [
        ("2021-01-29", "000905.SH"),
        ("2021-01-29", "801780.SI"),
        ("2021-12-31", "801980.SI"),
        ("2024-09-30", "000510.SH"),
        ("2023-08-31", "932000.CSI"),
    ]
    jobs = {
        "pilot": [k for k in missing if k[0] == LATEST and k[1] in PILOT],
        "cross": [k for k in missing if k[0] == LATEST and k[1] not in PILOT],
        "early": [k for k in missing if k[:2] in early],
    }
    guard(
        len(jobs["pilot"]) <= 18
        and len(jobs["cross"]) <= 117
        and len(jobs["early"]) <= 15,
        jobs.keys(),
    )
    plan = dict(
        universe=u,
        dates=ds,
        reused=hits,
        jobs=jobs,
        eligible=len(targets),
        missing=len(missing),
    )
    print(
        "Eligible",
        len(targets),
        "cached",
        len(hits),
        "new",
        len(missing),
        "sample",
        {k: len(v) for k, v in jobs.items()},
        digest(plan),
    )
    return plan


def record_ok(r):
    v = r["value"]
    return (
        r["status"] == "value"
        and type(v) in (int, float)
        and math.isfinite(v)
        and v > 0
    )


def execute(label, sha):
    p = read(D / "plan.json")
    guard(digest(p) == sha == digest(build()), "input changed")
    if label != "pilot":
        prior = read(D / "pilot.json")
        guard(
            sum(record_ok(z) for z in prior) >= 12
            and not any(r["status"] == "error" for r in prior),
            "pilot failed",
        )
    if label == "early":
        guard((D / "cross.json").exists(), "no cross")
    keys = list(map(tuple, p["jobs"][label]))
    sent = [tuple(k) for s in D.glob("*.sent") for k in read(s)["keys"]]
    guard(
        0 < len(keys) <= 117
        and len(sent) + len(keys) == len(set(sent + keys)) <= 150
        and not set(keys) & set(cached()),
        "budget / duplicate",
    )
    jobs = [dict(code=c, field=f, trade_date=d) for d, c, f in keys]
    save(D / (label + ".sent"), dict(keys=keys, at=now(), plan=sha))
    frame = wind.wss_jobs(jobs, batch_size=len(keys), timeout=180)
    t = now()
    out = []
    for k, r in zip(keys, frame.to_dict("records"), strict=True):
        guard((r["code"], r["field"], r["formula"]) == (k[1], k[2], fx(k)), k)
        out.append(dict(key=k, observed_at=t, **r))
    save(D / (label + ".json"), out)
    print(
        label,
        Counter(z["status"] for z in out),
        [(r["key"], r["value"], r["error"]) for r in out if not record_ok(r)][:9],
    )


if __name__ == "__main__":
    if len(sys.argv) == 1:
        p = build()
        if not (D / "plan.json").exists():
            save(D / "plan.json", p)
    else:
        execute(*sys.argv[1:])
