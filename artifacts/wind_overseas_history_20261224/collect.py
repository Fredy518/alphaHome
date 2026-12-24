from pathlib import Path
import sys
import math
import json
import hashlib
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import defaultdict
from contextlib import closing
from psycopg2 import connect

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
P = D.parent / "wind_overseas_pilot_20261224"
sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind import wind_excel
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

CODES = ["NDX.GI", "HSTECH.HI", "HSCEI.HI", "N225.GI"]
UNITS = {"pe_ttm": "倍", "pb_lf": "倍", "dividendyield2": "%"}


def group(c):
    return "global_value_jp" if c == "N225.GI" else "global_value_ext"


def check(ok, msg):
    if not ok:
        raise ValueError(str(msg))


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def save(p, v):
    with p.open("x", encoding="utf8") as f:
        json.dump(
            v,
            f,
            ensure_ascii=False,
            sort_keys=True,
            allow_nan=False,
            indent=1,
            default=str,
        )


def sha(v):
    return hashlib.sha256(
        json.dumps(
            v, sort_keys=True, ensure_ascii=False, allow_nan=False, default=str
        ).encode()
    ).hexdigest()


def query(sql, args=()):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()


def now():
    return datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()


def fx(k):
    c, d, f = k
    return formula("WSS", c, f, options="tradeDate=" + d)


def authorized(k, x):
    c, d, f = k
    return (
        type(x) in (int, float)
        and math.isfinite(x)
        and {"pe_ttm": 1, "pb_lf": 0.05, "dividendyield2": 0.001}[f]
        <= x
        <= {"pe_ttm": 300, "pb_lf": 50, "dividendyield2": 25}[f]
    )


def calendar():
    a = read(P / "calendar.json")
    # Only the original two codes define the HK/US anchor, even after expansion.
    rows = query(
        a["sql"].replace(
            "profile='global_value'",
            "profile='global_value' AND code IN ('SPX.GI','HSI.HI')",
        )
    )
    check(len(rows) == 71 and all(r[2:4] == (1, 6) for r in rows), "calendar")
    out = []
    for old, r in zip(a["rows"], rows, strict=True):
        m, d, _, _, t, *closes = r
        check(
            (m, d, t) == (old["month_end"], old["hk_us"], old["tokyo"]), "dates changed"
        )
        check(all(x and x > 0 for x in closes[:3] + closes[4:]), m)
        for c in CODES:
            day = t if c == "N225.GI" else d
            for f in UNITS:
                out.append((c, day, f))
    check(len(set(out)) == 852, "keyset")
    return out


def known():
    check(
        query(
            "select current_database(),pg_is_in_recovery(),date_trunc('month',now() at time zone 'Asia/Shanghai')::date>'2026-11-30'"
        )
        == [("alphadb", False, True)],
        "database",
    )
    return set(
        query(
            "select code,obs_date::text,field from rawdata.p0_observation where code=any(%s)",
            (CODES,),
        )
    )


def reusable():
    pilot = read(P / "Wind_WSS_24.json")
    check(
        sha(pilot["rows"])
        == pilot["sha256"]
        == read(P / "audit.json")["reusable_sha256"],
        "seed hash",
    )
    vals = {}
    for v in pilot["rows"]:
        k = (v["ts_code"], v["trade_date"], v["field"])
        check(
            fx(k) == v["formula"]
            and v["unit"] == UNITS[k[2]]
            and v["api"] == "WSS"
            and authorized(k, v["value"]),
            k,
        )
        vals[k] = [v["value"], v["observed_at"]]
    check(len(vals) == 24, "reusable")
    return vals


def plan():
    keys = calendar()
    seed = reusable()
    check(set(seed) <= set(keys) and not (set(keys) & known()), "db/seed")
    prior = {
        r["formula"]
        for r in read(
            ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json"
        )["rows"]
    }
    need = [k for k in keys if k not in seed]
    check(len(need) == 828 and not prior.intersection(map(fx, need)), "duplicate")
    batches = {
        str(y): [k for k in need if int(k[1][:4]) == y] for y in range(2026, 2020, -1)
    }
    return dict(batches=batches, seed=sha(list(seed.items())), targets=keys, cap=828)


def valid(batch, rows):
    series = defaultdict(set)
    for k, r in zip(batch, rows, strict=True):
        c, d, f = k
        check(
            (r["code"], r["field"], r["formula"], r["options"])
            == (c, f, fx(k), "tradeDate=" + d),
            k,
        )
        check(
            not r["error"] and r["status"] == "value" and authorized(k, r["value"]),
            (k, r["status"], r["value"], r["error"]),
        )
        series[c, f].add(r["value"])
    check(len(series) == 12 and min(map(len, series.values())) >= 2, "static")


def run(digest):
    actual = plan()
    check(sha(actual) == digest == sha(read(D / "plan.json")), "plan changed")
    for year, b in actual["batches"].items():
        marker = D / (year + ".sent")
        ret = D / (year + ".json")
        if marker.exists():
            check(
                read(marker)["keys"] == list(map(list, b)) and ret.exists(),
                year + " submitted, no resend",
            )
            data = read(ret)
            check(sha(data["rows"]) == data["hash"], year)
            valid(b, data["rows"])
            continue
        prev = [tuple(k) for f in D.glob("*.sent") for k in read(f)["keys"]]
        check(
            len(set(prev + b)) == len(prev) + len(b) <= 828 and 0 < len(b) <= 144,
            "limit",
        )
        check(not set(b).intersection(known()) and not ret.exists(), "already stored")
        save(marker, dict(keys=b, plan=digest, at=now()))
        jobs = [dict(code=c, trade_date=d, field=f) for c, d, f in b]
        df = wind_excel.wss_jobs(jobs, batch_size=len(b), timeout=200)
        rows = df.to_dict("records")
        for r in rows:
            if isinstance(r["value"], float) and not math.isfinite(r["value"]):
                r["value"] = None
        save(ret, dict(rows=rows, observed_at=now(), hash=sha(rows)))
        valid(b, rows)
        print(year, len(rows), "verified. total", len(prev + b), flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "preview":
        a = plan()
        save(D / "plan.json", a)
        print(sha(a), {y: len(b) for y, b in a["batches"].items()})
    elif sys.argv[1] == "fetch":
        run(sys.argv[2])
