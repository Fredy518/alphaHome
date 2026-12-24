"""Frozen 2010 extension. One WSS cell per missing code/day/field, no retries."""

from pathlib import Path
from datetime import datetime
import sys
import json
import math
import hashlib
import re
from collections import Counter

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
sys.path.insert(0, str(D.parent / "wind_overseas_history_20261224"))
from collect import (  # noqa: E402
    query,
    check,
    sha,
    save,
    read,
    now,
    fx,
    wind_excel,
    CODES,
    group,
    UNITS,
    get_database_url as get_database_url,
)
from alphahome.fetchers.sources.wind.shared_archive import DEFAULT_DIRECTORY  # noqa: E402

sys.path.insert(0, str(D.parent / "wind_monthly_history_20261224"))
from monthly import quality  # noqa: E402

sys.path.insert(0, str(D))

BONDS = ["CBA00101.CS", "CBA00601.CS"]
NH = "NH0200.NHF"
ALL = CODES + BONDS + [NH]
UNITS_ALL = {**UNITS, "duration": "年", "convexity": "原值", "close": "点"}


def profile(c):
    return "nanhua" if c == NH else "bond_risk" if c in BONDS else group(c)


def fields(c):
    return (
        ["close"]
        if c == NH
        else ["duration", "convexity"]
        if c in BONDS
        else list(UNITS)
    )


def acceptable(k, v):
    c, d, f = k
    return quality((profile(c), d, c, f), v)


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def sessions():
    hk = query("""with days as (
     select max(h.date) dd from rawdata.global_exchange_sessions h join rawdata.global_exchange_sessions u using(date)
     where h.series_id='XHKG' and u.series_id='XNYS' and h.date between '20100101' and '20201231' group by date_trunc('month',h.date))
     select dd::text,nd.value,co.value,tech.close,
      (select count(*) from wind.monthly_history a where a.profile='global_value' and code in ('SPX.GI','HSI.HI') and a.obs_date=dd)
     from days left join rawdata.global_reference_indices nd on nd.series_id='^NDX' and nd.date=dd
     left join rawdata.global_asset_history co on co.series_id='HSCEI.HI' and co.date=dd
     left join rawdata.index_global tech on tech.ts_code='HKTECH' and tech.trade_date=dd order by 1""")
    jp = query("""with days as (select max(date) dd from rawdata.global_exchange_sessions
      where series_id='XTKS' and date between '20100101' and '20201231' group by date_trunc('month',date))
      select dd::text,close from days left join rawdata.index_global on ts_code='N225' and trade_date=dd order by 1""")
    cn = query("""select max(cal_date) filter(where is_open=1)::text from rawdata.others_calendar where exchange='SSE'
       and cal_date between '20100101' and '20131231' group by date_trunc('month',cal_date)
       having count(distinct cal_date)=extract(day from date_trunc('month',max(cal_date))+interval '1 month - 1 day') order by 1""")
    for items, n in [(hk, 132), (jp, 132), (cn, 48)]:
        check(len(items) == n and len({v[0][:7] for v in items}) == n, "calendar")
    for d, nd, co, tech, n in hk:
        check(
            nd
            and nd > 0
            and co
            and co > 0
            and n == 6
            and (d < "2020-07-27" or (tech and tech > 0)),
            (d, nd, co, tech, n),
        )
    check(all(x and x > 0 for d, x in jp), "Tokyo close")
    return dict(hk=hk, jp=jp, cn=cn)


def targets(cal):
    keys = []
    for c in ALL:
        days = cal["cn" if c not in CODES else "jp" if c == "N225.GI" else "hk"]
        for d, *_ in days:
            if c == "HSTECH.HI" and d < "2020-07-27":
                continue
            keys.extend((c, d, f) for f in fields(c))
    check(len(set(keys)) == len(keys) == 1446, "scope")
    return sorted(keys, key=lambda k: (k[1], k[0], k[2]))


def existing():
    check(
        query("select current_database(),pg_is_in_recovery()") == [("alphadb", False)],
        "primary",
    )
    return set(
        query(
            """select code,obs_date::text,field from rawdata.p0_observation where code=any(%s)
       union all select code,obs_date::text,'close' from rawdata.p1_observation where code=%s""",
            (ALL, NH),
        )
    )


def scan(keys):
    catalog = ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json"
    forms = {fx(k): k for k in keys}
    checks = Counter()
    sel = set(keys)
    for v in read(catalog)["rows"]:
        checks["catalog"] += 1
        check(v["formula"] not in forms, ("found catalog key", v["formula"]))
    for p in D.parent.glob("wind*/*.sent"):
        if p.parent == D:
            continue
        checks["prior_sent_files"] += 1
        data = p.read_text(encoding="utf-8-sig")
        if not any(c in data for c in ALL):
            continue
        v = json.loads(data)
        if isinstance(v, dict):
            for k in v.get("keys", []):
                if isinstance(k, list) and len(k) in (3, 4):
                    key = tuple(k) if len(k) == 3 else (k[2], k[1], k[3])
                    check(key not in sel, ("already sent", p, key))
        for f in re.findall(r"=WSS\([^)]*\)", data.replace('\\"', '"')):
            check(f not in forms, ("cached", p, f))
    for p in (Path.home() / ".alphahome/wind_p0/cache").glob("*"):
        checks["p0_cache"] += 1
        check(not any(p.stem == profile(c) + "_" + d for c, d, f in keys), p)
    for p in DEFAULT_DIRECTORY.glob("*原频率.json"):
        checks["shared"] += 1
        data = p.read_text(encoding="utf-8-sig")
        if NH in data:
            check(
                not any(d in data for c, d, f in keys if c == NH),
                ("look up shared", p.name),
            )
    check(
        not query("""select profile,obs_date from wind.p0_request where
      (profile in ('global_value_ext','global_value_jp') and obs_date<'2021-01-01') or
      (profile='bond_risk' and obs_date<'2014-01-01')"""),
        "claimed",
    )
    return dict(checks)


def makeplan():
    cal = sessions()
    keys = targets(cal)
    db = existing()
    need = [k for k in keys if k not in db]
    known = scan(need)
    early = [
        k
        for k in need
        if k[1][:7]
        in (("2020-07", "2020-12") if k[0] == "HSTECH.HI" else ("2010-01", "2010-06"))
    ]
    data = dict(
        at=now(),
        cal=cal,
        keys=keys,
        pilot=early,
        need=need,
        scans=known,
        reused=len(keys) - len(need),
        cap=len(need),
    )
    save(D / "plan.json", data)
    print(sha(data), len(need), len(early), known, Counter(k[0] for k in need))


def loadplan(h):
    plan = read(D / "plan.json")
    check(
        sha(plan) == h
        and plan["cap"] <= 1446
        and plan["keys"] == list(map(list, targets(plan["cal"]))),
        "plan drift",
    )
    return plan


def previous(h):
    sent = set()
    for p in D.glob("*.sent"):
        r = read(p)
        check(r["plan"] == h, p)
        for x in r["keys"]:
            k = tuple(x)
            check(k not in sent, k)
            sent.add(k)
    return sent


def audit(name, h):
    marker = read(D / (name + ".sent"))
    data = read(D / (name + ".json"))
    check(
        sha(data["rows"]) == data["hash"]
        and marker["plan"] == h
        and datetime.fromisoformat(data["observed_at"])
        >= datetime.fromisoformat(marker["at"]),
        name,
    )
    good = {}
    issues = {}
    for x, r in zip(marker["keys"], data["rows"], strict=True):
        k = tuple(x)
        c, d, f = k
        check(
            (c, f, fx(k), "tradeDate=" + d)
            == (r["code"], r["field"], r["formula"], r["options"]),
            k,
        )
        if r["status"] == "value" and not r["error"] and acceptable(k, r["value"]):
            good[k] = (r["value"], data["observed_at"], name)
        else:
            issues[k] = [r["status"], r["value"], r["error"]]
    return good, issues


def submit(label, keys, h):
    plan = loadplan(h)
    keys = list(map(tuple, keys))
    sent = previous(h)
    check(
        0 < len(keys) <= 150
        and len(set(keys)) == len(keys)
        and not sent.intersection(keys)
        and len(sent) + len(keys) <= plan["cap"]
        and set(keys) <= set(map(tuple, plan["need"])),
        "budget or duplicate",
    )
    check(not (set(keys) & existing()), "already in DB")
    dest = D / (label + ".json")
    check(not dest.exists(), "receipt exists")
    save(D / (label + ".sent"), dict(at=now(), keys=keys, plan=h))
    frame = wind_excel.wss_jobs(
        [dict(code=c, trade_date=d, field=f) for c, d, f in keys],
        batch_size=len(keys),
        timeout=195,
    )
    rows = frame.to_dict("records")
    for r in rows:
        if type(r["value"]) is float and not math.isfinite(r["value"]):
            r["value"] = None
    save(dest, dict(rows=rows, hash=sha(rows), observed_at=now()))
    ok, bad = audit(label, h)
    print(
        label,
        len(ok),
        "valid",
        len(bad),
        "invalid",
        list(bad.items())[:5],
        "cumulative",
        len(sent) + len(keys),
        flush=True,
    )
    return ok, bad


if __name__ == "__main__":
    if sys.argv[1] == "plan":
        makeplan()
    elif sys.argv[1] == "pilot":
        h = sys.argv[2]
        plan = loadplan(h)
        check(len(plan["pilot"]) <= 34 and not previous(h), "pilot")
        ok, bad = submit("pilot", plan["pilot"], h)
        for k, (v, _, _) in sorted(ok.items()):
            print(*k, round(v, 6))
