"""Small-sample Wind audit. Never publish facts or change scheduled jobs."""

import sys
import json
import math
import hashlib
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import Counter
from contextlib import closing
from psycopg2 import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.sources.wind import wind_excel as wind
from alphahome.fetchers.sources.wind.wind_excel._inputs import formula

D = Path(__file__).resolve().parent
ROOT = D.parents[1]
W = Path("C:/Wind/Wind.NET.Client/WindNET")
T = ["2026-11-30", "2021-01-29"]
NAMES = {
    "NDX.GI": "纳斯达克100",
    "HSTECH.HI": "恒生科技",
    "HSCEI.HI": "恒生中国企业指数",
    "N225.GI": "日经225",
    "SXXP.GI": "欧洲STOXX600",
    "892400.MI": "MSCI全球",
    "991000.MI": "MSCI发达市场(除美国)",
    "891800.MI": "MSCI新兴市场",
}
VAL = ["pe_ttm", "pb_lf", "dividendyield2"]
CAT = ROOT / "outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json"


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def save(p, v):
    with p.open("x", encoding="utf8") as fp:
        json.dump(v, fp, ensure_ascii=False, allow_nan=False, indent=1)


def sha(v):
    return hashlib.sha256(
        json.dumps(v, ensure_ascii=False, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def now():
    return datetime.now(ZoneInfo("Asia/Shanghai")).isoformat()


def check(ok, msg):
    if not ok:
        raise ValueError(str(msg))


def query(q, args=()):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(q, args)
            return cur.fetchall()


def fx(k):
    c, d, f = k
    return formula("WSS", c, f, options="tradeDate=" + d)


def evidence():
    check(
        query("select current_database(),pg_is_in_recovery()") == [("alphadb", False)],
        "database",
    )
    sec = (
        (W / "tmp/HQ/SecurityInfo/SecurityInfo_1.dat")
        .read_text(encoding="gb18030", errors="replace")
        .splitlines()
    )
    src = {}
    for c in tuple(NAMES)[:4]:
        hits = [row for row in sec if "," + c + "," in row and NAMES[c] in row]
        check(hits, c)
        src[c] = "Wind SecurityInfo_1.dat, " + NAMES[c]
    secid = "1000034039000000"
    mapping = (
        (W / "etc/base/IndexSectors.dat")
        .read_text(encoding="gb18030", errors="replace")
        .splitlines()
    )
    check("SXXP.GI," + secid in mapping and "SXXP.DF," + secid in mapping, "SXXP")
    check(
        secid + '" n="欧洲STOXX600"'
        in (W / "etc/base/SysGrp.xml").read_text(encoding="utf-8-sig"),
        "STOXX",
    )
    src["SXXP.GI"] = "Wind IndexSectors.dat + SysGrp.xml, " + secid
    for c, n in query(
        "select ts_code,name from rawdata.index_basic where ts_code=any(%s)",
        (list(NAMES)[5:],),
    ):
        check(NAMES[c] == n, c)
        src[c] = "rawdata.index_basic, " + n
    check(set(src) == set(NAMES), "scope")
    sessions = query(
        """select series_id,date::text from rawdata.global_exchange_sessions where date=any(%s::date[])
       and series_id=any(%s) order by 1,2""",
        (T, ["XHKG", "XNYS", "XTKS", "XETR", "XPAR", "XLON", "XSWX"]),
    )
    check(len(sessions) == 14, "calendar")
    check(
        len(
            query(
                "select date,series_id from rawdata.global_equity_net_return where date=any(%s::date[]) and series_id in ('892400','991000','891800') and value>0",
                (T,),
            )
        )
        == 6,
        "MSCI",
    )
    return dict(codes=src, sessions=sessions, dates=T, fields=VAL, cap=100)


def send(label, keys):
    check(
        not (D / "audit.json").exists(),
        "Archived pilot. Use audit.py for offline checks.",
    )
    keys = list(map(tuple, keys))
    previous = [tuple(k) for marker in D.glob("*.sent") for k in read(marker)["keys"]]
    check(
        0 < len(keys) <= 48
        and len(previous + keys) == len(set(previous + keys)) <= 100,
        "duplicate or budget",
    )
    check(all(c in NAMES and d in T for c, d, f in keys), "scope")
    cache = read(CAT)["rows"]
    for k in keys:
        check(
            any(
                r["api"] == "WSS" and r["status"] == "样本可取" and r["field"] == k[2]
                for r in cache
            ),
            ("no evidence", k),
        )
        check(not any(r["formula"] == fx(k) for r in cache), ("cache", k))
    known = set(
        query(
            "select code,obs_date::text,field from rawdata.p0_observation where code=any(%s)",
            (list(NAMES),),
        )
    )
    check(not set(keys) & known, "database already has data")
    save(
        D / (label + ".sent"), dict(keys=keys, formulas=[fx(k) for k in keys], at=now())
    )
    data = wind.wss_jobs(
        [dict(code=c, trade_date=d, field=f) for c, d, f in keys],
        batch_size=len(keys),
        timeout=150,
    )
    ts = now()
    rows = []
    for k, r in zip(keys, data.to_dict("records"), strict=True):
        check((r["code"], r["field"], r["formula"]) == (k[0], k[2], fx(k)), k)
        if isinstance(r["value"], float) and not math.isfinite(r["value"]):
            r["value"] = None
        rows.append(dict(**r, trade_date=k[1], observed_at=ts, api="WSS"))
    save(D / (label + ".json"), dict(rows=rows, sha256=sha(rows)))
    print(
        label,
        len(keys),
        "overall",
        len(previous + keys),
        Counter(r["status"] for r in rows),
    )
    for c in NAMES:
        a = [(r["field"], r["value"], r["error"][:45]) for r in rows if r["code"] == c]
        if a:
            print(c, a)


def main(action):
    if action == "identify":
        save(D / "sources.json", evidence())
        send("identify", [(c, T[0], "sec_name") for c in list(NAMES)[4:]])
    elif action == "valuation":
        check(read(D / "selected.json")["codes"] == list(NAMES), "identity")
        send("valuation", [(c, d, f) for c in NAMES for d in T for f in VAL])
    elif action == "control":
        prior = read(D / "valuation.json")["rows"]
        check(
            len(prior) == 48
            and all(
                r["status"] == "blank" for r in prior if r["code"] in list(NAMES)[4:]
            ),
            "control scope",
        )
        keys = [(c, T[0], "close") for c in list(NAMES)[4:]]
        NAMES["SXXP.DF"] = "欧洲STOXX600 备用标识"
        send(action, keys + [("SXXP.DF", T[0], f) for f in ["close", "sec_name", *VAL]])
    elif action == "forecast":
        cfg = read(D / (action + ".plan"))
        check(cfg["evidence"] and all(k[2] not in VAL for k in cfg["keys"]), "evidence")
        send(action, cfg["keys"])


if __name__ == "__main__":
    main(sys.argv[1])
