"""Produce dated receipts and a portable research database from frozen evidence."""

import json
import sqlite3
from contextlib import closing
from probe import wind
from p0_probe import BASE
from catalog import DEST
from wind_excel._snapshots import GROUPS, _checked

folder = DEST / "P0采集"


def dump(p, data):
    p.write_text(
        json.dumps(data, ensure_ascii=False, allow_nan=False, indent=1), encoding="utf8"
    )


def publish():
    cache = folder / "cache"
    cache.mkdir(exist_ok=True, parents=True)
    data = json.loads((DEST / "Wind实测目录.json").read_text(encoding="utf8"))
    ref = json.loads((BASE / "reuse.json").read_text(encoding="utf8"))
    issuer = json.loads((BASE / "issuer.json").read_text(encoding="utf8"))
    rows = data["rows"]
    dest = folder / "Wind_P0.sqlite"
    tmp = folder / "Wind_P0.build"
    if tmp.exists():
        raise FileExistsError(tmp)
    with closing(sqlite3.connect(tmp)) as db:
        db.executescript("""
        CREATE TABLE observation (profile TEXT, obs_date TEXT, code TEXT, field TEXT, value REAL NOT NULL,
         unit TEXT, source TEXT, observed_at TEXT, PRIMARY KEY(profile,obs_date,code,field));
        CREATE TABLE definition (profile TEXT,code TEXT,field TEXT,title TEXT,unit TEXT,api TEXT,PRIMARY KEY(profile,code,field));
        CREATE TABLE spread_bp (obs_date TEXT PRIMARY KEY,cn5_pct REAL,cn10_pct REAL,aaa_minus_cgb_5y REAL,aaa_minus_cgb_10y REAL,
          aaa_minus_cdb_1y REAL,aaa_minus_cdb_10y REAL);
        CREATE TABLE issuer_check (code TEXT,obs_date TEXT,wealth REAL,cf_duration REAL,mv_duration REAL,cf_convexity REAL,mv_convexity REAL,
          cf_ytm_pct REAL,mv_ytm_pct REAL,term_years REAL,source TEXT,PRIMARY KEY(code,obs_date));
        CREATE TABLE evidence (name TEXT PRIMARY KEY, reason TEXT);
        CREATE VIEW macro_vintages AS SELECT obs_date, MAX(CASE WHEN field='M6179492' THEN value END) AS current_value,
        MAX(CASE WHEN field='M6179495' THEN value END) AS initial_value,
        ROUND(MAX(CASE WHEN field='M6179492' THEN value END)-MAX(CASE WHEN field='M6179495' THEN value END),6) AS difference
        FROM observation WHERE profile='macro_month' GROUP BY obs_date;
        """)
        db.executemany(
            "INSERT INTO evidence VALUES (?,?)",
            [
                (
                    "observation",
                    "Wind 插件原值。历史归档仅保留文件日期，实际接收时间未知。WSS 与 WSD 同日同值时保留 WSS。",
                ),
                (
                    "spread_bp",
                    "本地同日曲线相减乘 100。国债基准为 rawdata.macro_bond_rate 的 CN 5y 或 10y。国开基准单列。",
                ),
                (
                    "issuer_check",
                    "中债官网交叉核对，非 Wind 字段。cf 指现金流法，mv 指市值法。",
                ),
                (
                    "macro_vintages",
                    "社融政府债券当月值、初值及差额，亿元。月末不是可知日。",
                ),
                (
                    "coverage",
                    "2024-01-02 至 2026-11-30 复用已有曲线，另取 2026-12-18 一天。未填补中间日期。",
                ),
            ],
        )
        for code, d in issuer.items():
            for stamp in sorted(d["CFZS"]):
                vals = [
                    d[k][stamp]
                    for k in [
                        "CFZS",
                        "PJXJLFJQ",
                        "PJSZFJQ",
                        "PJXJLFTX",
                        "PJSZFTX",
                        "PJDQSYL",
                        "PJSZFDQSYL",
                        "PJDCQ",
                    ]
                ]
                db.execute(
                    "INSERT INTO issuer_check VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        code,
                        stamp,
                        *vals,
                        "https://yield.chinabond.com.cn/cbweb-mn/indices/single_index_query",
                    ),
                )
        titles = {
            "pe_ttm": "滚动市盈率",
            "pb_lf": "市净率",
            "dividendyield2": "近十二个月股息率",
            "duration": "久期",
            "convexity": "凸性",
        }
        valid = [r for r in rows if r["status"] == "样本可取"]
        index = {
            (r["code"], r["field"], r["period"]): r for r in valid if r["api"] == "WSS"
        }
        edb = {
            r["code"]: r for r in valid if r["api"] == "EDB" and r["batch"] == "P0采集"
        }
        for group in GROUPS:
            p = wind.snapshot_plan(group, "2026-11-30")
            for cell in p["cells"]:
                code, field = cell["code"], cell["field"]
                db.execute(
                    "INSERT INTO definition VALUES(?,?,?,?,?,?)",
                    (
                        group,
                        code,
                        field,
                        cell.get("title", titles.get(field)),
                        cell["unit"],
                        p["api"],
                    ),
                )
                if p["api"] == "WSS":
                    quotes = {}
                    for method in ("WSD", "WSS"):
                        for t in valid:
                            if (t["code"], t["field"], t["api"]) != (
                                code,
                                field,
                                method,
                            ):
                                continue
                            obs = (
                                t["observations"]
                                if method == "WSD"
                                else [dict(date=t["period"], value=t["sample"])]
                            )
                            for o in obs:
                                d = o["date"]
                                x = o["value"]
                                if d in quotes:
                                    assert abs(x - quotes[d][0]) < 1e-5, (code, d)
                                quotes[d] = (x, method, t["checked_at"])
                    for d, (x, method, ts) in quotes.items():
                        db.execute(
                            "INSERT INTO observation VALUES(?,?,?,?,?,?,?,?)",
                            (group, d, code, field, x, cell["unit"], method, ts),
                        )
            stamps = {
                "bond_risk": ["2025-12-30", "2026-12-18"],
                "global_value": ["2025-12-30", "2026-12-18"],
                "credit_curve": ["2026-12-18"],
                "macro_month": ["2026-11-30"],
            }[group]
            for stamp in stamps:
                plan = wind.snapshot_plan(group, stamp)
                items = []
                for v in plan["cells"]:
                    t = (
                        index[v["code"], v["field"], stamp]
                        if plan["api"] == "WSS"
                        else edb[v["code"]]
                    )
                    row = dict(**v, value=t["sample"], observed_at=t["checked_at"])
                    if plan["api"] == "EDB":
                        assert t["observations"][0]["date"] == stamp
                        row["provider_updated"] = t["metadata"]["更新时间"]
                    items.append(row)
                _checked(plan, items)
                file = cache / f"{group}_{stamp}.json"
                payload = dict(plan=plan, rows=items)
                if file.exists():
                    if json.loads(file.read_text(encoding="utf8")) != payload:
                        raise ValueError(f"Conflicting receipt {file}")
                else:
                    dump(file, payload)
                assert (
                    len(wind.snapshot(group, stamp, cache_dir=cache)) == plan["values"]
                )
        for r in ref["records"]:
            group = "credit_curve" if r["kind"] == "中债" else "macro_month"
            for code, x in r["values"].items():
                t = ref["definitions"][code]
                source = t["file"] if r["source"] == "archive" else "EDB"
                at = None if r["source"] == "archive" else edb[code]["checked_at"]
                db.execute(
                    "INSERT INTO observation VALUES(?,?,?,?,?,?,?,?)",
                    (group, r["date"], code, code, x, t["unit"], source, at),
                )
            if group == "credit_curve":
                db.execute(
                    "INSERT INTO spread_bp VALUES(?,?,?,?,?,?,?)",
                    (
                        r["date"],
                        r["cn5"],
                        r["cn10"],
                        *(
                            r["bp"][f"aaa_minus_{key}"]
                            for key in ("cgb_5y", "cgb_10y", "cdb_1y", "cdb_10y")
                        ),
                    ),
                )
        db.commit()
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        print(
            db.execute(
                "SELECT profile,count(*),count(distinct obs_date) FROM observation GROUP BY 1"
            ).fetchall()
        )
        print(
            db.execute(
                "SELECT * FROM spread_bp ORDER BY obs_date desc LIMIT 1"
            ).fetchone()
        )
        print(
            db.execute(
                "SELECT * FROM macro_vintages ORDER BY obs_date desc LIMIT 1"
            ).fetchone()
        )
    tmp.replace(dest)
    dump(folder / "中债发布方对照.json", issuer)
    dump(folder / "曲线及宏观历史.json", ref)


if __name__ == "__main__":
    publish()
