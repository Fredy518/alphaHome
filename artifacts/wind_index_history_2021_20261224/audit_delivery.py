"""Fresh read-only reconciliation of the 2021-01 to 2026-11 delivery. No add-in imports."""

from collections import Counter, defaultdict
from contextlib import closing
import csv
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import sys
import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from alphahome.common.config_manager import get_database_url

D = Path(__file__).resolve().parent
SCOPE = D.parent / "wind_index_scope_20261224"
FIELDS = ["estpe_fy1", "west_netprofit_fy1", "west_netprofit_ftm"]


def read(f):
    return json.loads(f.read_text(encoding="utf8"))


def digest(f):
    return hashlib.sha256(f.read_bytes()).hexdigest()


def check(ok, why):
    if not ok:
        raise ValueError(str(why))


def save_csv(name, rows):
    p = D / name
    with p.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerows(rows)
    with p.open(encoding="utf-8-sig", newline="") as stream:
        data = list(csv.reader(stream))
    check(
        len(data) == len(rows) and all(len(row) == len(rows[0]) for row in data), p.name
    )
    return digest(p)


def source_keys():
    facts = {}
    for r in read(D / "original_682.json"):
        d, c = r[:2]
        for f, v in zip(FIELDS, r[2:5], strict=True):
            k = (d, c, f)
            check(k not in facts, k)
            facts[k] = (v, datetime.fromisoformat(r[6]), "AlphaDB原有")
    check(len(facts) == 2046, "old facts")
    sent = list(D.glob("*.sent"))
    check(len(sent) == 20, "batch count")
    early = read(SCOPE / "early.json")
    for r in early:
        k = tuple(r["key"])
        check(k not in facts and r["status"] == "value", k)
        facts[k] = (
            r["value"],
            datetime.fromisoformat(r["observed_at"]),
            "早期样本复用",
        )
    check(len(facts) == 2061, "early facts")
    i = 0
    for fn in sorted(sent):
        cells = read(fn.with_suffix(".json"))["rows"]
        expected = read(fn)["keys"]
        for v, r in zip(expected, cells, strict=True):
            d, c, f = v
            k = (d, c, f)
            check(
                k not in facts and k == (r["trade_date"], r["ts_code"], r["field"]), k
            )
            check(r["formula"] == f'=WSS("{c}","{f}","tradeDate={d}")', k)
            check(
                r["status"] == "value" and not r["error"] and math.isfinite(r["value"]),
                k,
            )
            facts[k] = (r["value"], datetime.fromisoformat(r["observed_at"]), fn.stem)
            i += 1
    check(i == 7419 and len(facts) == 9480, "volume")
    return facts


def pull_db():
    with closing(psycopg2.connect(get_database_url())) as db:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with db.cursor() as cur:
            cur.execute("""SELECT u.ts_code,u.name,u.category,b.list_date::text,u.published_on::text
              FROM wind.index_ftm_universe u JOIN rawdata.index_basic b USING(ts_code) ORDER BY 1""")
            meta = {}
            for c, n, g, t, t2 in cur.fetchall():
                check(t == t2, c)
                meta[c] = (n, g, t)
            cur.execute("""SELECT max(cal_date)::text FROM rawdata.others_calendar
             WHERE exchange='SSE' AND is_open=1 AND cal_date BETWEEN '20210101' AND '20261130'
             GROUP BY extract(year FROM cal_date),extract(month FROM cal_date) ORDER BY 1""")
            dates = [d for (d,) in cur.fetchall()]
            cur.execute("""SELECT trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at
              FROM rawdata.index_ftm_monthly WHERE trade_date BETWEEN '20210101' AND '20261130' ORDER BY 1,2""")
            rows = cur.fetchall()
            cur.execute(
                """SELECT trade_date::text,ts_code,total_mv FROM rawdata.index_dailybasic
                 WHERE trade_date BETWEEN '20210101' AND '20261130' AND total_mv>0 AND ts_code=any(%s)""",
                (list(meta),),
            )
            caps = {(d, c): float(v) for d, c, v in cur.fetchall() if d in dates}
    return meta, dates, rows, caps


def main():
    facts = source_keys()
    meta, ds, rows, caps = pull_db()
    expected = {(d, c) for d in ds for c, (n, g, t) in meta.items() if d >= t}
    check(
        len(meta) == 47 and len(ds) == 71 and len(rows) == len(expected) == 3160,
        "coverage",
    )
    check({r[:2] for r in rows} == expected, "keys")
    out = [
        [
            "月末交易日",
            "代码",
            "指数名称",
            "类别",
            "FY1_PE_倍",
            "FY1预测净利润_元",
            "FTM预测净利润_元",
            "本地推算FTM_PE_倍",
            "估值状态",
            "实际采集时间",
            "来源",
        ]
    ]
    bycode = defaultdict(list)
    bydate = defaultdict(dict)
    diffs = []
    for d, c, pe, y, n, ftm, t in rows:
        parts = [facts[d, c, f] for f in FIELDS]
        check(
            [pe, y, n] == [r[0] for r in parts] and t == max(r[1] for r in parts),
            (d, c),
        )
        check(len({r[2] for r in parts}) == 1, (d, c, "mixed sources"))
        check(pe * y > 0 and n != 0, (d, c))
        if min(pe, y, n) > 0:
            check(
                ftm is not None and math.isclose(ftm, pe * (y / n), rel_tol=1e-12),
                (d, c, "PE"),
            )
            state = "三项为正"
        else:
            check(ftm is None, (d, c, "loss"))
            state = "FTM亏损" if n < 0 else "FY1亏损，FTM转正"
        if (d, c) in caps:
            diffs.append((abs(caps[d, c] / (pe * y) - 1), d, c))
        label = "宽基" if meta[c][1] == "broad" else "申万一级"
        out.append(
            [d, c, meta[c][0], label, pe, y, n, ftm, state, t.isoformat(), parts[0][2]]
        )
        bycode[c].append((d, state, parts[0][2]))
        bydate[d][c] = (pe, y, n, ftm, state)
    groups = [
        [
            "代码",
            "指数名称",
            "类别",
            "正式发布日",
            "首个观察日",
            "最后观察日",
            "应有月数",
            "实际月数",
            "可推算PE月数",
            "FY1亏损但FTM转正月数",
            "FTM亏损月数",
            "本次新取月数",
            "样本复用月数",
            "原有月数",
        ]
    ]
    for c, (n, g, t) in meta.items():
        z = bycode[c]
        s = Counter(r[1] for r in z)
        sources = Counter(r[2] for r in z)
        groups.append(
            [
                c,
                n,
                "宽基" if g == "broad" else "申万一级",
                t,
                z[0][0],
                z[-1][0],
                sum(t <= d for d in ds),
                len(z),
                s["三项为正"],
                s["FY1亏损，FTM转正"],
                s["FTM亏损"],
                sum(v for k, v in sources.items() if "Q" in k),
                sources["早期样本复用"],
                sources["AlphaDB原有"],
            ]
        )
    months = [
        [
            "月末交易日",
            "应有指数数",
            "实际指数数",
            "宽基",
            "申万一级",
            "三项原值数量",
            "可推算PE数",
            "中证800加总校验差额_FY1_元",
            "中证800加总校验差额_FTM_元",
        ]
    ]
    for d, z in bydate.items():
        e = [
            round(z["000300.SH"][i] + z["000905.SH"][i] - z["000906.SH"][i], 5)
            for i in [1, 2]
        ]
        b = sum(meta[c][1] == "broad" for c in z)
        months.append(
            [
                d,
                sum(t <= d for n, g, t in meta.values()),
                len(z),
                b,
                len(z) - b,
                len(z) * 3,
                sum(r[3] is not None for r in z.values()),
                *e,
            ]
        )
    summary = dict(
        existing=2046,
        reused=15,
        fetched=7419,
        matched=len(facts),
        total=len(rows),
        months=len(ds),
        codes=len(meta),
        per_year=dict(Counter(d[:4] for d, c in expected)),
        statuses=dict(Counter(r[8] for r in out[1:])),
        capitalisation_control=dict(
            n=len(diffs),
            max_abs=max(diffs),
            within_1pct=sum(v[0] <= 0.01 for v in diffs),
        ),
        csi_profit_max_abs=max(abs(x) for row in months[1:] for x in row[-2:]),
        csi_exception_months=[
            row[0] for row in months[1:] if max(map(abs, row[-2:])) > 2
        ],
        raw_sha256=save_csv("Wind指数盈利预期_202101至202611.csv", out),
        coverage_sha256=save_csv("分指数覆盖与盈亏.csv", groups),
        calendar_sha256=save_csv("逐月完整性与加总核对.csv", months),
    )
    (D / "independent_audit.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf8"
    )
    print(summary)


if __name__ == "__main__":
    main()
