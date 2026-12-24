"""Read-only audit of the frozen 47-index pilot. Never invokes Wind."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
import math

from assess import (
    D,
    F,
    LATEST,
    BASE,
    query,
    read,
    save,
    guard,
    fx,
    digest,
    wind,
)
import statistics as st

P = read(D / "plan.json")
sign = digest(P)
guard(
    sign == "94b3a46b63a8c34eb4b573774bbb313604b3f8a05e679d58b05009b9efb58ab8",
    "plan changed",
)
U = P["universe"]
expected = {
    (d, c, f) for c, r in U.items() for d in P["dates"] if d >= r["listed"] for f in F
}
all_values = {}
for k, (v, t, origin) in P["reused"]:
    guard(origin == "AlphaDB" and k[1] in BASE, k)
    all_values[tuple(k)] = (v, t, origin)
dbrows = query("""select trade_date::text,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,observed_at
                 from rawdata.index_ftm_monthly where trade_date between '20210101' and '20261130'""")
for d, c, pe, fy, ft, t in dbrows:
    if c in BASE:
        for f, v in zip(F, [pe, fy, ft]):
            guard(all_values[d, c, f][:2] == (v, t.isoformat()), (d, c, f))
guard(len(all_values) == 426, "cached")
samples = []
for batch, jobs in P["jobs"].items():
    r = read(D / (batch + ".sent"))
    data = read(D / (batch + ".json"))
    guard(r["plan"] == sign and jobs == r["keys"] == [x["key"] for x in data], batch)
    for item in data:
        k = tuple(item["key"])
        raw = item["value"]
        guard(k in expected and k not in all_values, k)
        guard(
            item["formula"] == fx(k) and item["field"] == k[2] and item["code"] == k[1],
            k,
        )
        guard(
            item["status"] == "value"
            and not item["error"]
            and type(raw) in (float, int)
            and math.isfinite(raw)
            and raw not in (-999999, 0),
            k,
        )
        guard(
            datetime.fromisoformat(item["observed_at"])
            >= datetime.fromisoformat(r["at"]),
            k,
        )
        all_values[k] = (raw, item["observed_at"], batch)
        samples.append(
            dict(
                trade_date=k[0],
                ts_code=k[1],
                field=k[2],
                value=raw,
                api="WSS",
                formula=item["formula"],
                observed_at=item["observed_at"],
                receipt=batch + ".json",
            )
        )
guard(
    len(expected) == 9480 and len(samples) == 150 and len(all_values) == 576, "budget"
)
left = expected - set(all_values)
guard(not any(d == LATEST for d, c, f in left), "incomplete cross section")
guard(len({(d, c) for d, c, f in left}) * 3 == len(left), "incomplete month")


def write_one(name, obj):
    p = D / name
    if p.exists():
        guard(read(p) == obj, "changed after verification " + name)
    else:
        save(p, obj)


write_one("Wind_WSS_150.json", dict(plan=sign, rows=samples, sha256=digest(samples)))

scap = {
    (d, c): (m, n, float(cap))
    for d, c, m, n, cap in query("""WITH days AS (SELECT DISTINCT trade_date AS d,ts_code AS code FROM rawdata.index_ftm_monthly WHERE ts_code='801120.SI'
 UNION SELECT '2026-11-30'::date,industry_code FROM pit.pit_industry_fttm_monthly
 WHERE industry_level='L1' AND classification_source='sw' AND obs_date='20261130'
 UNION VALUES ('2021-01-29'::date,'801780.SI'),('2021-12-31'::date,'801980.SI')),
members AS (SELECT DISTINCT d,code,m.ts_code FROM days
 JOIN rawdata.index_swmember m ON m.l1_code=code AND m.in_date<=d AND (m.out_date IS NULL OR m.out_date>d)
 WHERE right(m.ts_code,3) IN ('.SH','.SZ'))
SELECT d::text,code,count(*),count(s.total_mv),sum(s.total_mv)*10000
FROM members m LEFT JOIN rawdata.stock_dailybasic s ON s.ts_code=m.ts_code AND s.trade_date=m.d AND s.total_mv>0
GROUP BY 1,2 ORDER BY 1,2""")
}
icap = {
    (d, c): float(cap)
    for d, c, cap in query("""select trade_date::text,ts_code,total_mv from rawdata.index_dailybasic
    where ((ts_code='000300.SH' and trade_date between '20210101' and '20261130') or trade_date='20261130') and total_mv>0""")
}
local = {
    c: (v, ok)
    for c, v, ok in query("""select universe_code,index_fttm_np,is_eligible from pit.pit_index_fttm_monthly where obs_date='20261130'
  union all select industry_code,industry_fttm_np,is_eligible from pit.pit_industry_fttm_monthly
  where obs_date='20261130' and industry_level='L1' and classification_source='sw'""")
}
revisions = dict(
    query(
        "select universe_code,is_revision_eligible from pit.pit_earnings_revision_monthly where obs_date='20261130'"
    )
)


def localstatus(c, z):
    return "无对应行" if c not in z else "通过" if z[c] else "未通过"


def to_csv(name, rows):
    path = D / name
    with path.open("w", encoding="utf-8-sig", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=rows[0].keys())
        w.writeheader()
        w.writerows(rows)


comparison = []
out = []
diff = defaultdict(list)
neg = []
for d, c in sorted({(d, c) for d, c, f in all_values}):
    a, y, n = [all_values[d, c, f][0] for f in F]
    g = U[c]["group"]
    guard(a * y > 0, (d, c))
    status = (
        "可按现规则推算"
        if min(a, y, n) > 0
        else "FTM亏损"
        if n < 0
        else "FY1亏损，FTM转正"
    )
    derived = (
        wind.ftm_pe(fy_pe=a, fy_profit=y, ftm_profit=n) if min(a, y, n) > 0 else None
    )
    if derived is not None:
        guard(math.isclose(derived, a * y / n, rel_tol=1e-12), [c, d])
    if min(a, y, n) < 0:
        neg.append([d, c, status])
    total, found, mv = scap.get((d, c), (None, None, icap.get((d, c))))
    gap = mv / (a * y) - 1 if mv is not None else None
    if gap is not None:
        if d == LATEST:
            diff[g].append(abs(gap))
        if c in BASE:
            diff[c].append(abs(gap))
        if d != LATEST and c not in BASE:
            diff[c].append(abs(gap))
    row = {
        "日期": d,
        "组别": "申万一级" if g == "sw_l1" else "宽基",
        "代码": c,
        "名称": U[c]["name"],
        "FY1_PE_倍": a,
        "FY1利润_亿元": round(y / 1e8, 6),
        "FTM利润_亿元": round(n / 1e8, 6),
        "推算FTM_PE_倍": round(derived, 6) if derived is not None else None,
        "正值规则": status,
        "原始来源": all_values[d, c, F[0]][2],
        "Wind隐含市值_亿元": round(a * y / 1e8, 6),
        "本地对照市值_亿元": round(mv / 1e8, 6) if mv else None,
        "本地相对偏差_百分数": round(gap * 100, 6) if gap is not None else None,
        "沪深行业成分去重数": total,
        "其中当日市值可得数": found,
    }
    comparison.append(row)
    if d == LATEST:
        targets = [x for x in expected if x[1] == c]
        pending = [x for x in left if x[1] == c]
        out.append(
            dict(
                row,
                本地FTTM质量=localstatus(c, {k: v[1] for k, v in local.items()}),
                本地修正指标质量=localstatus(c, revisions),
                指数发布日期=U[c]["listed"],
                计划首个交易月末=min(x[0] for x in targets),
                可规划月数=len(targets) // 3,
                已有Wind月数=(len(targets) - len(pending)) // 3,
                尚缺三字段单值=len(pending),
                尚缺仅FTM利润单值=len(pending) // 3,
                每月新增单值=0 if c in BASE else 3,
            )
        )
guard(len(out) == 47 and len(comparison) == 192, "output")
guard({r[1] for r in neg} == {"801010.SI", "801180.SI", "801230.SI"}, neg)
guard(len(diff["sw_l1"]) == 31 and len(diff["broad"]) == 6, "validation")
to_csv("47指数可用性与预算.csv", sorted(out, key=lambda r: (r["组别"], r["代码"])))
to_csv("历史样本与市值核对.csv", comparison)


def group_count(keys):
    return dict(Counter(U[c]["group"] for d, c, f in keys))


summary = dict(
    plan=sign,
    days=len(P["dates"]),
    all_expected=group_count(expected),
    reused=group_count(k for k, _ in P["reused"]),
    pilot=group_count(
        x["key"] for name in P["jobs"] for x in read(D / (name + ".json"))
    ),
    remaining=group_count(left),
    budget_by_start={
        date: sum(d >= date for d, c, f in left)
        for date in [
            "2021-01",
            "2022-01",
            "2023-01",
            "2024-01",
            "2025-01",
            "2025-12",
            "2026-01",
        ]
    },
    negatives=neg,
    local_FTTM=dict(Counter(r["本地FTTM质量"] for r in out)),
    local_revision=dict(Counter(r["本地修正指标质量"] for r in out)),
    cap_relative_abs={
        k: dict(
            n=len(v),
            median=st.median(v),
            max=max(v),
            within_1pct=sum(z <= 0.01 for z in v),
        )
        for k, v in diff.items()
    },
    fields_per_month={"full": 141, "ftm_only_new": 51, "full_quarterly_new": 81},
    total_new_raw=len(samples),
    raw_digest=digest(samples),
)
guard(sum(summary["remaining"].values()) == 8904, "left")
write_one("audit.json", summary)
print(summary)
