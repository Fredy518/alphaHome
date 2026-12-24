"""Assemble research-only data from saved publisher extracts and read-only AlphaDB exports. No network."""

from pathlib import Path
import csv
import json
import calendar
import statistics
from datetime import date, timedelta
from collections import Counter

D = Path(__file__).resolve().parent
P = D.parent / "issuer_valuations_20261224"
R = D / "results"
R.mkdir(exist_ok=True)


def read(p):
    return json.loads(p.read_text(encoding="utf-8-sig"))


def check(ok, msg):
    if not ok:
        raise ValueError(str(msg))


def export(filename, rows):
    check(len(rows) > 0, filename)
    with (R / filename).open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def last(d):
    x = date.fromisoformat(d[:7] + "-01")
    return x.replace(day=calendar.monthrange(x.year, x.month)[1]).isoformat()


def months(a, b):
    i = date.fromisoformat(a + "-01")
    while i.isoformat()[:7] <= b:
        yield i.isoformat()[:7]
        i = date.fromisoformat(last(i.isoformat())) + timedelta(days=1)


def factset():
    source = read(P / "factset_parser.json")
    first = [
        dict(
            url=r["source_url"],
            sha256=r["sha256"],
            report_date=r["publication_date"],
            pe_ntm=r["pe_ntm"],
            reuse=True,
        )
        for r in source
    ]
    requests = [read(p) for p in sorted((D / "fs").glob("*.json"))]
    out = []
    for r in first + requests:
        if not r.get("pe_ntm"):
            continue
        v = float(r["pe_ntm"])
        d = r["report_date"]
        check(
            3 < v < 60
            and len(r["sha256"]) == 64
            and r["url"].startswith("https://insight.factset.com/"),
            d,
        )
        if not r.get("reuse"):
            check(
                r["http"] == 200
                and r["lookup"] == d
                and "P/E" in r["label"]
                and date.fromisoformat(d).strftime("%B %d, %Y").replace(" 0", " ")
                in r["dates"],
                d,
            )
        out.append(
            dict(
                report_date=d,
                month=d[:7],
                pe_ntm=v,
                reused=int(bool(r.get("reuse"))),
                source_url=r["url"],
                sha256=r["sha256"],
                retrieved_at=r.get("observed_at"),
            )
        )
    out.sort(key=lambda r: r["report_date"])
    check(
        len({v["report_date"] for v in out})
        == len(out)
        == len({v["sha256"] for v in out}),
        "duplicate",
    )
    fs = {v["month"]: v for v in out if v["month"] <= "2026-11"}
    check(list(fs) == list(months("2016-12", "2026-11")), "FactSet gap")
    export("FactSet_周报实测.csv", out)
    export(
        "FactSet_分月.csv",
        [
            dict(
                **v,
                days_before_end=(
                    date.fromisoformat(last(k)) - date.fromisoformat(v["report_date"])
                ).days,
            )
            for k, v in fs.items()
        ],
    )
    return out, fs


def fed(vintage):
    z = read(D / f"fed{vintage}.json")
    check(
        "Forward Price-to-Earnings Ratio" == z["header"][1]
        and "month-end" in z["notes"][0]
        and "12 months" in z["notes"][0],
        vintage,
    )
    d = z["data"]
    check(len(d) == len(set(v[0] for v in d)) and d == sorted(d), "fed duplicates")
    series = {k[:7]: float(v) for k, v in d[:-1] if k >= "2010" and v}
    check(
        list(series) == list(months("2010-01", str(vintage) + "-09"))
        and all(3 < x < 60 for x in series.values()),
        vintage,
    )
    check(d[-1][0] == str(vintage) + "-10-01", "stub")
    return series


def dashboards():
    orig = read(P / "us_sources.json")
    fresh = read(D / "nasdaq_new.json")
    day_quotes = {a[0]: a[1:] for a in read(D / "date_check.json")["prices"]}
    nearby = read(D / "nearby.json")["prices"]
    out = []
    for r in sorted(orig + fresh, key=lambda a: (a["as_of"], a["benchmark"])):
        c, d = r["benchmark"], r["as_of"]
        fct = "eps_ntm" in r
        i = 0 if c == "NDX" else 1
        close = day_quotes[d][i]
        match = abs(close - r["display_close"]) <= (0.0051 if fct else 0.5001)
        candidates = (
            [
                x[0]
                for x in nearby
                if 0 < (date.fromisoformat(d) - date.fromisoformat(x[0])).days <= 7
                and abs(x[i + 1] - r["display_close"]) <= 0.5001
            ]
            if not match
            else []
        )
        v = r["pe_ntm"]
        if fct:
            check(abs(close / r["eps_ntm"] - v) <= 0.0501, "EPS")
        out.append(
            dict(
                provider="FactSet" if fct else "Nasdaq",
                code=c,
                as_of=d,
                publication_date=r.get("publication_date"),
                pe_ntm=v,
                report_price=r["display_close"],
                db_close=close,
                eps_reported=r.get("eps_ntm"),
                eps_implied=round(close / v, 5) if match else None,
                price_matched=match,
                other_close_date="|".join(candidates),
                source_url=r["source_url"],
            )
        )
    export("美国指数_同日核验.csv", out)
    paired = Counter(
        r["as_of"] for r in out if r["provider"] == "Nasdaq" and r["price_matched"]
    )
    check(len(paired) == 7 and set(paired.values()) == {2}, paired)
    return out


def ndx():
    z = read(D / "ndx_candidate.json")
    data = {d[:7]: float(v) for d, v in z["values"]}
    check(
        list(data) == list(months("2016-01", "2026-08")) and len(z["values"]) == 128,
        "NDX sample",
    )
    check(
        max(data, key=data.get) == "2020-08" and min(data, key=data.get) == "2016-02",
        "extremes",
    )
    for m, v in {
        "2020-08": 33.9,
        "2016-02": 17.2,
        "2020-03": 21.9,
        "2016-08": 19.8,
        "2021-08": 26.8,
        "2025-08": 25.5,
        "2026-08": 20.8,
    }.items():
        check(abs(data[m] - v) <= 0.05001, m)
    return data


def main():
    reports, fs = factset()
    fed26 = fed(2026)
    fed25 = fed(2025)
    nq = ndx()
    dash = dashboards()
    cal = read(D / "calendar.json")
    cc = {v[0][:7]: v for v in cal["rows"]}
    check(
        list(cc) == list(months("2010-01", "2026-11")) and len(cal["rows"]) == 203,
        "calendar",
    )
    sp_rows = []
    nd_rows = []
    wide = []
    changes = []
    for m, row in cc.items():
        _, day, sp, nd, *_ = row
        check(day[:7] == m and sp > 0 and nd > 0, "prices")
        v = fed26.get(m)
        old = fed25.get(m)
        z = fs.get(m)
        eps = round(sp / v, 6) if v else None
        if v:
            check(abs(eps * v - sp) < 1e-4, "implied")
            sp_rows.append(
                dict(
                    month=m,
                    price_date=day,
                    spx_close=sp,
                    fed_2026_11_forward_pe=v,
                    implied_eps=eps,
                    fed_2025_11_forward_pe=old,
                    pe_change_between_editions_pct=round(100 * (v / old - 1), 6)
                    if old
                    else None,
                    source_url=read(D / "fed2026.json")["url"],
                )
            )
            if old:
                changes.append((m, 100 * (v / old - 1)))
        candidate = nq.get(m)
        nd_eps = round(nd / candidate, 6) if candidate and m < "2026-08" else None
        if candidate:
            nd_rows.append(
                dict(
                    month=m,
                    forward_pe=candidate,
                    asof_verified=False,
                    reference_price_day=day if nd_eps else None,
                    reference_close=nd if nd_eps else None,
                    eps_if_month_end=nd_eps,
                    status="partial_2026-08-25" if not nd_eps else "unknown_quote_date",
                    issuer="There Is No Bubble / Trendonify",
                    source_url=read(D / "ndx_candidate.json")["url"],
                )
            )
        wide.append(
            dict(
                month=m,
                us_close_date=day,
                SPX_close=sp,
                SPX_fed_2026_11_pe=v,
                SPX_fed_implied_eps=eps,
                SPX_factset_report_date=z["report_date"] if z else None,
                SPX_factset_report_pe=z["pe_ntm"] if z else None,
                NDX_close=nd,
                NDX_research_pe=candidate,
                NDX_eps_if_month_end=nd_eps,
                NDX_quality="quote_date_unknown"
                if nd_eps
                else ("partial_2026-08-25" if candidate else "missing"),
            )
        )
    check(
        len(sp_rows) == 201 and len(nd_rows) == 128 and len(changes) == 189, "coverage"
    )
    export("标普500_美联储月末.csv", sp_rows)
    export("纳指100_月度候选.csv", nd_rows)
    export("2010起_两指数分来源对照.csv", wide)
    univ = cal["china"]
    early = D.parent / "wind_monthly_history_20261224"
    blank = [
        r["key"]
        for k in ["pilot", "boundary01", "boundary02", "boundary_wsd"]
        for r in read(early / (k + ".json"))
        if r["key"][0] == "ftm" and r["key"][1] < "2021" and r["status"] == "blank"
    ]
    cn = [
        dict(
            code=c,
            name=n,
            category=g,
            published_on=dt,
            first_eligible=f,
            eligible_months=num,
            raw_points_if_supported=num * 3,
            prior_blank_sample_keys=sum(1 for e in blank if e[2] == c),
        )
        for c, n, g, dt, f, num in univ
    ]
    check(len(cn) == 47 and len(blank) == 56, "universe")
    export("境内47指数_2010至2020发布日期与预算.csv", cn)
    past = [r for m, r in cc.items() if m < "2021"]
    avail = {
        c: sum(1 for r in past if r[i] and r[i] > 0)
        for i, c in [(5, "NDX.GI"), (6, "HSTECH.HI"), (7, "HSCEI.HI"), (9, "N225.GI")]
    }
    check(len(past) == 132 and sum(avail.values()) == 402, avail)
    fset_ages = [
        (date.fromisoformat(last(k)) - date.fromisoformat(r["report_date"])).days
        for k, r in fs.items()
    ]
    facts = dict(
        total_reports=len(reports),
        factset_reused=sum(r["reused"] for r in reports),
        factset_months=len(fs),
        report_counts_by_year=dict(Counter(r["month"][:4] for r in reports)),
        stale_gt7=sum(i > 7 for i in fset_ages),
        max_age=max(fset_ages),
        median_age=statistics.median(fset_ages),
        first_report=reports[0]["report_date"],
        latest_report=reports[-1]["report_date"],
        spx_fed_months=len(sp_rows),
        overlap=len(changes),
        different=sum(abs(v) > 1e-7 for _, v in changes),
        median_abs_revision_pct=statistics.median(abs(v) for _, v in changes),
        largest_revision_pct=max(changes, key=lambda r: abs(r[1])),
        ndx_candidate=len(nd_rows),
        ndx_if_month_end_eps=sum(bool(r["eps_if_month_end"]) for r in nd_rows),
        ndx_validated=[
            r["as_of"] for r in dash if r["code"] == "NDX" and r["price_matched"]
        ],
        ndx_quarantine=[
            r["as_of"] for r in dash if r["code"] == "NDX" and not r["price_matched"]
        ],
        prior_raw_blanks=len(blank),
        wind_overseas_months=avail,
        cn_full=sum(v[-1] == 132 for v in univ),
        cn_partial=sum(0 < v[-1] < 132 for v in univ),
        cn_no_history=sum(v[-1] == 0 for v in univ),
        cn_eligible_months=sum(v[-1] for v in univ),
        wind_new_requests=0,
    )
    (R / "audit.json").write_text(json.dumps(facts, indent=2), encoding="utf8")
    print(facts)


if __name__ == "__main__":
    main()
