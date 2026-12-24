"""Read-only paired monthly diagnostics. Data are report-date reconstructions."""

import calendar
import json
import random
import sys
from collections import defaultdict
from contextlib import closing
from datetime import date
from pathlib import Path
from statistics import mean, median, correlation, stdev

from psycopg2 import connect

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url  # noqa:E402

QUERY = """
WITH old AS (
 SELECT obs_date,universe_code AS code,revision_rate AS legacy,is_revision_eligible AS old_ok
 FROM pit.pit_index_fttm_monthly WHERE universe_code='000300.SH' AND weight_basis='official_weight'
 UNION ALL
 SELECT obs_date,industry_code,revision_rate,is_revision_eligible
 FROM pit.pit_industry_fttm_monthly WHERE classification_source='sw' AND industry_level='L1'
)
SELECT v.obs_date,v.universe_code,v.revision_rate,v.revision_breadth,
       v.is_revision_eligible,o.legacy::float8,o.old_ok,v.matched_stocks,
       v.stock_coverage,v.entries,v.exits,v.new_report_pairs,v.source_max_report_date
FROM pit.pit_earnings_revision_monthly v LEFT JOIN old o
ON v.obs_date=o.obs_date AND v.universe_code=o.code
WHERE (v.universe_type='sw_l1' OR v.universe_code='000300.SH')
AND v.obs_date<=%s ORDER BY 1,2
"""
PRICE = """
WITH days AS (
 SELECT cal_date AS d,row_number() OVER (PARTITION BY date_trunc('month',cal_date) ORDER BY cal_date) AS n
 FROM rawdata.others_calendar WHERE is_open=1 AND exchange='SSE' AND cal_date BETWEEN %s AND %s
), selected AS (
 SELECT d, n,(date_trunc('month',d)::date-1) AS obs FROM days WHERE n IN (5,10)
)
SELECT obs,n,d,ts_code,close::float8 FROM selected JOIN rawdata.index_swdaily ON d=trade_date
WHERE ts_code=ANY(%s) AND close>0 UNION ALL
SELECT obs,n,d,ts_code,close::float8 FROM selected JOIN rawdata.index_factor_pro ON d=trade_date
WHERE ts_code='000300.SH' AND close>0
"""


def shift(d, months):
    y, m = divmod(d.year * 12 + d.month - 1 + months, 12)
    return date(y, m + 1, calendar.monthrange(y, m + 1)[1])


def ranks(values):
    blocks = defaultdict(list)
    for i, x in enumerate(values):
        blocks[x].append(i)
    pos = 0
    result = [None] * len(values)
    for x, indices in sorted(blocks.items()):
        val = pos + (len(indices) + 1) / 2
        for i in indices:
            result[i] = val
        pos += len(indices)
    return result


def rank_ic(x, y):
    if min(len(set(x)), len(set(y))) < 2:
        return None
    return correlation(ranks(x), ranks(y))


def spread(x, y):
    # Fractional weights at ties. Five disjoint portfolios are not traded here.
    k = len(x) // 5

    def tail(sign):
        vals = [v * sign for v in x]
        edge = sorted(vals, reverse=True)[k - 1]
        top = [r for z, r in zip(vals, y) if z > edge]
        return (
            sum(top) + (k - len(top)) * mean(r for z, r in zip(vals, y) if z == edge)
        ) / k

    return tail(1) - tail(-1)


def year_sensitivity(events, metric, field, baseline=None):
    """Preserve the paired cross sections within each calendar year."""
    groups = defaultdict(list)
    for t in events:
        groups[t["obs"].year].append(
            t[metric][field] - (t[baseline][field] if baseline else 0)
        )
    years = [(sum(v), len(v)) for v in groups.values()]
    rng = random.Random(20261224)
    estimates = []
    for _ in range(3000):
        draw = rng.choices(years, k=len(years))
        estimates.append(sum(x for x, _ in draw) / sum(y for _, y in draw))
    estimates.sort()
    return dict(
        years=len(years),
        positive_years=sum(x > 0 for x, _ in years),
        low=estimates[74],
        high=estimates[2924],
    )


def comparisons(rows, prices, lag, horizon, scope):
    panels = defaultdict(list)
    single = defaultdict(list)
    for r in rows:
        obs, c = r["date"], r["code"]
        if not r["eligible"] or (scope == "paired" and not r["old_ok"]):
            continue
        a = prices.get((obs, lag, c))
        b = prices.get((shift(obs, horizon), lag, c))
        if not a or not b:
            continue
        assert obs < a[0] < b[0]
        ret = b[1] / a[1] - 1
        if c in ("000300.SH", "801120.SI"):
            single[c].append((r, ret))
        if c != "000300.SH":
            panels[obs].append((r, ret))
    keys = ["revision", "breadth"] + (["legacy"] if scope == "paired" else [])
    events = []
    for d, items in sorted(panels.items()):
        if len(items) < 15:
            continue
        y = [t[1] for t in items]
        x = {k: [t[0][k] for t in items] for k in keys}
        if min(len(set(t)) for t in [y, *x.values()]) < 2:
            continue
        events.append(
            dict(
                obs=d,
                n=len(y),
                entry=prices[d, lag, items[0][0]["code"]][0],
                exit=prices[shift(d, horizon), lag, items[0][0]["code"]][0],
                **{k: dict(ic=rank_ic(x[k], y), spread=spread(x[k], y)) for k in keys},
            )
        )
    periods = {
        "all": lambda d: True,
        "2016_2021": lambda d: d.year < 2022,
        "2022_on": lambda d: d.year >= 2022,
        "jan": lambda d: d.month == 1,
        "jun_dec": lambda d: d.month in (6, 12),
    }
    summaries = {}
    for title, fn in periods.items():
        e = [v for v in events if fn(v["obs"])]
        if len(e) < 2:
            continue
        stats = dict(n=len(e), median_industries=median(t["n"] for t in e))
        for key in keys:
            vals = [t[key]["ic"] for t in e]
            gaps = [t[key]["spread"] for t in e]
            stats[key] = dict(
                ic=mean(vals),
                median_ic=median(vals),
                positive=sum(v > 0 for v in vals) / len(vals),
                spread=mean(gaps),
                median_spread=median(gaps),
                ic_std=stdev(vals),
            )
            if title == "all":
                for field in ("ic", "spread"):
                    stats[key][field + "_by_year"] = year_sensitivity(e, key, field)
                    if scope == "paired" and key != "legacy":
                        stats[key][field + "_vs_legacy"] = year_sensitivity(
                            e, key, field, "legacy"
                        )
        summaries[title] = stats
    for c, items in single.items():
        sub = {}
        for period, fn in [
            ("all", periods["all"]),
            ("jan", periods["jan"]),
            ("rebalance", lambda d: True),
            ("ordinary", lambda d: True),
        ]:
            vals = [
                (t, y)
                for t, y in items
                if fn(t["date"])
                and (
                    period not in ("rebalance", "ordinary")
                    or bool(t["entries"] or t["exits"]) == (period == "rebalance")
                )
            ]
            if len(vals) >= 4:
                sub[period] = dict(
                    n=len(vals),
                    **{
                        k: rank_ic([r[k] for r, _ in vals], [y for _, y in vals])
                        for k in keys
                    },
                )
        summaries[c] = sub
    return dict(summary=summaries, months=events)


def run(out, last, prices_through):
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(QUERY, (last,))
            rows = [
                dict(
                    zip(
                        "date code revision breadth eligible legacy old_ok n coverage entries exits fresh report".split(),
                        r,
                        strict=True,
                    )
                )
                for r in cur
            ]
            assert len(rows) == len({(r["date"], r["code"]) for r in rows})
            assert all(
                (not t["report"] or t["report"] <= t["date"])
                and (not t["eligible"] or t["fresh"] > 0)
                for t in rows
            )
            cur.execute(
                PRICE,
                (
                    min(r["date"] for r in rows).replace(day=1),
                    prices_through,
                    list({r["code"] for r in rows}),
                ),
            )
            prices = {(o, n, c): (d, v) for o, n, d, c, v in cur}
    results = {
        f"{scope}_lag{lag}_{h}m": comparisons(rows, prices, lag, h, scope)
        for scope in ("paired", "v2")
        for lag, h in ((5, 1), (10, 1), (5, 3))
    }
    out.mkdir(parents=True, exist_ok=True)
    for name, data in [("comparison", results), ("signals", rows)]:
        (out / (name + ".json")).write_text(
            json.dumps(
                data, ensure_ascii=False, default=str, indent=1, allow_nan=False
            ),
            encoding="utf8",
        )
    for k, v in results.items():
        a = v["summary"]["all"]
        print(
            k,
            a["n"],
            [
                (s, round(a[s]["ic"], 4), round(a[s]["spread"] * 100, 3))
                for s in ("legacy", "revision", "breadth")
                if s in a
            ],
        )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--month-end", type=date.fromisoformat, required=True)
    parser.add_argument("--through", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    run(args.out, args.month_end, args.through)
