"""Read only the local AlphaDB tables and freeze month-end SW L1 research inputs."""

import argparse
import json
import sys
from collections import defaultdict
from contextlib import closing
from datetime import date
from pathlib import Path

from psycopg2 import connect

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url  # noqa:E402
from alphahome.pit.calculators.earnings_revision import (  # noqa:E402
    MIN_ORGS,
    index_reports,
    panel,
    window_start,
)
from alphahome.pit.pit_earnings_revision_manager import REPORTS, SECTORS  # noqa:E402

FIRST = date(2016, 1, 31)
LAST = date(2026, 11, 30)
THROUGH = date(2026, 12, 18)
START_PRICES = date(2014, 12, 1)
QUERY = """
SELECT v.obs_date, v.universe_code, v.revision_breadth, v.stock_coverage,
       v.new_report_pairs, v.matched_pairs, v.matched_stocks, v.common_stocks,
       v.start_date, v.source_max_report_date, v.up_stocks, v.down_stocks,
       v.is_revision_eligible, v.revision_rate, o.is_revision_eligible
FROM pit.pit_earnings_revision_monthly v
LEFT JOIN pit.pit_industry_fttm_monthly o ON v.obs_date=o.obs_date
    AND v.universe_code=o.industry_code AND o.industry_level='L1'
    AND o.classification_source='sw'
WHERE v.universe_type='sw_l1' AND v.obs_date BETWEEN %s AND %s
ORDER BY 1,2
"""
PRICES = """
WITH calendar AS (
 SELECT cal_date AS d, date_trunc('month',cal_date)::date AS m,
        row_number() over(partition by date_trunc('month',cal_date) order by cal_date) AS n,
        max(cal_date) over(partition by date_trunc('month',cal_date)) AS last_trade
 FROM rawdata.others_calendar WHERE is_open=1 AND exchange='SSE'
 AND cal_date BETWEEN %s AND %s
)
SELECT m,d,n,(d=last_trade AND m<=%s) AS eom,ts_code,close::float8
FROM calendar JOIN rawdata.index_swdaily s ON s.trade_date=calendar.d
WHERE (d=last_trade OR n IN (5,10)) AND ts_code=ANY(%s) AND close>0
ORDER BY d,ts_code
"""
COLUMNS = "obs code breadth coverage fresh pairs stocks common start source up down eligible rate old_ok"


def stock_activity(records, start, end):
    a = panel(records, start, end.year)
    if len(a) < MIN_ORGS:
        return None
    b = panel(records, end, end.year)
    both = a.keys() & b.keys()
    if len(both) < MIN_ORGS:
        return None
    # Count distinct days, never both forecast legs or duplicate reports.
    updates = {
        (org, d)
        for org, d, y, value in records
        if start < d <= end
        and org in both
        and y in (end.year, end.year + 1)
        and value is not None
    }
    fresh = sum(b[o][2] > start for o in both)
    assert len({o for o, _ in updates}) == fresh
    return len(both), fresh, len(updates), int(fresh > 0)


def activity(cur, rows):
    dates = sorted({t["obs"] for t in rows} | {t["start"] for t in rows})
    cur.execute(SECTORS, (dates,))
    members = {(d, code): set(ts) for d, code, _, ts in cur}
    groups = defaultdict(list)
    for row in rows:
        if row["eligible"]:
            groups[row["obs"]].append(row)
    for year in sorted({d.year for d in groups}):
        ends = sorted(d for d in groups if d.year == year)
        cur.execute(REPORTS, (window_start(groups[ends[0]][0]["start"]), ends[-1]))
        hist = index_reports(cur)
        for end in ends:
            for t in groups[end]:
                start, code = t["start"], t["code"]
                names = members[start, code] & members[end, code]
                selected = [
                    x
                    for s in names
                    if (x := stock_activity(hist.get(s, ()), start, end))
                ]
                pairs, fresh, n_days, active_stocks = map(sum, zip(*selected))
                assert (len(names), len(selected), pairs, fresh) == (
                    t["common"],
                    t["stocks"],
                    t["pairs"],
                    t["fresh"],
                ), (end, code)
                t.update(pair_days=n_days, active_stocks=active_stocks)
        print("Validated", year, sum(len(groups[d]) for d in ends), flush=True)


def extract(out, prior):
    previous = json.loads((prior / "revision_v2_full.json").read_text(encoding="utf8"))
    mapping = {
        (t["obs_date"], t["universe_code"]): t
        for t in previous
        if t["universe_type"] == "sw_l1"
    }
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with db.cursor() as cur:
            cur.execute(
                "SELECT current_database(),current_setting('transaction_read_only'),current_timestamp"
            )
            target, mode, stamp = cur.fetchone()
            assert mode == "on" and target == "alphadb"
            cur.execute(QUERY, (FIRST, LAST))
            rows = [dict(zip(COLUMNS.split(), r, strict=True)) for r in cur]
            assert (
                len(rows) == len(mapping) == len({(t["obs"], t["code"]) for t in rows})
            )
            for row in rows:
                s = mapping[row["obs"].isoformat(), row["code"]]
                assert s["revision_version"] == "calendar_matched_median_v2"
                for field, key in {
                    "breadth": "revision_breadth",
                    "rate": "revision_rate",
                    "eligible": "is_revision_eligible",
                    "coverage": "stock_coverage",
                    "stocks": "matched_stocks",
                    "pairs": "matched_pairs",
                    "fresh": "new_report_pairs",
                    "common": "common_stocks",
                }.items():
                    assert row[field] == s[key]
                if row["eligible"]:
                    assert row["start"] < row["source"] <= row["obs"]
                    assert 0 < row["fresh"] <= row["pairs"] and row["stocks"] >= 10
                    assert row["breadth"] == (row["up"] - row["down"]) / row["stocks"]
                    assert row["coverage"] == row["stocks"] / row["common"]
            codes = sorted({t["code"] for t in rows})
            cur.execute(PRICES, (START_PRICES, THROUGH, LAST, codes))
            prices = [
                dict(zip("month date n eom code price".split(), r, strict=True))
                for r in cur
            ]
            assert len(prices) == len({(t["date"], t["code"]) for t in prices})
            activity(cur, rows)
    data = dict(
        read_at=stamp,
        db=target,
        read_only=True,
        start=FIRST,
        last=LAST,
        through=THROUGH,
        rows=rows,
        prices=prices,
    )
    out.mkdir(parents=True, exist_ok=True)
    (out / "inputs.json").write_text(
        json.dumps(data, default=str, ensure_ascii=False, allow_nan=False),
        encoding="utf8",
    )
    print("Snapshot:", len(rows), "industry-months,", len(prices), "prices")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--prior", type=Path, required=True)
    args = ap.parse_args()
    extract(args.out, args.prior)
