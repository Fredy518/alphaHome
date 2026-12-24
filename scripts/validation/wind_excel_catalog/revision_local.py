"""Independent, read-only AlphaDB control. No Wind connection or member-level export."""

import calendar
import json
from collections import defaultdict
from contextlib import closing
from datetime import date
from pathlib import Path
from statistics import median
import sys

from psycopg2 import connect

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url  # noqa: E402

DEST = ROOT / "artifacts/wind_excel_catalog_20261223/controls_revision/alphadb.json"
CSI, SW = "000300.SH", "801120.SI"
FIRST, LAST = date(2021, 12, 31), date(2026, 10, 31)
NAMES = {CSI: "沪深300", SW: "申万食品饮料"}
MEMBERS = """
SELECT index_ts_code,con_ts_code,in_date,out_date,update_time::date
FROM rawdata.index_member_versioned
WHERE index_ts_code='000300.SH' AND in_date<=%s AND (out_date IS NULL OR out_date>%s)
UNION ALL
SELECT l1_code,ts_code,in_date,out_date+1,update_time::date
FROM rawdata.index_swmember
WHERE l1_code='801120.SI' AND in_date<=%s AND (out_date IS NULL OR out_date>=%s)
"""
REPORTS = """
SELECT ts_code,btrim(org_name),report_date,left(quarter,4)::int,
       CASE WHEN min(np)=max(np) THEN min(np)::float8 END AS np
FROM rawdata.stock_report_rc
WHERE ts_code=ANY(%s) AND report_date>%s AND report_date<=%s
  AND quarter ~ '^[0-9]{4}Q4$' AND np IS NOT NULL AND btrim(org_name)<>''
GROUP BY 1,2,3,4 ORDER BY 3
"""
EVENTS = (
    (CSI, "2025-12-12", "2025-12-15"),
    (SW, "2026-03-04", "2026-03-05"),
    (SW, "2026-03-05", "2026-03-06"),
    (SW, "2026-03-04", "2026-03-06"),
    *(
        (code, a, b)
        for a, b in (
            ("2025-04-30", "2025-05-06"),
            ("2025-12-31", "2026-01-05"),
            ("2026-04-30", "2026-05-06"),
        )
        for code in NAMES
    ),
)


def end_month(y, m):
    return date(y, m, calendar.monthrange(y, m)[1])


def cutoff(d):
    stop = end_month(d.year - int(d.month <= 6), (d.month - 7) % 12 + 1)
    return stop.replace(day=min(d.day, stop.day))


def weights(a, b):
    # At the December 31 close the new calendar year has 100% weight.
    assert a < b and (a.year == b.year or a == date(b.year - 1, 12, 31))
    return (
        a.timetuple().tm_yday / (365 + calendar.isleap(a.year))
        if a.year == b.year
        else 0,
        b.timetuple().tm_yday / (365 + calendar.isleap(b.year)),
    )


def snapshot(records, stamp, year):
    latest = {}
    left = cutoff(stamp)
    for org, when, y, np in reversed(records):
        if when <= left:
            break
        if when <= stamp and y in (year, year + 1):
            latest.setdefault((org, y), np)
    return {
        o: (v, latest[o, year + 1])
        for (o, y), v in latest.items()
        if y == year and v is not None and latest.get((o, year + 1)) is not None
    }


def blend(panel, orgs, w):
    return (1 - w) * median(panel[o][0] for o in orgs) + w * median(
        panel[o][1] for o in orgs
    )


def evaluate(code, a, b, universe, reports):
    before, after = universe(code, a), universe(code, b)
    common = before & after
    wa, wb = weights(a, b)
    pairs = []
    solo_a, solo_b, constant_b = {}, {}, {}
    for stock in sorted(before | after):
        x = snapshot(reports[stock], a, b.year) if stock in before else {}
        y = snapshot(reports[stock], b, b.year) if stock in after else {}
        # Keep the unadjusted series on its own calendar-year convention at Dec 31.
        # The matched estimator below uses the end-year pair at both observations.
        native = (
            snapshot(reports[stock], a, a.year)
            if a.year != b.year and stock in before
            else x
        )
        if native:
            solo_a[stock] = blend(native, native, 1 if a.year != b.year else wa)
        if y:
            solo_b[stock] = blend(y, y, wb)
            constant_b[stock] = blend(y, y, wa)
        both = x.keys() & y.keys()
        if both and native:
            pairs.append((stock, len(both), blend(x, both, wa), blend(y, both, wa)))
    usable = solo_a.keys() & solo_b.keys()
    add = after - before
    drop = before - after

    def total(v, keys):
        return sum(v[s] for s in sorted(keys) if s in v)

    measures = {}
    for n in (1, 3, 5):
        chosen = [t for t in pairs if t[1] >= n]
        old = sum(t[2] for t in chosen)
        new = sum(t[3] for t in chosen)
        up = sum(t[3] > t[2] for t in chosen)
        down = sum(t[3] < t[2] for t in chosen)
        assert old > 0 and len(chosen) <= len(common)
        measures[str(n)] = dict(
            n=len(chosen),
            np0=old / 10000,
            np1=new / 10000,
            rate=new / old - 1,
            up=up,
            down=down,
            breadth=(up - down) / len(chosen),
            covered=sum(abs(solo_a[t[0]]) for t in chosen)
            / sum(abs(v) for v in solo_a.values()),
        )
    # Local profit inputs are in ten thousand yuan. Export aggregates only, in 100m yuan.
    start, end = sum(solo_a.values()), sum(solo_b.values())
    shifted = sum(constant_b.values())
    extra = total(constant_b, add)
    lost = total(solo_a, drop)
    entry = total(constant_b, common - usable)
    exit_ = total(solo_a, common - usable)
    stable = total(constant_b, usable) - total(solo_a, usable)
    assert (
        abs((end - start) - (end - shifted + extra - lost + entry - exit_ + stable))
        < 0.01
    )
    return dict(
        code=code,
        name=NAMES[code],
        start=a.isoformat(),
        end=b.isoformat(),
        common=len(common),
        n0=len(before),
        n1=len(after),
        in_count=len(add),
        out_count=len(drop),
        in_covered=len(add & solo_b.keys()),
        out_covered=len(drop & solo_a.keys()),
        np0=start / 1e4,
        np1=end / 1e4,
        raw=end / start - 1,
        roll=(end - shifted) / 1e4,
        add=extra / 1e4,
        drop=lost / 1e4,
        coverage=(entry - exit_) / 1e4,
        stable=stable / 1e4,
        stable_base=total(solo_a, usable) / 1e4,
        fixed_names=stable / total(solo_a, usable),
        matched=measures,
    )


def main():
    by_code = defaultdict(list)
    reports = defaultdict(list)
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(MEMBERS, (LAST, FIRST, LAST, FIRST))
            for ix, s, a, b, u in cur:
                by_code[ix].append((s, a, b, u))
            stocks = sorted({t[0] for rows in by_code.values() for t in rows})
            cur.execute(REPORTS, (stocks, cutoff(FIRST), LAST))
            for stock, org, when, y, v in cur:
                reports[stock].append((org, when, y, v))

    def universe(ix, stamp):
        return {
            s for s, a, b, _ in by_code[ix] if a <= stamp and (b is None or b > stamp)
        }

    dates = [
        end_month(y, m)
        for y in range(FIRST.year, LAST.year + 1)
        for m in range(1, 13)
        if FIRST <= end_month(y, m) <= LAST
    ]
    monthly = [
        evaluate(ix, a, b, universe, reports)
        for a, b in zip(dates, dates[1:])
        for ix in NAMES
    ]
    events = [
        evaluate(ix, date.fromisoformat(a), date.fromisoformat(b), universe, reports)
        for ix, a, b in EVENTS
    ]
    assert len(monthly) == 116
    for x, y in zip(monthly, monthly[2:]):
        assert x["code"] == y["code"] and x["np1"] == y["np0"]
    print(
        "member ranges",
        [
            (
                k,
                min(t["n1"] for t in monthly if t["code"] == k),
                max(t["n1"] for t in monthly if t["code"] == k),
            )
            for k in NAMES
        ],
    )
    for t in events:
        print(
            t["code"],
            t["start"],
            t["end"],
            t["in_count"],
            t["in_covered"],
            t["out_count"],
            t["out_covered"],
            round(t["add"] - t["drop"], 2),
            t["matched"]["3"]["n"],
            round(t["matched"]["3"]["rate"] * 100, 4),
        )
    result = dict(
        as_of=str(date.today()),
        max_report=str(max(r[-1][1] for r in reports.values() if r)),
        member_updated={
            k: str(max(item[-1] for item in v)) for k, v in by_code.items()
        },
        members_sql=MEMBERS,
        reports_sql=REPORTS,
        monthly=monthly,
        events=events,
    )
    DEST.parent.mkdir(parents=True, exist_ok=True)
    DEST.write_text(
        json.dumps(result, ensure_ascii=False, indent=1, allow_nan=False),
        encoding="utf8",
    )


if __name__ == "__main__":
    main()
