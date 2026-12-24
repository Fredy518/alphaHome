"""Independent, read-only, full-series check against three receipt sets and exchange sessions."""

from pathlib import Path
from contextlib import closing
from datetime import datetime, date
from collections import defaultdict
import csv
import json
import sys
import hashlib
import calendar
import math
import psycopg2

D = Path(__file__).resolve().parent
sys.path.insert(0, str(D.parents[1]))
from alphahome.common.config_manager import get_database_url  # noqa: E402

codes = [
    "HSCEI.HI",
    "NDX.GI",
    "N225.GI",
    "HSTECH.HI",
    "CBA00101.CS",
    "CBA00601.CS",
    "NH0200.NHF",
]


def require(ok, detail):
    if not ok:
        raise ValueError(str(detail))


def export(filename, header, rows):
    with (D / filename).open("w", encoding="utf-8-sig", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(header)
        writer.writerows(rows)


def month(d):
    return d.replace(day=calendar.monthrange(d.year, d.month)[1])


def source(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return [r for r in csv.DictReader(f) if r["code"] in codes]


def main():
    prior = source(
        D.parent / "wind_overseas_history_20261224/四指数入库核验.csv"
    ) + source(D.parent / "wind_monthly_history_20261224/Wind月末历史_截至202611.csv")
    new = source(D / "added.csv")
    require((len(prior), len(new)) == (1627, 1400), "prior coverage")
    claimed = {
        (r["code"], r["field"], date.fromisoformat(r["obs_date"])): r
        for r in prior + new
    }
    require(len(claimed) == 3027, "historical overlap")
    with closing(psycopg2.connect(get_database_url())) as db:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with db.cursor() as cur:
            cur.execute("set local time zone 'Asia/Shanghai'")
            cur.execute(
                "select current_database(),pg_is_in_recovery(),current_timestamp"
            )
            name, replica, at = cur.fetchone()
            require(name == "alphadb" and not replica, "primary")
            cur.execute("""select series_id,date from rawdata.global_exchange_sessions where series_id in ('XHKG','XNYS','XTKS') and date between '2010-01-01' and '2026-11-30'
                union all select 'SSE',cal_date from rawdata.others_calendar where exchange='SSE' and is_open=1 and cal_date between '2010-01-01' and '2026-11-30'""")
            days = defaultdict(set)
            for market, day in cur.fetchall():
                days[market].add(day)
            days["HK_US"] = days["XHKG"] & days["XNYS"]
            ends = {
                market: {month(d): d for d in sorted(days[market])}
                for market in ["SSE", "XTKS", "HK_US"]
            }
            require(all(len(m) == 203 for m in ends.values()), "calendar")
            cur.execute(
                """select month_end,obs_date,profile,code,field,value,unit,source,observed_at
                from wind.monthly_history where code=any(%s) and month_end<='2026-11-30' order by 1,4,5""",
                (codes,),
            )
            series = cur.fetchall()
            header = [c.name for c in cur.description]
    panel = defaultdict(dict)
    axes = []
    matched = set()
    jumps = []
    series_stats = []
    for m, d, g, c, f, x, u, s, t in series:
        mk = "SSE" if c in codes[4:] else "XTKS" if c == "N225.GI" else "HK_US"
        require(ends[mk][m] == d and d <= m and month(d) == m, (mk, d, m))
        key = c, f, d
        require(key not in matched and key in claimed, key)
        matched.add(key)
        a = claimed[key]
        require(
            (x, u, s) == (float(a["value"]), a["unit"], a.get("source", "WSS"))
            and x > 0
            and math.isfinite(x),
            key,
        )
        require(
            t
            == (
                datetime.fromisoformat(a["observed_at"])
                if a.get("observed_at")
                else None
            ),
            key,
        )
        require((c, f) not in panel[m], key)
        panel[m][c, f] = x
    require(matched == set(claimed), "unmatched")
    for c in codes:
        fields = (
            ["pe_ttm", "pb_lf", "dividendyield2"]
            if c in codes[:4]
            else ["close"]
            if c == codes[-1]
            else ["duration", "convexity"]
        )
        for f in fields:
            axes.append((c, f))
            start = (
                "2011-04"
                if c == "NDX.GI"
                else "2020-07"
                if c == "HSTECH.HI"
                else "2010-02"
                if c == "N225.GI" and f == "pe_ttm"
                else "2010-01"
            )
            expected = sorted(m for m in ends["SSE"] if m.isoformat()[:7] >= start)
            actual = sorted(m for m in panel if (c, f) in panel[m])
            require(actual == expected, (c, f, "inconsistent range"))
            count_new = sum(1 for r in new if (r["code"], r["field"]) == (c, f))
            values = [panel[m][c, f] for m in actual]
            for i in range(1, len(values)):
                change = values[i] / values[i - 1] - 1
                if abs(change) >= 0.4:
                    jumps.append(
                        [
                            c,
                            f,
                            actual[i - 1],
                            actual[i],
                            values[i - 1],
                            values[i],
                            round(100 * change, 4),
                            "new"
                            if i < count_new
                            else "seam"
                            if i == count_new
                            else "old",
                        ]
                    )
            series_stats.append(
                (
                    c,
                    f,
                    actual[0],
                    actual[-1],
                    len(values),
                    count_new,
                    len(values) - count_new,
                    actual[count_new],
                    round(100 * (values[count_new] / values[count_new - 1] - 1), 4),
                )
            )
    export("monthly_long.csv", header, series)
    export(
        "monthly_panel.csv",
        ["month_end", "hk_us_date", "tokyo_date", "sse_date"]
        + [c + "_" + f for c, f in axes],
        [
            [m, ends["HK_US"][m], ends["XTKS"][m], ends["SSE"][m]]
            + [panel[m].get(k) for k in axes]
            for m in sorted(panel)
        ],
    )
    export(
        "coverage.csv",
        [
            "code",
            "field",
            "first_month",
            "last_month",
            "months",
            "added",
            "reused",
            "first_old_month",
            "seam_change_pct",
        ],
        series_stats,
    )
    export(
        "large_moves.csv",
        [
            "code",
            "field",
            "prior_month",
            "month",
            "prior_value",
            "value",
            "change_pct",
            "period",
        ],
        jumps,
    )
    summary = dict(
        db=name,
        at=at.isoformat(),
        count=len(matched),
        reused=len(prior),
        added=len(new),
        axes=len(axes),
        months=len(panel),
        gaps_after_start=0,
        duplicates=0,
        first_all=min(m for m in panel if len(panel[m]) == 17).isoformat(),
        unknown_legacy_timestamps=sum(r[-1] is None for r in series),
        large_moves=len(jumps),
        largest_seam_pct=max(abs(r[-1]) for r in series_stats),
        receipts={
            p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in D.glob("*.csv")
        },
    )
    (D / "independent.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf8"
    )
    print({k: v for k, v in summary.items() if k != "receipts"})


if __name__ == "__main__":
    main()
