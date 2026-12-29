"""Coverage, economic checks, and freshness for daily option and concept tasks."""

from datetime import date, datetime, timedelta

import psycopg2

from alphahome.common.config_manager import get_database_url
from scripts.maintenance.install_tushare_option_concepts import MEMBERS, OPTIONS

# Confirmed on repeated single-day and single-instrument API requests.
# Keep these visible. Do not estimate Greeks on dates without source observations.
SSE_GAPS = {
    "20200812": 278, "20200813": 278, "20200814": 278, "20200821": 280, "20230323": 328,
    "20250806": 524, "20250807": 524, "20250808": 524, "20260519": 698,
}
# Published directory rows through the frozen baseline date, including the
# declared boards for which the membership endpoint itself returned nothing.
DIRECTORY_FLOORS = {"stock_ts_member_daily": 506881, "stock_tdx_member_daily": 114711}
STARTS = {
    "option_factor": "20150209", "option_oi_org": "20150209", "option_rank_org": "20191223",
    "stock_ts_member_daily": "20250328", "stock_tdx_member_daily": "20250328",
    "stock_ths_member_daily": "20260723", "stock_kpl_member_daily": "20261225",
}


def due_date(now):
    return now.date() - timedelta(days=int(now.hour < 20))


def coverage(table, calendar, counts):
    required = {day for day in calendar if day >= STARTS[table]}
    available = {day for day, n in counts.items() if n}
    missing = sorted(required - available)
    # Earlier THS history is sparse. Require continuous *market* coverage only
    # after the date on which this was first verified in the baseline.
    sparse = [d for d in missing if table == "stock_ths_member_daily" and d < "20261101"]
    known = [d for d in missing if table == "stock_tdx_member_daily" and d == "20250718"]
    unexpected = sorted(set(missing) - set(sparse) - set(known))
    ordered = sorted(available)
    return dict(first=min(available, default=None), latest=max(available, default=None),
                covered_days=len(available), sessions=len(required), rows=sum(counts.values()),
                latest_rows=counts.get(max(ordered, default=None)), known_blank_days=known,
                sparse_history_days=sparse, unexpected_gaps=unexpected,
                off_calendar=sorted(available-set(calendar)))


def missing_segments(calendar, observed, starts, exceptions=()):
    """A market day can exist even when one venue or direction is absent."""
    return sorted((day, segment) for segment, first in starts.items()
                  for day in calendar if day >= first
                  and (day, segment) not in observed and (day, segment) not in exceptions)


def audit_options(cur, calendar, result):
    errors = result["errors"]
    for table in OPTIONS:
        cur.execute(f"SELECT to_char(trade_date,'YYYYMMDD'), count(*) FROM rawdata.{table} GROUP BY 1")
        stats = coverage(table, calendar, dict(cur.fetchall()))
        result[table] = stats
        if stats["unexpected_gaps"] or stats["off_calendar"]:
            errors.append(table + "_dates")
    cur.execute("""
        SELECT DISTINCT to_char(trade_date,'YYYYMMDD'),right(ts_code,2)
        FROM rawdata.option_factor
    """)
    missing = missing_segments(calendar, set(cur.fetchall()), {"SH": "20150209", "SZ": "20191223"},
                               {(day, "SH") for day in SSE_GAPS})
    result["option_factor"]["unexpected_missing_markets"] = missing
    if missing:
        errors.append("greek_exchange_missing")
    cur.execute("""
        SELECT count(*) FROM rawdata.option_factor
        WHERE delta IS NULL OR abs(delta)>1 OR gamma IS NULL OR gamma<0
           OR vega IS NULL OR vega<0 OR theta IS NULL OR rho IS NULL
    """)
    invalid = cur.fetchone()[0]
    result["option_factor"]["invalid_greeks"] = invalid
    if invalid:
        errors.append("greek_range")
    cur.execute("""
        WITH prices AS (
           SELECT d.trade_date, d.ts_code, d.exchange, b.maturity_date
           FROM rawdata.option_daily d
           LEFT JOIN rawdata.option_basic b ON b.ts_code=d.ts_code
           WHERE d.exchange IN ('SSE','SZSE') AND d.trade_date BETWEEN '2015-02-09' AND %s
        )
        SELECT to_char(p.trade_date,'YYYYMMDD'), p.exchange,
               count(*) FILTER (WHERE p.maturity_date=p.trade_date),
               count(*) FILTER (WHERE p.maturity_date IS DISTINCT FROM p.trade_date)
        FROM prices p LEFT JOIN rawdata.option_factor f USING (trade_date,ts_code)
        WHERE f.ts_code IS NULL GROUP BY 1,2 ORDER BY 1,2
    """, (max(calendar),))
    differences = cur.fetchall()
    non_expiry = [(d, venue, n) for d, venue, _, n in differences if n]
    result["option_factor"].update(expiry_without_greeks=sum(x[2] for x in differences),
                                   non_expiry_missing=non_expiry)
    if any(venue != "SSE" or n > SSE_GAPS.get(day, 0) for day, venue, n in non_expiry):
        errors.append("unexpected_missing_greeks")
    cur.execute("""
        SELECT exchange, to_char(max(trade_date),'YYYYMMDD') FROM rawdata.option_daily
        WHERE exchange IN ('SSE','SZSE') GROUP BY 1
    """)
    through = dict(cur.fetchall())
    result["option_factor"]["quote_through"] = through
    if len(through) < 2 or min(through.values()) < max(calendar):
        result["warnings"].append("quote_check_lagging")
    cur.execute("""
        SELECT DISTINCT to_char(trade_date,'YYYYMMDD'),exchange || '/' || call_put
        FROM rawdata.option_oi_org
    """)
    starts = {venue + "/" + side: first
              for venue, first in [("SSE", "20150209"), ("SZSE", "20191223")]
              for side in ("认购", "认沽")}
    missing = missing_segments(calendar, set(cur.fetchall()), starts)
    result["option_oi_org"]["missing_exchange_sides"] = missing
    if missing:
        errors.append("position_exchange_side_missing")
    cur.execute("""
        SELECT count(*) FROM rawdata.option_oi_org WHERE total_hold_vol IS NULL OR total_hold_vol<=0
        OR hold_vol IS NULL OR hold_vol<0 OR hold_vol>total_hold_vol OR vol_ratio IS NULL
        OR abs(100*hold_vol/nullif(total_hold_vol,0)-vol_ratio)>0.000051
    """)
    ratio_errors = cur.fetchone()[0]
    cur.execute("""
        SELECT to_char(trade_date,'YYYYMMDD'),ts_code,call_put,array_agg(rank_no ORDER BY rank_no)
        FROM rawdata.option_oi_org GROUP BY 1,2,3
        HAVING count(*)<>5 OR min(rank_no)<>1 OR max(rank_no)<>5 OR count(DISTINCT total_hold_vol)<>1
        ORDER BY 1,2,3
    """)
    incomplete = cur.fetchall()
    result["option_oi_org"].update(ratio_errors=ratio_errors, incomplete_groups=incomplete)
    if ratio_errors or any(row != ("20150729", "OP510050.SH", "认沽", [1, 2, 3, 5]) for row in incomplete):
        errors.append("position_ranking")
    cur.execute("""
        WITH ranks AS (
            SELECT trade_date, ts_code, stat_dim, contract_type, indicator_code, exchange,
                   count(*) n, min(rank_no) lo, max(rank_no) hi,
                   sum(indicator_value) FILTER (WHERE rank_no=0) AS total,
                   sum(indicator_value) FILTER (WHERE rank_no>0) AS detail,
                   sum(change_value) FILTER (WHERE rank_no=0) AS total_change,
                   sum(change_value) FILTER (WHERE rank_no>0) AS detail_change,
                   count(*) FILTER (WHERE indicator_value IS NULL OR change_value IS NULL
                       OR (rank_no>0 AND member_name IS NULL)) AS incomplete,
                   count(*) OVER (PARTITION BY trade_date,ts_code,stat_dim,contract_type,exchange) AS dimensions
            FROM rawdata.option_rank_org GROUP BY 1,2,3,4,5,6
        )
        SELECT count(*),count(*) FILTER (WHERE lo<>0 OR hi<>n-1 OR n<>21 OR dimensions<>3
                                         OR incomplete>0 OR total<>detail OR total_change<>detail_change)
        FROM ranks
    """)
    groups, failures = cur.fetchone()
    result["option_rank_org"].update(groups=groups, bad_totals=failures)
    if failures or not groups:
        errors.append("member_ranking")


def audit_members(cur, calendar, result):
    for table in MEMBERS:
        cur.execute(f"""
            SELECT to_char(trade_date,'YYYYMMDD'),source_status,count(*),coalesce(sum(member_count),0),
                   count(*) FILTER (WHERE source_status IN ('matched','observed') AND
                     (member_map IS NULL OR member_count IS NULL OR member_count<=0
                      OR (source_status='matched' AND member_count IS DISTINCT FROM reported_count)))
            FROM rawdata.{table} GROUP BY 1,2 ORDER BY 1
        """)
        daily, boards, excluded = {}, {}, {}
        bad = 0
        for day, status, groups, stocks, invalid in cur.fetchall():
            bad += invalid
            if status in ("matched", "observed"):
                daily[day] = daily.get(day, 0) + stocks
                boards[day] = boards.get(day, 0) + groups
            else:
                entry = excluded.setdefault(status, {"boards": 0, "members": 0, "dates": set()})
                entry["boards"] += groups
                entry["members"] += stocks
                entry["dates"].add(day)
                if day >= "20261225" and status != "off_calendar":
                    bad += groups
        for item in excluded.values():
            item["dates"] = sorted(item["dates"])
        stats = coverage(table, calendar, daily)
        if table in DIRECTORY_FLOORS:
            cur.execute(f"SELECT count(*) FROM rawdata.{table} WHERE trade_date <= '20261225' "
                        "AND reported_count IS NOT NULL")
            stats["initial_directory_keys"] = cur.fetchone()[0]
            if stats["initial_directory_keys"] < DIRECTORY_FLOORS[table]:
                result["errors"].append(table + "_incomplete_directory")
        stats.update(excluded=excluded, snapshots=sum(boards.values()),
                     latest_boards=boards.get(stats["latest"]), invalid=bad)
        result[table] = stats
        if bad or stats["off_calendar"] or stats["unexpected_gaps"] or not daily:
            result["errors"].append(table + "_coverage")
        recent = sorted(boards)[-2:]
        if len(recent)==2 and boards[recent[1]] < 0.9 * boards[recent[0]]:
            result["errors"].append(table + "_board_drop")
        if not recent:
            continue
        # Verify the flattened membership matches the declared JSON counts.
        cur.execute(f"SELECT count(*) FROM features.{table} WHERE trade_date=%s", (recent[-1],))
        if cur.fetchone()[0] != daily[recent[-1]]:
            result["errors"].append(table + "_expansion")


def check(now=None):
    now = now or datetime.now()
    last = due_date(now)
    conn = psycopg2.connect(get_database_url())
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout='240s'")
            cur.execute("""
                SELECT to_char(cal_date,'YYYYMMDD'), is_open FROM rawdata.others_calendar
                WHERE exchange='SSE' AND cal_date BETWEEN '20150209' AND %s ORDER BY 1
            """, (last,))
            dates = dict(cur.fetchall())
            calendar = {d for d, is_open in dates.items() if is_open}
            if not calendar or len(dates) != (last-date(2015, 2, 9)).days+1:
                raise ValueError("SSE calendar is incomplete")
            result = dict(required_through=max(calendar), errors=[], warnings=[])
            audit_options(cur, calendar, result)
            audit_members(cur, calendar, result)
            result["passed"] = not result["errors"]
            return result
    finally:
        conn.close()
