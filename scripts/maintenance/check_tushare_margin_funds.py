"""Read-only coverage and freshness checks for Tushare margin and CSRC filings."""

from datetime import date, timedelta

import psycopg2

from alphahome.common.config_manager import get_database_url
from alphahome.fetchers.tasks.stock.tushare_stock_margin_market import COLLATERAL_GAPS, DAILY_GAPS


def coverage(observed, expected, exceptions):
    missing = sorted(day.strftime("%Y%m%d") for day in expected - observed)
    return {
        "known_source_gaps": sorted(set(missing) & exceptions),
        "unexpected_gaps": sorted(set(missing) - exceptions),
    }


def month_ends(start, today):
    """Completed calendar months only."""
    current = today.replace(day=1) - timedelta(days=1)
    while current >= start:
        yield current
        current = current.replace(day=1) - timedelta(days=1)


def inspect_snapshot(cur, today):
    errors, warnings = [], []
    cur.execute("""
        SELECT cal_date, is_open FROM rawdata.others_calendar
        WHERE exchange='SSE' AND cal_date BETWEEN '2012-09-27' AND %s
        ORDER BY cal_date
    """, (today,))
    calendar = dict(cur.fetchall())
    if len(calendar) != (today - date(2012, 9, 27)).days + 1:
        errors.append("calendar_incomplete")
    sessions = sorted(day for day, opened in calendar.items() if opened)
    if len(sessions) < 2:
        raise ValueError("missing SSE trading calendar")
    # At the evening run the latest open session owes its previous session.
    required = set(sessions[:-1])
    report = {"checked_on": today, "required_through": sessions[-2], "errors": errors, "warnings": warnings}

    cur.execute("""
        SELECT trade_date, total_balance, maintenance_ratio,
               abs(fin_balance+sec_balance-total_balance) FROM rawdata.stock_margin_mkt_d
        ORDER BY trade_date
    """)
    daily = cur.fetchall()
    days = {d for d, *_ in daily}
    stats = coverage(days, required, DAILY_GAPS)
    stats.update(rows=len(daily), latest=max(days, default=None),
                 null_maintenance=sum(r[2] is None for r in daily))
    cur.execute("""
        WITH by_venue AS (
            SELECT trade_date, sum(rzrqye)/1e8 AS balance
            FROM rawdata.stock_margin GROUP BY 1
            HAVING count(DISTINCT exchange_id) FILTER (WHERE exchange_id IN ('SSE','SZSE'))=2
        )
        SELECT d.trade_date, checked.trade_date IS NULL
        FROM rawdata.stock_margin_mkt_d d JOIN by_venue b USING (trade_date)
        LEFT JOIN features.stock_margin_mkt_d_checked checked USING (trade_date)
        WHERE abs(d.total_balance-b.balance)>0.05*b.balance
        ORDER BY d.trade_date
    """)
    anomalies = cur.fetchall()
    stats["venue_divergence_gt_5pct"] = [day for day, _ in anomalies]
    if any(not excluded for _, excluded in anomalies):
        errors.append("unquarantined_market_outlier")
    if stats["unexpected_gaps"] or days - set(sessions):
        errors.append("daily_dates")
    if any(not total or total < 0 or diff is None or diff > 0.100001
           or (day >= date(2015, 8, 4) and (not ratio or ratio < 1))
           for day, total, ratio, diff in daily):
        errors.append("daily_balance_or_ratio")
    report["stock_margin_mkt_d"] = stats

    cur.execute("""
        SELECT month, month_end, rzrqye, avg_maint_ratio, abs(rzye+rqye-rzrqye)
        FROM rawdata.stock_margin_mkt_m ORDER BY month
    """)
    monthly = cur.fetchall()
    month_dates = {r[1] for r in monthly}
    completed = set(month_ends(date(2012, 1, 1), today))
    missing = sorted(completed - month_dates)
    if missing:
        # Local alert policy, not a vendor publication guarantee.
        if (today - missing[0]).days > 10:
            errors.append("missing_completed_month")
        else:
            warnings.append("awaiting_monthly_publication")
    if month_dates - completed or any(
        m != day.strftime("%Y%m") or not total or total < 0 or not ratio or ratio < 1
        or diff is None or diff > 0.100001 for m, day, total, ratio, diff in monthly
    ):
        errors.append("monthly_keys_balance_or_ratio")
    closing = {day.strftime("%Y%m"): (total, ratio) for day, total, ratio, _ in daily}
    overlaps = [(m, abs(closing[m][0]-total)) for m, _, total, _, _ in monthly
                if m in closing and total is not None and closing[m][0] is not None]
    if any(diff > 0.1 for _, diff in overlaps[-3:]):
        warnings.append("recent_month_end_balance_difference")
    report["stock_margin_mkt_m"] = {
        "rows": len(monthly), "latest": max(month_dates, default=None), "missing": missing,
        "overlapping_months": len(overlaps), "balance_difference_gt_0_1": sum(diff > 0.1 for _, diff in overlaps),
    }

    cur.execute("""
        SELECT trade_date, count(*) FROM rawdata.stock_margin_coll GROUP BY 1 ORDER BY 1
    """)
    counts = dict(cur.fetchall())
    coll_days = set(counts)
    eligible = {day for day in required if day >= date(2015, 4, 28)}
    stats = coverage(coll_days, eligible, COLLATERAL_GAPS)
    if stats["unexpected_gaps"] or coll_days - set(sessions):
        errors.append("collateral_dates")
    ordered = sorted(counts)
    drops = [d for prev, d in zip(ordered, ordered[1:]) if counts[d] < 0.95 * counts[prev]]
    if drops:
        errors.append("collateral_count_drop_gt_5pct")
    cur.execute("""
        SELECT count(*) FILTER (WHERE ts_code='' OR qty IS NULL OR qty<0
                                     OR guar_ratio IS NULL OR guar_ratio NOT BETWEEN 0 AND 100),
               count(*) FILTER (WHERE abs(qty-pre_qty-change_qty)>1)
        FROM rawdata.stock_margin_coll WHERE trade_date >= %s
    """, (today-timedelta(days=30),))
    invalid, unusual = cur.fetchone()
    if invalid:
        errors.append("recent_collateral_range")
    if unusual:
        warnings.append("recent_quantity_difference_gt_1")
    latest = max(counts, default=None)
    stats.update(rows=sum(counts.values()), days=len(counts), latest=latest, latest_rows=counts.get(latest),
                 drops=drops, recent_invalid=invalid, recent_quantity_difference_gt_1=unusual)
    report["stock_margin_coll"] = stats

    cur.execute("""
        SELECT count(*), count(DISTINCT (report_date, title)), min(report_date), max(report_date),
               max(status_date), count(*) FILTER (WHERE status_date < report_date),
               count(*) FILTER (WHERE has_license NOT IN (0, 1) OR has_license IS NULL
                                      OR btrim(title)='' OR btrim(status)=''),
               count(*) FILTER (WHERE type IS NULL), max(status_date-report_date)
        FROM rawdata.fund_csrc_new
    """)
    n, projects, first, last, event, inverted, invalid, no_type, lag = cur.fetchone()
    if not n or first != date(2016, 7, 1) or invalid or max(last, event) > today:
        errors.append("filing_events")
    if n and (today-max(last, event)).days > 14:
        warnings.append("no_recent_filing_activity")
    if inverted > 85:
        warnings.append("additional_status_before_filing")
    cur.execute("SELECT count(*) FROM features.fund_csrc_new_checked")
    if cur.fetchone()[0] != n - inverted:
        errors.append("filing_screen")
    cur.execute("""
        SELECT count(*) FROM features.stock_margin_coll_checked
        WHERE trade_date >= %s AND change_check='review' AND change_qty IS NOT NULL
    """, (today-timedelta(days=30),))
    if cur.fetchone()[0]:
        errors.append("collateral_screen")
    report["fund_csrc_new"] = dict(rows=n, filing_keys=projects, first=first, latest=last,
                                   last_status=event, status_before_filing=inverted,
                                   missing_type=no_type, max_lag_days=lag)
    report["passed"] = not errors
    return report


def check():
    conn = psycopg2.connect(get_database_url())
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '180s'")
            return inspect_snapshot(cur, date.today())
    finally:
        conn.close()
