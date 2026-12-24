"""Fixed-calendar monthly profit revisions on matched stock/broker panels.

All profit inputs use stock_report_rc.np units (CNY 10,000). Do not splice
the opening/closing sums across months: the common support changes by month.
"""

import calendar
from collections import defaultdict
from datetime import date
from math import isfinite
from statistics import median

VERSION = "calendar_matched_median_v2"
MIN_ORGS = 3
MIN_STOCKS = 10
MIN_COVERAGE = 0.20


def window_start(d):
    """Six calendar months back with end-of-month clipping."""
    month = (d.month - 7) % 12 + 1
    year = d.year - int(d.month <= 6)
    return date(year, month, min(d.day, calendar.monthrange(year, month)[1]))


def opening_weight(start, end):
    if (end.year - start.year) * 12 + end.month - start.month != 1 or any(
        d.day != calendar.monthrange(d.year, d.month)[1] for d in (start, end)
    ):
        raise ValueError("Adjacent calendar month ends required")
    if start.year != end.year:
        return 0.0
    return start.timetuple().tm_yday / (365 + calendar.isleap(start.year))


def panel(records, stamp, year):
    """Sorted by report date, already collapsed per stock, broker, day and year.

    A conflicting latest estimate is represented by None and blocks fallback.
    """
    left = window_start(stamp)
    latest = {}
    for org, when, y, v in reversed(records):
        if when <= left:
            break
        if when <= stamp and y in (year, year + 1):
            latest.setdefault((org, y), (v, when))
    result = {}
    for (org, y), (v, when) in latest.items():
        if y != year or v is None or not isfinite(v):
            continue
        far, t = latest.get((org, year + 1), (None, None))
        if far is not None and isfinite(far):
            result[org] = (v, far, max(when, t))
    return result


def index_reports(records):
    history = defaultdict(list)
    for stock, org, when, y, value in records:
        history[stock].append((org, when, y, value))
    for group in history.values():
        group.sort(key=lambda x: x[1])
    return history


def stock_changes(history, start, end):
    """Both observations reference end.year and end.year+1, including January."""
    w = opening_weight(start, end)

    def level(data, matched):
        return (1 - w) * median(data[o][0] for o in matched) + w * median(
            data[o][1] for o in matched
        )

    result = {}
    for stock, records in history.items():
        a = panel(records, start, end.year)
        if len(a) < MIN_ORGS:
            continue
        b = panel(records, end, end.year)
        matched = a.keys() & b.keys()
        if len(matched) < MIN_ORGS:
            continue
        result[stock] = (
            level(a, matched),
            level(b, matched),
            len(matched),
            max(b[o][2] for o in matched),
            sum(b[o][2] > start for o in matched),
        )
    return result


def aggregate(start, end, kind, code, previous, current, changes, *, source_dates):
    old_date, new_date = source_dates
    common = previous & current
    chosen = [changes[s] for s in sorted(common & changes.keys())]
    n = len(chosen)
    prev = sum(r[0] for r in chosen)
    curr = sum(r[1] for r in chosen)
    up = sum(r[1] > r[0] for r in chosen)
    down = sum(r[1] < r[0] for r in chosen)
    fresh = sum(r[4] for r in chosen)
    coverage = n / len(common) if common else 0
    issues = []
    if not previous or not current:
        issues.append("missing_members")
    if kind == "index" and any(
        d is None or not 0 <= (t - d).days <= 10
        for d, t in zip(source_dates, (start, end))
    ):
        issues.append("missing_or_stale_weight")
    if n < MIN_STOCKS or coverage < MIN_COVERAGE:
        issues.append("insufficient_coverage")
    if prev <= 0:
        issues.append("nonpositive_base")
    if not fresh:
        issues.append("no_new_reports")
    return dict(
        obs_date=end,
        universe_type=kind,
        universe_code=code,
        start_date=start,
        previous_member_date=old_date,
        current_member_date=new_date,
        target_year=end.year,
        next_year_weight=opening_weight(start, end),
        common_stocks=len(common),
        matched_stocks=n,
        matched_pairs=sum(r[2] for r in chosen),
        new_report_pairs=fresh,
        stock_coverage=coverage,
        up_stocks=up,
        down_stocks=down,
        entries=len(current - previous) if previous and current else None,
        exits=len(previous - current) if previous and current else None,
        opening_np=prev if n else None,
        closing_np=curr if n else None,
        revision_rate=curr / prev - 1 if prev > 0 and fresh else None,
        revision_breadth=(up - down) / n if n and fresh else None,
        is_revision_eligible=not issues,
        quality_reasons=issues,
        source_max_report_date=max((r[3] for r in chosen), default=None),
        availability_basis="report_date_reconstructed",
        revision_version=VERSION,
    )
