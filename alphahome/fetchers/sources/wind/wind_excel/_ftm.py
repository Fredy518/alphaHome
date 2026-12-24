"""Offline helpers for December year-end indices. No automatic FY-label switching."""

import math
from datetime import date
from numbers import Real

from ._inputs import day


def _check(values):
    if any(
        isinstance(v, bool) or not isinstance(v, Real) or not math.isfinite(v)
        for v in values
    ):
        raise ValueError(
            "Supply finite numeric observations from a common date and universe"
        )


def ftm_netprofit(trade_date, *, current_year_profit, next_year_profit):
    """Interpolate calendar-year profits using inclusive day-of-year weights.

    Map labels to actual calendar years first. The sample indicates FY2/FY3
    before the spring reset, FY1/FY2 afterwards. No calendar rule is assumed.
    """
    _check((current_year_profit, next_year_profit))
    stamp = date.fromisoformat(day(trade_date))
    days = date(stamp.year, 12, 31).timetuple().tm_yday
    elapsed = stamp.timetuple().tm_yday
    return (
        (days - elapsed) * float(current_year_profit)
        + elapsed * float(next_year_profit)
    ) / days


def ftm_pe(*, fy_pe, fy_profit, ftm_profit):
    """Construct a P/E using a matched annual P/E and profit, plus FTM profit.

    Use one index and date, one annual horizon and common profit units. This
    positive-earnings ratio is derived and not a vendor-supplied multiple.
    """
    _check((fy_pe, fy_profit, ftm_profit))
    if min(fy_pe, fy_profit, ftm_profit) <= 0:
        raise ValueError("FTM P/E requires positive P/E and profits")
    result = float(fy_pe) * (float(fy_profit) / float(ftm_profit))
    if not math.isfinite(result) or result <= 0:
        raise ValueError("Invalid FTM P/E")
    return result


def ftm_revision(
    start,
    end,
    *,
    start_ftm,
    end_ftm,
    current_year_profit,
    next_year_profit,
    added_at_start_weight=None,
    removed_at_start_weight=None,
):
    """Decompose two snapshots with end forecasts held at the opening weights.

    Supply the two calendar-year totals observed at the end, in the same units
    as FTM. Entrants use end estimates and exits use opening estimates, both
    at the opening calendar weights. Pass two explicit zeros for a verified
    unchanged universe. Unknown composition leaves the common return unset.
    Remaining changes can still reflect shifts in analyst coverage.
    """
    a, b = (date.fromisoformat(day(v)) for v in (start, end))
    if a >= b or (a.year != b.year and a != date(b.year - 1, 12, 31)):
        raise ValueError(
            "Use ordered dates in one year or start on the prior December 31"
        )
    _check((start_ftm, end_ftm, current_year_profit, next_year_profit))
    if min(start_ftm, end_ftm) <= 0:
        raise ValueError("Positive FTM totals required")
    ref = ftm_netprofit(
        b.isoformat(),
        current_year_profit=current_year_profit,
        next_year_profit=next_year_profit,
    )
    if not math.isclose(ref, end_ftm, rel_tol=1e-6, abs_tol=0):
        raise ValueError("Check end forecast years, precision and profit units")
    base_weight = (
        a.timetuple().tm_yday / date(a.year, 12, 31).timetuple().tm_yday
        if a.year == b.year
        else 0.0
    )
    weight = b.timetuple().tm_yday / date(b.year, 12, 31).timetuple().tm_yday
    roll = (weight - base_weight) * (next_year_profit - current_year_profit)
    fixed = end_ftm - roll
    rate = effect = None
    if added_at_start_weight is not None or removed_at_start_weight is not None:
        _check((added_at_start_weight, removed_at_start_weight))
        base = start_ftm - removed_at_start_weight
        if base <= 0:
            raise ValueError("Positive opening profit of continuing members required")
        rate = (fixed - added_at_start_weight) / base - 1
        effect = (added_at_start_weight - removed_at_start_weight) / start_ftm
    return dict(
        raw=end_ftm / start_ftm - 1,
        time=roll / start_ftm,
        ex_time=fixed / start_ftm - 1,
        composition=effect,
        common_rate=rate,
    )
