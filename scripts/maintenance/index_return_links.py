"""Validate and repair an explicitly reviewed set of adjacent index returns.

The caller owns the transaction, snapshots, advisory lock and commit. No automatic
discovery of securities or changes to the collection schedule.
"""

from datetime import date
from decimal import Decimal, ROUND_HALF_UP

from psycopg2.extras import execute_values

FIELDS = ("pre_close", "close", "high", "change", "pct_change")
TICK = Decimal("0.000001")
PRICE_TOLERANCE = Decimal("0.005")


def returns(previous, close):
    if not (previous.is_finite() and close.is_finite() and previous > 0 and close > 0):
        raise ValueError("Nonpositive or nonfinite price")
    difference = close - previous
    return (
        difference.quantize(TICK, rounding=ROUND_HALF_UP),
        (difference * 100 / previous).quantize(TICK, rounding=ROUND_HALF_UP),
    )


def reviewed_rows(plan):
    """Reject ambiguous input or links outside the approved dependency chain."""
    if tuple(plan["names"]) != FIELDS or not plan["rows"]:
        raise ValueError("Unknown column contract or empty proposal")
    keys = set()
    before_after = {}
    result = []
    for row in plan["rows"]:
        code = row["code"]
        day, prior = date.fromisoformat(row["day"]), date.fromisoformat(row["prior"])
        key = (code, day)
        if key in keys or prior >= day or code not in plan["codes"]:
            raise ValueError("Duplicate key, invalid date or unapproved code")
        keys.add(key)
        old, new = [
            tuple(Decimal(str(x)) if x is not None else None for x in row[side])
            for side in ("before", "after")
        ]
        if len(old) != len(FIELDS) or len(new) != len(FIELDS) or row["write"] != (old != new):
            raise ValueError("Input row has changed")
        ref, close, high, change, pct = new
        if returns(ref, close) != (change, pct):
            raise ValueError("Invalid return arithmetic")
        if any(
            abs(actual - Decimal(str(row[name]))) > PRICE_TOLERANCE
            for actual, name in [(ref, "ref_price"), (close, "close_price")]
        ):
            raise ValueError("Closing level differs from approved reference")
        if high != old[2] and not (
            old[2] is not None and high == close and close - old[2] == Decimal("0.01")
        ):
            raise ValueError("Unexpected change to intraday high")
        before_after[key] = (old[1], close)
        result.append((code, day, prior, *old, *new, old != new))
    for code, day, prior, *payload in result:
        if (code, prior) in before_after and before_after[code, prior][1] != payload[5]:
            raise ValueError("Proposed reference breaks a linked close")
    return result


def stage(cursor, plan):
    rows = reviewed_rows(plan)
    cursor.execute(
        """CREATE TEMP TABLE checked_links(
           ts_code text, trade_date date, previous_date date,
           old_ref numeric,old_close numeric,old_high numeric,old_change numeric,old_pct numeric,
           new_ref numeric,new_close numeric,new_high numeric,new_change numeric,new_pct numeric,
           do_write boolean NOT NULL, PRIMARY KEY(ts_code,trade_date)) ON COMMIT DROP"""
    )
    execute_values(cursor, "INSERT INTO checked_links VALUES %s", rows, page_size=500)
    cursor.execute("ANALYZE checked_links")
    return sum(row[-1] for row in rows)


def validate(cursor, after=False):
    """Check predecessor, venue calendar, coverage, prices and return precision."""
    side = "new" if after else "old"
    cursor.execute(
        f"""SELECT count(*),count(*) FILTER (WHERE
             d.ts_code IS NULL OR p.trade_date IS DISTINCT FROM s.previous_date
             OR coalesce(prev.new_close,p.close) IS DISTINCT FROM s.new_ref
             OR ROW(d.pre_close,d.close,d.high,d.change,d.pct_change) IS DISTINCT FROM
                ROW(s.{side}_ref,s.{side}_close,s.{side}_high,s.{side}_change,s.{side}_pct)
             OR s.new_close < d.low OR s.new_close > s.new_high
             OR (s.old_close IS DISTINCT FROM s.new_close AND
                 (d.low IS NULL OR s.new_high IS NULL))
             OR s.new_change IS DISTINCT FROM s.new_close-s.new_ref
             OR s.new_pct IS DISTINCT FROM round((s.new_close-s.new_ref)*100/s.new_ref,6)
             OR s.previous_date IS DISTINCT FROM (
                SELECT max(cal_date) FROM rawdata.others_calendar c
                WHERE c.exchange=CASE right(s.ts_code,2) WHEN 'SH' THEN 'SSE' ELSE 'SZSE' END
                AND c.is_open=1 AND c.cal_date<s.trade_date)
             OR NOT EXISTS (SELECT FROM rawdata.others_calendar c
                WHERE c.exchange=CASE right(s.ts_code,2) WHEN 'SH' THEN 'SSE' ELSE 'SZSE' END
                AND c.is_open=1 AND c.cal_date=s.trade_date)
           ) FROM checked_links s
           LEFT JOIN rawdata.index_factor_pro d USING(ts_code,trade_date)
           LEFT JOIN LATERAL (
              SELECT trade_date,close FROM rawdata.index_factor_pro r
              WHERE r.ts_code=s.ts_code AND r.trade_date<s.trade_date
              ORDER BY r.trade_date DESC LIMIT 1
           ) p ON true
           LEFT JOIN checked_links prev ON prev.ts_code=s.ts_code AND prev.trade_date=p.trade_date"""
    )
    count, bad = cursor.fetchone()
    if not count or bad:
        raise ValueError(f"Invalid index return links ({bad} of {count})")
    # Every changed close must have its immediate successor rechecked.
    cursor.execute(
        """SELECT count(*) FROM checked_links s
           LEFT JOIN LATERAL (
               SELECT trade_date FROM rawdata.index_factor_pro d
               WHERE d.ts_code=s.ts_code AND d.trade_date>s.trade_date
               ORDER BY trade_date LIMIT 1
           ) n ON true
           LEFT JOIN checked_links t ON t.ts_code=s.ts_code AND t.trade_date=n.trade_date
           WHERE s.old_close IS DISTINCT FROM s.new_close
             AND (t.trade_date IS NULL OR t.new_ref IS DISTINCT FROM s.new_close)"""
    )
    if cursor.fetchone()[0]:
        raise ValueError("Missing successor for corrected close")
    if after:
        cursor.execute(
            """SELECT count(*) FROM checked_links s
               JOIN rawdata.index_factor_pro d USING (ts_code,trade_date)
               JOIN rawdata.index_factor_pro p ON p.ts_code=s.ts_code
                                              AND p.trade_date=s.previous_date
               WHERE d.pre_close=p.close AND d.change=d.close-p.close
                 AND d.pct_change=round((d.close-p.close)*100/p.close,6)"""
        )
        if cursor.fetchone()[0] != count:
            raise ValueError("Readback does not match actual previous closes")
    return count


def repair(cursor, expected):
    cursor.execute("LOCK TABLE tushare.index_factor_pro IN SHARE ROW EXCLUSIVE MODE")
    validate(cursor)
    cursor.execute(
        """UPDATE tushare.index_factor_pro d SET
              pre_close=s.new_ref,close=s.new_close,high=s.new_high,
              change=s.new_change,pct_change=s.new_pct,update_time=localtimestamp
           FROM checked_links s
           WHERE d.ts_code=s.ts_code AND d.trade_date=s.trade_date AND s.do_write
             AND ROW(d.pre_close,d.close,d.high,d.change,d.pct_change) IS NOT DISTINCT FROM
                 ROW(s.old_ref,s.old_close,s.old_high,s.old_change,s.old_pct)"""
    )
    if cursor.rowcount != expected:
        raise ValueError("Unexpected update count")
    return validate(cursor, after=True)
