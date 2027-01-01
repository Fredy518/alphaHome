"""Recover missing SZSE ETF listing-day shares using dated exchange evidence only."""

from datetime import date, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from .szse_share_reference import normalize_share_rows


async def listing_keys(db, start: date, end: date, known: set[str], today: date):
    lo = max(start, today - timedelta(days=7))
    if lo > min(end, today):
        return {}
    rows = await db.fetch(
        """SELECT b.ts_code,b.list_date,s.fd_share
           FROM rawdata.fund_basic b
           JOIN rawdata.fund_etf_basic e ON e.ts_code=b.ts_code
           JOIN rawdata.fund_daily d ON d.ts_code=b.ts_code AND d.trade_date=b.list_date
           LEFT JOIN rawdata.fund_share s ON s.ts_code=b.ts_code AND s.trade_date=b.list_date
           WHERE b.list_date BETWEEN $1 AND $2 AND b.ts_code ~ '^15[0-9]{4}[.]SZ$'""",
        lo,
        min(end, today),
    )
    return {
        (code, pd.Timestamp(day)): amount
        for code, day, amount in rows
        if code not in known
    }


def include_listings(frame, reference, listings, sessions):
    if not listings:
        return frame
    dates = set(pd.to_datetime(sessions))
    rows = []
    for row in reference.itertuples(index=False):
        key = (row.ts_code, pd.Timestamp(row.trade_date))
        if key not in listings:
            continue
        if key[1] not in dates or row.fd_share <= 0:
            raise ValueError("fund_share_listing_day_invalid")
        if listings[key] is not None and listings[key] != row.fd_share:
            raise ValueError("fund_share_listing_conflict")
        rows.append((*key, row.fd_share))
    if len(rows) != len(listings) or {(code, d) for code, d, _ in rows} != set(
        listings
    ):
        raise ValueError("fund_share_listing_reference_missing")
    data = normalize_share_rows(
        pd.concat(
            [frame, pd.DataFrame(rows, columns=["ts_code", "trade_date", "fd_share"])],
            ignore_index=True,
        )
    )
    data.attrs.update(frame.attrs)
    data.attrs["szse_listing_keys"] = [(c, str(d.date())) for c, d, _ in sorted(rows)]
    return data


def shanghai_today():
    return pd.Timestamp.now(tz=ZoneInfo("Asia/Shanghai")).date()
