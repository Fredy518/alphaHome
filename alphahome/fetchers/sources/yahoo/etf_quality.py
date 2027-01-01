"""Full-history USD ETF checks shared by the collection task and laptop schedule."""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np

# First exchange bars, which can be later than fund inception.
FIRST_TRADE = {
    "URTH": date(2012, 1, 12),
    "PBUS": date(2017, 9, 25),
    "IDEV": date(2017, 3, 27),
}
NY = ZoneInfo("America/New_York")
TOL = 3e-6  # Yahoo re-rounds historical adjusted prices between requests.


class IncompleteSeries(ValueError):
    pass


def sessions(start, end):
    from alphahome.fetchers.sources.massive.massive_task import MassiveTask

    return MassiveTask.sessions(start, end)


def latest_close(stamp):
    ny = stamp.astimezone(NY)
    end = ny.date() if ny.hour >= 17 else ny.date() - timedelta(days=1)
    return sessions(end - timedelta(days=14), end)[-1]


def check_frame(symbol, data, days):
    if data.empty or data.date.tolist() != days:
        raise IncompleteSeries(f"{symbol}: session coverage")
    if not data.series_id.eq(symbol).all():
        raise ValueError("unexpected ticker")
    for col in (
        "value",
        "adjusted_close",
        "distribution",
        "capital_gain",
        "split_ratio",
    ):
        values = data[col] if col in ("value", "adjusted_close") else data[col].dropna()
        if not np.isfinite(values).all() or (values <= 0).any():
            raise ValueError(f"{symbol}: invalid {col}")
    px, adj = data.value, data.adjusted_close
    cash = data.distribution.fillna(0) + data.capital_gain.fillna(0)
    # Close is already split adjusted. Do not apply split_ratio again.
    error = ((adj / adj.shift()) * ((px.shift() - cash) / px) - 1).abs().iloc[1:]
    if (
        not np.isfinite(error).all()
        or (error > TOL).any()
        or abs(adj.iloc[-1] / px.iloc[-1] - 1) > TOL
    ):
        raise ValueError(f"{symbol}: inconsistent distribution adjustment")
    return {
        "first": days[0],
        "last": days[-1],
        "rows": len(data),
        "distributions": int(data.distribution.count()),
        "splits": int(data.split_ratio.count()),
        "gains": int(data.capital_gain.count()),
        "max_residual": float(error.max()) if len(error) else 0.0,
    }


def verified_series(symbol, end):
    from alphahome.fetchers.tasks.macro.allocation_markets import (
        yahoo_frame,
        yahoo_history,
    )

    days = sessions(FIRST_TRADE[symbol], end)
    if not days:
        raise ValueError("no sessions")
    start, stop = "19930101", days[-1].strftime("%Y%m%d")
    for secondary in (False, True):
        result = yahoo_history(symbol, start, stop, True, secondary=secondary)
        meta = result["meta"]
        if (
            meta["exchangeTimezoneName"] != NY.key
            or datetime.fromtimestamp(meta["firstTradeDate"], NY).date()
            != FIRST_TRADE[symbol]
        ):
            raise ValueError(f"{symbol}: listing metadata drift")
        try:
            data = yahoo_frame(result, start, stop, etf=True)
            report = check_frame(symbol, data, days)
        except ValueError as exc:
            # Only recover missing bars, never retry permission or identity failures.
            if secondary or not (
                isinstance(exc, IncompleteSeries)
                or str(exc).startswith("Missing adjusted close in ")
            ):
                raise
            continue
        return data, dict(report, endpoint="query2" if secondary else "query1")
    raise IncompleteSeries(symbol)
