"""Monthly constituent snapshots use the last open day, not a weekend label."""
import pandas as pd

from ...tools.calendar import get_trade_days_between


async def month_end_batches(start_date, end_date, db_manager):
    start, end = pd.Timestamp(start_date).normalize(), pd.Timestamp(end_date).normalize()
    months = pd.date_range(start=start, end=end, freq='ME')
    if not len(months):
        return []
    days = pd.to_datetime(await get_trade_days_between(
        months[0].replace(day=1), months[-1], exchange='SSE', db_manager=db_manager))
    batches = []
    for month_end in months:
        observed = days[(days.year == month_end.year) & (days.month == month_end.month)]
        if not len(observed):
            raise ValueError(f'month_end_trading_calendar_missing:{month_end:%Y-%m}')
        trade_date = observed.max()
        if start <= trade_date <= end:
            batches.append({'trade_date': trade_date.strftime('%Y%m%d')})
    return batches
