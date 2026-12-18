"""Read-only acceptance against the December 17 repair and pre-change snapshots."""

from decimal import Decimal
from unittest.mock import Mock

import pandas as pd
import psycopg2
from alphahome.pit.pit_income_quarterly_manager import PITIncomeQuarterlyManager
from scripts.maintenance.pit_repair_ab import (
    AF,
    KEY,
    B,
    Context,
    FinancialIndicatorsCalculator,
    get_database_url,
)


def check(q):
    ctx = Context(q)

    def rows(sql):
        q.execute(sql)
        return q.fetchall()

    def require(ok, reason):
        if not ok:
            raise ValueError(reason)

    backup = "pit_backup_ab_20261217"
    tbl = "pit_income_quarterly"
    current = pd.DataFrame(
        ctx.fetch_sync(f"""
        select {KEY}, t.n_income_attr_p, {AF} from pit.{tbl} t
        join (select {KEY} from {backup}.{tbl}) b using({KEY})""")
    )
    require(len(current) == 198, "forecast coverage")
    history = pd.DataFrame(
        ctx.fetch_sync(f"""
        select {KEY},{AF} from pit.{tbl}
        where data_source='report' and ts_code in
        (select ts_code from {backup}.{tbl})""")
    )
    manager = PITIncomeQuarterlyManager()
    manager._batch_query_historical_data = Mock(return_value=history)
    target = current.drop(columns=AF.split(",")).copy()
    target["total_profit"] = target.n_income_attr_p
    actual = manager._fill_missing_from_report(target)
    for col in AF.split(","):
        pd.testing.assert_series_equal(
            actual[col].astype(float), current[col].astype(float), check_exact=True
        )
    print("forecast python replay", len(current))
    calc = FinancialIndicatorsCalculator(ctx)
    for day, quarter, ttm in [
        ("2023-12-12", "117227124.27", "355900963.11"),
        ("2023-12-13", "117189126.53", "355905712.82"),
        ("2024-04-20", "117189126.53", "334141936.00"),
    ]:
        frame = calc._fetch_pit_data_batch(
            day, ["600853.SH"], target_data_sources=["report", "express"]
        )
        profit = frame.set_index(frame.end_date.astype(str)).n_income_attr_p
        values = [Decimal(str(x)).quantize(Decimal(".01")) for x in profit.head(4)]
        print(day, profit["2023-09-30"], sum(values))
        require(
            Decimal(str(profit["2023-09-30"])) == Decimal(quarter)
            and sum(values) == Decimal(ttm),
            day,
        )
    ind = "pit_financial_indicators"
    for end, day, value in [
        ("20230930", "20231213", "5.2584"),
        ("20240930", "20241029", "41.1020"),
    ]:
        q.execute(
            f"select n_income_yoy_growth from pit.{ind} where ts_code='600853.SH' and end_date=%s and ann_date=%s",
            (end, day),
        )
        require(q.fetchall() == [(Decimal(value),)], day)
    n, bad = rows(f"""with changes as materialized ({B})
      select count(*),count(*) filter(where i.source_available_date>i.ann_date or i.source_available_date is null
         or not exists(select 1 from changes c where c.ts_code=i.ts_code
         and c.effective<=i.ann_date and (c.expiry is null or c.expiry>i.ann_date)))
      from pit.{ind} i join {backup}.{ind} b using({KEY})""")[0]
    require((n, bad) == (438, 0), (n, bad))
    print("indicators, invalid clocks", n, bad)
    print(
        "P rows with changed inputs",
        rows(f"""select count(*),count(distinct p.ts_code)
        from factors.p_factor p join {backup}.{ind} b using({KEY})
        join pit.{ind} i using({KEY}) where
        (p.roe_excl,p.roa_excl,p.net_margin_ttm,p.n_income_yoy_growth)
        is distinct from (i.roe_excl_ttm,i.roa_excl_ttm,i.net_margin_ttm,i.n_income_yoy_growth)"""),
    )


if __name__ == "__main__":
    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        check(q)
