"""Wind onshore/offshore RMB spot and supplementary US Treasury real yields."""

import asyncio

from alphahome.common.task_system.task_decorator import task_register
from alphahome.fetchers.sources.wind.edb import fetch_edb
from .global_allocation_daily import DailyWindowTask


@task_register()
class WindGlobalDailyTask(DailyWindowTask):
    name = "wind_macro_global_daily"
    table_name = "macro_global_daily"
    data_source = "wind"
    description = "Wind EDB 美元兑在岸、离岸人民币即期与美国10年国债实际收益率"
    codes = ("M0067855", "G8322317", "G1147401")
    default_start_date = "19810102"
    primary_keys = ["series_id", "date"]
    schema_def = {
        "series_id": {"type": "VARCHAR(12)", "constraints": "NOT NULL"},
        "date": {"type": "DATE", "constraints": "NOT NULL"},
        "value": {"type": "NUMERIC(18,8)", "constraints": "NOT NULL"},
    }

    async def get_latest_date_for_task(self):
        return await self.db.fetch_val("""
            SELECT CASE WHEN count(*) = cardinality($1::text[]) THEN min(latest) END
            FROM (SELECT max(date) AS latest FROM wind.macro_global_daily
                  WHERE series_id = ANY($1::text[]) GROUP BY series_id) s
            """, list(self.codes))

    async def fetch_batch(self, params, stop_event=None):
        return await asyncio.to_thread(fetch_edb, self.codes, params["start_date"], params["end_date"])
