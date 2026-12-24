"""Month-end matched revisions, independent of the report-quarter FTTM levels."""

from collections import defaultdict
from datetime import date, timedelta

import pandas as pd

from .base.monthly_snapshot_manager import PITMonthlySnapshotManager
from .calculators.earnings_revision import (
    VERSION,
    aggregate,
    index_reports,
    stock_changes,
    window_start,
)
from .pit_index_fttm_manager import IMPORTANT_INDEX_SPECS

TABLE = "pit_earnings_revision_monthly"
KEYS = ("obs_date", "universe_type", "universe_code")
REPORTS = """
SELECT ts_code, btrim(org_name), report_date, left(quarter,4)::int AS target,
       CASE WHEN min(np)=max(np) THEN min(np)::float8 END AS estimate
FROM rawdata.stock_report_rc
WHERE report_date>%s AND report_date<=%s AND quarter ~ '^[0-9]{4}Q4$'
  AND np IS NOT NULL AND btrim(org_name)<>'' AND ts_code IS NOT NULL
GROUP BY 1,2,3,4
"""
# Use the last complete snapshot in each calendar month. Never forward fill a
# missing membership month, particularly not across a potential rebalance.
INDICES = """
WITH dates AS (SELECT unnest(%s::date[]) AS d), valid AS (
 SELECT index_code,trade_date FROM rawdata.index_weight
 WHERE index_code=ANY(%s) AND trade_date BETWEEN %s AND %s
 GROUP BY 1,2 HAVING sum(weight) BETWEEN 99 AND 101
), picked AS (
 SELECT d,index_code,max(trade_date) AS dt FROM dates JOIN valid
 ON trade_date BETWEEN date_trunc('month',d)::date AND d GROUP BY 1,2
)
SELECT d,p.index_code,dt,array_agg(DISTINCT w.con_code)
FROM picked p JOIN rawdata.index_weight w ON w.index_code=p.index_code AND w.trade_date=p.dt
WHERE w.con_code IS NOT NULL GROUP BY 1,2,3
"""
# Some overlapping historical assignments exist. Prefer the latest effective
# start; do not choose between different sectors tied on that date.
SECTORS = """
WITH dates AS (SELECT unnest(%s::date[]) AS d), active AS (
 SELECT d,ts_code,l1_code,dense_rank() over(partition by d,ts_code order by in_date desc) AS rk
 FROM dates JOIN rawdata.index_swmember ON in_date<=d AND (out_date IS NULL OR out_date>=d)
 WHERE l1_code IS NOT NULL AND ts_code IS NOT NULL
), chosen AS (
 SELECT d,ts_code,min(l1_code) AS code FROM active WHERE rk=1
 GROUP BY d,ts_code HAVING count(DISTINCT l1_code)=1
)
SELECT d,code,d AS dt,array_agg(ts_code) FROM chosen GROUP BY 1,2
"""


class PITEarningsRevisionManager(PITMonthlySnapshotManager):
    DEFAULT_FULL_START = date(2016, 1, 31)

    def __init__(self):
        super().__init__(TABLE)

    def plan_incremental_months(self, months=3, cutoff_date=None, **kwargs):
        if getattr(self, "_planned_months", None) is not None:
            return list(self._planned_months)
        end = self.complete_month_cutoff(cutoff_date)
        start = self.incremental_months(max(3, int(months or 3)), end_date=end)[0]
        latest = self.context.query_dataframe(
            f"SELECT MAX(obs_date) AS last FROM pit.{TABLE}"
        ).iloc[0, 0]
        if pd.notna(latest):
            start = min(start, self.next_month_end(latest))
        else:
            start = self.DEFAULT_FULL_START
        return self.month_ends(max(self.DEFAULT_FULL_START, start), end)

    def plan_backfill_months(self, start_date=None, end_date=None, **kwargs):
        if getattr(self, "_planned_months", None) is not None:
            return list(self._planned_months)
        return self.month_ends(
            start_date or self.DEFAULT_FULL_START, self.complete_month_cutoff(end_date)
        )

    def incremental_update(self, months=3, batch_size=None, cutoff_date=None):
        return self._run(
            self.plan_incremental_months(months, cutoff_date),
            batch_size,
            "updated_records",
        )

    def full_backfill(self, start_date=None, end_date=None, batch_size=None):
        return self._run(
            self.plan_backfill_months(start_date, end_date),
            batch_size,
            "backfilled_records",
        )

    def calculate(self, months):
        dates = sorted(set(months) | {self.previous_month_end(d) for d in months})
        codes = [spec.code for spec in IMPORTANT_INDEX_SPECS]
        members = defaultdict(dict)
        for kind, sql, params in (
            ("index", INDICES, (dates, codes, dates[0].replace(day=1), dates[-1])),
            ("sw_l1", SECTORS, (dates,)),
        ):
            for d, code, stamp, names in self.context.query_dataframe(
                sql, params
            ).itertuples(index=False, name=None):
                members[d][kind, code] = (stamp, set(names))
        data = self.context.query_dataframe(
            REPORTS, (window_start(dates[0]), dates[-1])
        )
        if data.empty or max(data["report_date"]) < dates[-1] - timedelta(days=14):
            raise ValueError("研报未覆盖目标月末，停止替换")
        history = index_reports(data.itertuples(index=False, name=None))
        output = []
        for end in months:
            start = self.previous_month_end(end)
            changes = stock_changes(history, start, end)
            keys = {
                ("index", spec.code)
                for spec in IMPORTANT_INDEX_SPECS
                if spec.first_valid_weight_date <= end
            }
            keys.update(k for k in members[end] if k[0] == "sw_l1")
            if not changes or not any(k[0] == "sw_l1" for k in keys):
                raise ValueError(f"{end} 缺少研报匹配或行业成分")
            for kind, code in sorted(keys):
                dt0, old = members[start].get((kind, code), (None, set()))
                dt1, new = members[end].get((kind, code), (None, set()))
                output.append(
                    aggregate(
                        start,
                        end,
                        kind,
                        code,
                        old,
                        new,
                        changes,
                        source_dates=(dt0, dt1),
                    )
                )
        return pd.DataFrame(output)

    def _run(self, months, batch_size, key):
        self._ensure_table_exists()
        size = min(12, max(1, int(batch_size or 12)))
        total = 0
        for i in range(0, len(months), size):
            batch = months[i : i + size]
            data = self.calculate(batch)
            for stamp, g in data.groupby("obs_date"):
                if (
                    not {"000300.SH", "801120.SI"}.issubset(set(g.universe_code))
                    or not g.is_revision_eligible.any()
                ):
                    raise ValueError(f"{stamp} 缺少核心指数或全部不可用")
            total += self._atomic_replace_months(data, batch, list(data.columns), KEYS)
        self.stats["processed_records"] += total
        self.stats["success_records"] += total
        return {
            key: total,
            "processed_months": [d.isoformat() for d in months],
            "formula_version": VERSION,
            "availability_basis": "report_date_reconstructed",
        }
