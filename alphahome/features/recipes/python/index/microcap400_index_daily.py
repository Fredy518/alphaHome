"""沪深微盘 400 月频等权指数，日线与调样证据在同一事务发布。"""

from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta

import asyncpg
import numpy as np
import pandas as pd

from alphahome.features.registry import feature_register
from alphahome.features.storage.python_feature import PythonFeatureTable

BASE_DATE = date(1999, 12, 30)
BASE_POINTS = 1000.0
MEMBER_COUNT = 400
SERIES = "AH_MICROCAP400_MONTHLY_EW_V1"
# First day with the provider's daily risk-warning list. Missing later
# snapshots must not silently switch the selection back to historical names.
FIRST_ST_SNAPSHOT = date(2016, 8, 9)
NORMALIZED_NAME_SQL = "upper(translate(n.name, '＊ＳＴＰＧＮ　', '*STPGN '))"
SCREENING_SQL = """
    NOT warned
    AND coalesce(historical_name, '') !~ '^退市|退$'
    AND CASE WHEN use_st THEN NOT (NOT quoted AND warned_previous_session
                                   AND coalesce(historical_name, '') ~ '^[SGN]*([*]?ST|PT)')
             ELSE historical_name IS NOT NULL AND historical_name !~ '^[SGN]*([*]?ST|PT)' END
"""


def rebalance_schedule(sessions):
    """Map effective session -> last open session on/before the second Friday."""
    if not sessions or sessions[0] != BASE_DATE:
        raise ValueError("Microcap history must include the base session")
    schedule = {BASE_DATE: BASE_DATE}
    for year, month in sorted({(day.year, day.month) for day in sessions}):
        first = date(year, month, 1)
        friday = first + timedelta(days=7 + (4 - first.weekday()) % 7)
        following = bisect_right(sessions, friday)
        if 0 < following < len(sessions):
            schedule[sessions[following]] = sessions[following - 1]
    return schedule


# One stock_basic identity per RMB share, including historically delisted names.
# Its current identifiers have backfilled quotes/caps across the reviewed code
# changes. Joining by that identity prevents ranking duplicate old quote codes.
MEMBERS_SQL = f"""
    WITH listed AS (
        SELECT ts_code
        FROM rawdata.stock_basic
        WHERE exchange IN ('SSE','SZSE') AND curr_type = 'CNY'
          AND list_date <= $1 AND (delist_date IS NULL OR delist_date > $1)
    ), candidates AS (
        SELECT s.ts_code, cap.total_mv, cap.trade_date AS cap_date, $2::boolean AS use_st,
               CASE WHEN n.end_date IS NULL OR n.end_date >= $1
                    THEN {NORMALIZED_NAME_SQL} END AS historical_name,
               st.ts_code IS NOT NULL AS warned, px.ts_code IS NOT NULL AS quoted,
               prior_st.ts_code IS NOT NULL AS warned_previous_session
        FROM listed s
        LEFT JOIN LATERAL (
            SELECT total_mv, trade_date FROM rawdata.stock_dailybasic b
            WHERE b.ts_code = s.ts_code AND b.trade_date <= $1
            ORDER BY b.trade_date DESC LIMIT 1
        ) cap ON TRUE
        LEFT JOIN LATERAL (
            SELECT name, end_date FROM rawdata.stock_namechange h
            WHERE h.ts_code = s.ts_code AND h.start_date <= $1
              AND (h.ann_date IS NULL OR h.ann_date <= $1)
            ORDER BY h.start_date DESC LIMIT 1
        ) n ON TRUE
        LEFT JOIN rawdata.stock_st st ON st.ts_code=s.ts_code AND st.trade_date=$1
        LEFT JOIN rawdata.stock_daily px ON px.ts_code=s.ts_code AND px.trade_date=$1
        LEFT JOIN rawdata.stock_st prior_st ON prior_st.ts_code=s.ts_code AND prior_st.trade_date=(
            SELECT pretrade_date FROM rawdata.others_calendar WHERE exchange='SSE' AND cal_date=$1
        )
    ), screened AS (
        SELECT * FROM candidates
        WHERE {SCREENING_SQL}
    ), ranked AS (
        SELECT *, count(*) FILTER (WHERE total_mv>0) OVER () AS eligible_count,
               count(*) FILTER (WHERE quoted AND (cap_date IS DISTINCT FROM $1
                                 OR total_mv IS NULL OR total_mv<=0)) OVER () AS missing_quoted_caps
        FROM screened
    )
    SELECT ts_code, total_mv::float8 AS total_mv, cap_date, eligible_count, missing_quoted_caps
    FROM ranked WHERE total_mv>0 ORDER BY total_mv ASC, ts_code ASC LIMIT 400
"""


def price_basket(gross, has_quote, level):
    """Gross relatives by session and member; one equal notional per member."""
    if (not np.isfinite(gross).all() or (gross <= 0).any()
            or not has_quote.any(axis=1).all()):
        raise ValueError("Invalid prices or missing all held quotes on a trading day")
    value = np.cumprod(gross, axis=0)
    # The initial weights apply only once. Each column then follows its own path.
    prior = np.vstack([np.ones(gross.shape[1]), value[:-1]])
    prior_weights = prior / prior.sum(axis=1, keepdims=True)
    closes = level * value.mean(axis=1)
    returns = closes / np.r_[level, closes[:-1]] - 1
    unquoted_weight = (prior_weights * ~has_quote).sum(axis=1)
    return closes, returns, unquoted_weight


@feature_register
class Microcap400IndexDailyFeature(PythonFeatureTable):
    name = "microcap400_index_daily"
    materialized_view_name = name
    members_view_name = "microcap400_index_members"
    description = "自建沪深微盘400指数（月度调样等权，日频收盘）"
    category = "index"
    date_column = "trade_date"
    primary_keys = ("trade_date",)
    daily_update_cadence = "daily"
    refresh_strategy = "full"
    supported_strategies = ("full",)
    source_tables = [
        "rawdata.others_calendar", "rawdata.stock_basic", "rawdata.stock_dailybasic",
        "rawdata.stock_st", "rawdata.stock_namechange", "rawdata.stock_daily",
    ]
    quality_checks = {
        "required_keys": ["trade_date", "close", "daily_return", "formation_date"],
        "row_count_change": {"threshold": 0},
    }

    def get_create_sql(self):
        return f"""
        CREATE TABLE IF NOT EXISTS {self.full_name} (
            trade_date date PRIMARY KEY,
            series_id text NOT NULL,
            close double precision NOT NULL CHECK (close > 0),
            daily_return double precision NOT NULL CHECK (daily_return > -1),
            formation_date date NOT NULL,
            effective_date date NOT NULL,
            risk_source text NOT NULL,
            eligible_count integer NOT NULL CHECK (eligible_count >= 400),
            quoted_count integer NOT NULL CHECK (quoted_count BETWEEN 0 AND 400),
            unquoted_weight double precision NOT NULL CHECK (unquoted_weight BETWEEN 0 AND 1),
            members jsonb,
            CHECK (formation_date <= effective_date AND effective_date <= trade_date),
            CHECK ((members IS NOT NULL) = (effective_date = trade_date)),
            CHECK (jsonb_typeof(members)='array' AND jsonb_array_length(members)=400)
        )
        """

    def get_post_create_sqls(self):
        return [f"""
            CREATE OR REPLACE VIEW {self.schema}.{self.members_view_name} AS
            SELECT d.series_id, d.formation_date, d.effective_date, d.risk_source,
                   j.rank::integer AS cap_rank, j.member->>'ts_code' AS ts_code,
                   (j.member->>'total_mv')::double precision AS total_mv_10k,
                   (j.member->>'cap_date')::date AS cap_date,
                   1.0 / 400 AS target_weight
            FROM {self.full_name} d
            CROSS JOIN LATERAL jsonb_array_elements(d.members)
                WITH ORDINALITY AS j(member, rank)
            WHERE d.members IS NOT NULL
        """]

    def expected_keys_sql(self, start, end):
        return f"""
            SELECT cal_date AS trade_date FROM rawdata.others_calendar
            WHERE exchange='SSE' AND is_open=1
              AND cal_date BETWEEN DATE '{max(BASE_DATE, start).isoformat()}'
                               AND DATE '{end.isoformat()}'
              AND cal_date <= (SELECT max(trade_date) FROM rawdata.stock_daily)
        """

    async def _basket(self, db, signal):
        use_st = signal >= FIRST_ST_SNAPSHOT
        coverage = await db.fetchrow("""
            SELECT EXISTS(SELECT FROM rawdata.stock_dailybasic WHERE trade_date=$1) AS caps,
                   EXISTS(SELECT FROM rawdata.stock_st WHERE trade_date=$1) AS st
        """, signal)
        if not coverage["caps"] or (use_st and not coverage["st"]):
            raise ValueError(f"Missing formation-day cap or risk-warning snapshot: {signal}")
        members = await db.fetch(MEMBERS_SQL, signal, use_st)
        if len(members) != MEMBER_COUNT or len({m["ts_code"] for m in members}) != MEMBER_COUNT:
            raise ValueError(f"Cannot form 400 unique members on {signal}")
        if members[0]["missing_quoted_caps"]:
            raise ValueError(f"Missing formation-day capitalization for eligible quoted stock on {signal}")
        basket = [dict(ts_code=m["ts_code"], total_mv=m["total_mv"],
                       cap_date=m["cap_date"].isoformat()) for m in members]
        return basket, members[0]["eligible_count"], "stock_st" if use_st else "name_history_proxy"

    async def _period(self, db, sessions, signal, level):
        effective = sessions[0]
        basket, eligible, risk_source = await self._basket(db, signal)
        codes = [member["ts_code"] for member in basket]
        data = await db.fetch("""
            SELECT trade_date, ts_code, close::float8 AS close, pre_close::float8 AS pre_close
            FROM rawdata.stock_daily
            WHERE trade_date BETWEEN $1 AND $2 AND ts_code=ANY($3::varchar[])
        """, effective, sessions[-1], codes)
        day_index = {day: i for i, day in enumerate(sessions)}
        member_index = {code: i for i, code in enumerate(codes)}
        gross = np.ones((len(sessions), MEMBER_COUNT))
        quoted = np.zeros(gross.shape, dtype=bool)
        for row in data:
            i, j = day_index[row["trade_date"]], member_index[row["ts_code"]]
            if not row["close"] or not row["pre_close"] or min(row["close"], row["pre_close"]) <= 0:
                raise ValueError(f"Invalid member quote on {row['trade_date']} for {row['ts_code']}")
            gross[i, j] = row["close"] / row["pre_close"]
            quoted[i, j] = True
        if effective == BASE_DATE:
            gross[0] = 1.0
        closes, returns, unquoted_weight = price_basket(gross, quoted, level)
        return pd.DataFrame({
            "trade_date": sessions, "series_id": SERIES, "close": closes,
            "daily_return": returns, "formation_date": signal, "effective_date": effective,
            "risk_source": risk_source, "eligible_count": eligible,
            "quoted_count": quoted.sum(axis=1), "unquoted_weight": unquoted_weight,
            "members": [json.dumps(basket, separators=(",", ":"))] + [None] * (len(sessions) - 1),
        })

    async def compute(self, start_date, end_date):
        cutoff = datetime.strptime(end_date, "%Y%m%d").date()
        db = await asyncpg.connect(self._db_manager.connection_string, command_timeout=300)
        try:
            async with db.transaction(isolation="repeatable_read", readonly=True):
                rows = await db.fetch(self.expected_keys_sql(BASE_DATE, cutoff) + " ORDER BY cal_date")
                sessions = [r["trade_date"] for r in rows]
                schedule = rebalance_schedule(sessions)
                offsets = [bisect_left(sessions, day) for day in sorted(schedule)]
                periods = []
                level = BASE_POINTS
                for begin, stop in zip(offsets, offsets[1:] + [len(sessions)]):
                    days = sessions[begin:stop]
                    period = await self._period(db, days, schedule[days[0]], level)
                    periods.append(period)
                    level = period["close"].iloc[-1]
                return pd.concat(periods, ignore_index=True)
        finally:
            await db.close()
