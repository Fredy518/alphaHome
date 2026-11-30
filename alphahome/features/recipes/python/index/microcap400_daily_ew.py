"""Daily reconstitution and equal weighting for the self-built microcap 400."""

from datetime import datetime

import asyncpg
import numpy as np
import pandas as pd

from alphahome.features.registry import feature_register

from .microcap400_index_daily import (
    BASE_DATE,
    BASE_POINTS,
    FIRST_ST_SNAPSHOT,
    MEMBER_COUNT,
    NORMALIZED_NAME_SQL,
    SCREENING_SQL,
    Microcap400IndexDailyFeature,
)


SERIES = "AH_MICROCAP400_DAILY_EW_V1"
SESSION_BATCH_SIZE = 60

# The formation day and effective day join only after ranking. Securities
# without a same-day cap may carry the last observation only when unquoted.
DAILY_BASKETS_SQL = f"""
    WITH schedule AS MATERIALIZED (
        SELECT * FROM unnest($1::date[], $2::date[]) AS s(effective_date, formation_date)
    ), formation AS (
        SELECT DISTINCT s.formation_date AS day, cal.pretrade_date,
               s.formation_date >= $5::date AS use_st
        FROM schedule s
        JOIN rawdata.others_calendar cal ON cal.exchange='SSE' AND cal.cal_date=s.formation_date
    ), caps AS MATERIALIZED (
        SELECT ts_code, trade_date, total_mv FROM rawdata.stock_dailybasic
        WHERE trade_date BETWEEN $3 AND $4
    ), quotes AS MATERIALIZED (
        SELECT ts_code, trade_date, close::float8 AS close, pre_close::float8 AS pre_close
        FROM rawdata.stock_daily WHERE trade_date BETWEEN $3 AND $6
    ), candidates AS (
        SELECT f.day, f.use_st, s.ts_code,
               coalesce(cap.trade_date, older.trade_date) AS cap_date,
               coalesce(cap.total_mv, older.total_mv) AS total_mv,
               CASE WHEN n.end_date IS NULL OR n.end_date >= f.day
                    THEN {NORMALIZED_NAME_SQL} END AS historical_name,
               px.ts_code IS NOT NULL AS quoted,
               st.ts_code IS NOT NULL AS warned,
               prior_st.ts_code IS NOT NULL AS warned_previous_session
        FROM formation f
        JOIN rawdata.stock_basic s ON s.exchange IN ('SSE','SZSE') AND s.curr_type='CNY'
            AND s.list_date <= f.day AND (s.delist_date IS NULL OR s.delist_date > f.day)
        LEFT JOIN caps cap ON cap.ts_code=s.ts_code AND cap.trade_date=f.day
        LEFT JOIN quotes px ON px.ts_code=s.ts_code AND px.trade_date=f.day
        LEFT JOIN rawdata.stock_st st ON st.ts_code=s.ts_code AND st.trade_date=f.day
        LEFT JOIN rawdata.stock_st prior_st ON prior_st.ts_code=s.ts_code
                                             AND prior_st.trade_date=f.pretrade_date
        LEFT JOIN LATERAL (
            SELECT total_mv, trade_date FROM rawdata.stock_dailybasic old
            WHERE cap.trade_date IS NULL AND px.ts_code IS NULL
              AND old.ts_code=s.ts_code AND old.trade_date < f.day
            ORDER BY old.trade_date DESC LIMIT 1
        ) older ON TRUE
        LEFT JOIN LATERAL (
            SELECT name, end_date FROM rawdata.stock_namechange h
            WHERE h.ts_code=s.ts_code AND h.start_date <= f.day
              AND (h.ann_date IS NULL OR h.ann_date <= f.day)
            ORDER BY h.start_date DESC LIMIT 1
        ) n ON TRUE
    ), ranked AS (
        SELECT *, row_number() OVER (
                    PARTITION BY day ORDER BY (total_mv>0) DESC NULLS LAST, total_mv, ts_code
                ) AS cap_rank,
               count(*) FILTER (WHERE total_mv>0) OVER (PARTITION BY day) AS eligible_count,
               count(*) FILTER (WHERE quoted AND (cap_date IS DISTINCT FROM day
                                      OR total_mv IS NULL OR total_mv<=0))
                    OVER (PARTITION BY day) AS missing_quoted_caps
        FROM candidates WHERE {SCREENING_SQL}
    ), summary AS (
        SELECT dates.effective_date, dates.formation_date,
               CASE WHEN dates.formation_date >= $5 THEN 'stock_st' ELSE 'name_history_proxy' END AS risk_source,
               count(r.ts_code) AS member_count, count(DISTINCT r.ts_code) AS distinct_members,
               max(r.eligible_count) AS eligible_count, max(r.missing_quoted_caps) AS missing_quoted_caps,
               count(p.ts_code) AS quoted_count,
               count(*) FILTER (WHERE p.ts_code IS NOT NULL AND
                   NOT coalesce(p.close > 0 AND p.close < 'Infinity'::float8 AND
                                p.pre_close > 0 AND p.pre_close < 'Infinity'::float8, false)) AS invalid_quotes,
               avg(CASE WHEN p.ts_code IS NULL THEN 1.0 ELSE p.close/nullif(p.pre_close,0) END) AS gross,
               json_agg(json_build_object('ts_code',r.ts_code,'total_mv',r.total_mv::float8,'cap_date',r.cap_date)
                        ORDER BY r.cap_rank) AS members
        FROM schedule dates
        LEFT JOIN ranked r ON r.day=dates.formation_date
                             AND r.cap_rank <= {MEMBER_COUNT} AND r.total_mv>0
        LEFT JOIN quotes p ON p.ts_code=r.ts_code AND p.trade_date=dates.effective_date
        GROUP BY dates.effective_date, dates.formation_date
    )
    SELECT * FROM summary ORDER BY effective_date
"""


def daily_schedule(sessions):
    if not sessions or sessions[0] != BASE_DATE:
        raise ValueError("Microcap history must include the base session")
    return list(zip(sessions, [BASE_DATE, *sessions[:-1]]))


def daily_index_frame(rows):
    """Each row starts a new equal-weight portfolio; compound index levels only."""
    gross = np.array([r["gross"] for r in rows], dtype=float)
    gross[0] = 1.0
    if not np.isfinite(gross).all() or (gross <= 0).any():
        raise ValueError("Invalid daily microcap gross return")
    return pd.DataFrame({
        "trade_date": [r["effective_date"] for r in rows],
        "series_id": SERIES,
        "close": BASE_POINTS * np.cumprod(gross),
        "daily_return": gross - 1.0,
        "formation_date": [r["formation_date"] for r in rows],
        "effective_date": [r["effective_date"] for r in rows],
        "risk_source": [r["risk_source"] for r in rows],
        "eligible_count": [r["eligible_count"] for r in rows],
        "quoted_count": [r["quoted_count"] for r in rows],
        "unquoted_weight": [(MEMBER_COUNT - r["quoted_count"]) / MEMBER_COUNT for r in rows],
        "members": [r["members"] for r in rows],
    })


@feature_register
class Microcap400DailyEWFeature(Microcap400IndexDailyFeature):
    name = "microcap400_daily_ew"
    materialized_view_name = name
    members_view_name = "microcap400_daily_ew_members"
    description = "自建沪深微盘400指数（日频调样等权，日频收盘）"

    async def compute(self, start_date, end_date):
        cutoff = datetime.strptime(end_date, "%Y%m%d").date()
        db = await asyncpg.connect(self._db_manager.connection_string, command_timeout=300)
        try:
            async with db.transaction(isolation="repeatable_read", readonly=True):
                sessions = [r["trade_date"] for r in await db.fetch(
                    self.expected_keys_sql(BASE_DATE, cutoff) + " ORDER BY cal_date"
                )]
                schedule = daily_schedule(sessions)
                signals = sorted({signal for _, signal in schedule})
                missing = await db.fetch("""
                    SELECT day FROM unnest($1::date[]) AS dates(day)
                    WHERE NOT EXISTS(SELECT FROM rawdata.stock_dailybasic WHERE trade_date=day)
                       OR (day >= $2 AND NOT EXISTS(SELECT FROM rawdata.stock_st WHERE trade_date=day))
                    ORDER BY day
                """, signals, FIRST_ST_SNAPSHOT)
                if missing:
                    raise ValueError(f"Missing formation snapshots: {[str(r['day']) for r in missing]}")

                statement = await db.prepare(DAILY_BASKETS_SQL)
                rows = []
                problems = []
                for offset in range(0, len(schedule), SESSION_BATCH_SIZE):
                    effective, formation = map(list, zip(*schedule[offset:offset + SESSION_BATCH_SIZE]))
                    batch = await statement.fetch(
                        effective, formation, formation[0], formation[-1], FIRST_ST_SNAPSHOT, effective[-1],
                    )
                    for row in batch:
                        if (row["member_count"] != MEMBER_COUNT or row["distinct_members"] != MEMBER_COUNT
                                or row["missing_quoted_caps"] or row["invalid_quotes"] or not row["quoted_count"]):
                            problems.append((
                                str(row["formation_date"]), str(row["effective_date"]), row["distinct_members"],
                                row["missing_quoted_caps"], row["invalid_quotes"], row["quoted_count"],
                            ))
                    rows.extend(batch)
                    if offset == 0 or (offset // SESSION_BATCH_SIZE + 1) % 10 == 0 or len(rows) == len(schedule):
                        self.logger.info("日频微盘400已检查至 %s，累计 %s / %s 个交易日",
                                         effective[-1], len(rows), len(schedule))
                if problems:
                    raise ValueError(
                        "Incomplete microcap sessions (formation, effective, distinct_members, "
                        f"missing_quoted_caps, invalid_quotes, quoted_count): {problems}"
                    )
                return daily_index_frame(rows)
        finally:
            await db.close()
