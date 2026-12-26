"""Read-only live-contract smoke test for the FTTM pipeline."""

from __future__ import annotations

import pandas as pd
import pytest

from alphahome.pit.calculators.industry_fttm_calculator import IndustryFTTMCalculator
from alphahome.pit.calculators.index_fttm_calculator import IndexFTTMCalculator
from alphahome.pit.calculators.stock_fttm_calculator import StockFTTMCalculator
from alphahome.pit.context import PITContext
from alphahome.pit.pit_index_fttm_manager import (
    IMPORTANT_INDEX_SPECS,
    PITIndexFTTMManager,
    configured_universe_count,
)


pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


def test_live_alphadb_sample_obeys_stock_and_industry_pit_contracts(isolated_database_url):
    context = PITContext(database_url=isolated_database_url)

    with context:
        if not context.db_manager.fetch_val_sync("SELECT to_regclass('pit.pit_industry_classification')"):
            pytest.skip("Isolated database has no imported FTTM sample")
        date_frame = context.query_dataframe(
            """
            SELECT MAX(obs_date)::date AS obs_date
            FROM pit.pit_industry_classification
            WHERE data_source = 'sw'
              AND industry_code1 IS NOT NULL
              AND industry_code2 IS NOT NULL
            """
        )
        if date_frame.empty or pd.isna(date_frame.iloc[0]["obs_date"]):
            pytest.skip("No SW PIT classification snapshot")
        obs_date = pd.Timestamp(date_frame.iloc[0]["obs_date"]).normalize()
        window_start = obs_date - pd.DateOffset(months=6)

        code_frame = context.query_dataframe(
            """
            SELECT r.ts_code, COUNT(*)::bigint AS report_rows
            FROM rawdata.stock_report_rc r
            JOIN pit.pit_industry_classification c
              ON c.ts_code = r.ts_code
             AND c.obs_date = %s
             AND c.data_source = 'sw'
             AND c.industry_code1 IS NOT NULL
             AND c.industry_code2 IS NOT NULL
            WHERE r.report_date > %s
              AND r.report_date <= %s
              AND r.quarter ~ '^[0-9]{4}Q4$'
            GROUP BY r.ts_code
            ORDER BY report_rows DESC, r.ts_code
            LIMIT 20
            """,
            (obs_date.date(), window_start.date(), obs_date.date()),
        )
        if code_frame.empty:
            pytest.skip("No live research-report sample in current PIT window")
        codes = code_frame["ts_code"].tolist()

        forecasts = context.query_dataframe(
            """
            SELECT r.ts_code, r.org_name, r.author_name, r.report_date,
                   r.quarter, r.np, r.eps, d.total_share,
                   r.ann_date, r.end_date, r.report_title, r.report_type,
                   r.classify, r.create_time, r.update_time
            FROM rawdata.stock_report_rc r
            LEFT JOIN rawdata.stock_dailybasic d
              ON d.ts_code = r.ts_code
             AND d.trade_date = r.report_date
            WHERE r.ts_code = ANY(%s)
              AND r.report_date >= %s
              AND r.report_date <= %s
            """,
            (codes, window_start.date(), obs_date.date()),
        )
        stock_result = StockFTTMCalculator().calculate(forecasts, [obs_date])
        assert not stock_result.empty
        assert not stock_result.duplicated(["ts_code", "org_name", "obs_date"]).any()
        assert stock_result["selected_report_date"].le(obs_date).all()
        assert stock_result["selected_report_date"].gt(window_start).all()
        assert stock_result["fy1_weight"].add(stock_result["fy2_weight"]).eq(1).all()
        assert stock_result["fttm_np"].notna().all()

        classifications = context.query_dataframe(
            """
            SELECT ts_code, obs_date, data_source,
                   industry_code1, industry_level1,
                   industry_code2, industry_level2
            FROM pit.pit_industry_classification
            WHERE obs_date = %s
              AND data_source = 'sw'
              AND ts_code = ANY(%s)
            """,
            (obs_date.date(), codes),
        )
        basics = context.query_dataframe(
            """
            SELECT ts_code, list_date, delist_date, exchange, curr_type
            FROM rawdata.stock_basic
            WHERE ts_code = ANY(%s)
            """,
            (codes,),
        )
        weights = context.query_dataframe(
            """
            WITH weight_date AS (
                SELECT MAX(trade_date)::date AS trade_date
                FROM rawdata.stock_dailybasic
                WHERE trade_date <= %s
                  AND trade_date >= %s - INTERVAL '31 days'
            )
            SELECT %s::date AS obs_date, d.ts_code,
                   w.trade_date AS weight_trade_date, d.total_mv
            FROM weight_date w
            JOIN rawdata.stock_dailybasic d ON d.trade_date = w.trade_date
            WHERE d.ts_code = ANY(%s)
            """,
            (obs_date.date(), obs_date.date(), obs_date.date(), codes),
        )
        industry_result = IndustryFTTMCalculator().calculate(
            classifications,
            basics,
            weights,
            stock_result,
            obs_dates=[obs_date],
        )
        assert not industry_result.empty
        assert set(industry_result["industry_level"]) == {"L1", "L2"}
        assert not industry_result.duplicated(
            [
                "obs_date",
                "classification_source",
                "industry_level",
                "industry_code",
                "weight_basis",
            ]
        ).any()
        assert industry_result["weight_trade_date"].dropna().le(obs_date).all()
        assert industry_result["source_max_report_date"].dropna().le(obs_date).all()


def test_live_alphadb_sample_obeys_index_and_all_a_pit_contracts(isolated_database_url):
    context = PITContext(database_url=isolated_database_url)

    with context:
        required = ("pit.pit_stock_fttm_monthly", "rawdata.index_weight",
                    "rawdata.stock_dailybasic", "rawdata.stock_basic")
        for table in required:
            if not context.db_manager.fetch_val_sync("SELECT to_regclass(%s)", (table,)):
                pytest.skip(f"Isolated database has no imported index FTTM source: {table}")
        _verify_index_sample(context)


def _verify_index_sample(context, cutoff=None):
    manager = PITIndexFTTMManager()
    manager.context = context
    latest = manager._latest_available_month(cutoff)
    assert latest is not None, "Index sample has no common complete month"
    previous = manager.previous_month_end(latest)
    months = [previous, latest]
    sources = manager._load_sources(months)
    assert all(not data.empty for data in sources.values())
    manager._validate_dependencies(
        sources["members"], sources["stock_fttm"], months
    )

    result = IndexFTTMCalculator().calculate(
        sources["members"],
        sources["stock_basic"],
        sources["stock_fttm"],
        obs_dates=months,
    )
    latest_rows = result.loc[result["obs_date"].eq(pd.Timestamp(latest))]

    assert len(latest_rows) == configured_universe_count(latest)
    assert latest_rows["universe_code"].nunique() == 1 + len(IMPORTANT_INDEX_SPECS)
    assert set(latest_rows["universe_type"]) == {"index", "all_a"}
    assert not latest_rows.duplicated(
        ["obs_date", "universe_type", "universe_code", "weight_basis"]
    ).any()
    assert latest_rows["weight_trade_date"].dropna().le(pd.Timestamp(latest)).all()
    assert (
        latest_rows["source_max_report_date"]
        .dropna()
        .le(pd.Timestamp(latest))
        .all()
    )
    assert latest_rows["revision_version"].eq("common_stock_org_decomp_v1").all()
    assert (
        latest_rows["revision_comparable_weight_rate"].dropna().between(0, 1).all()
    )
    assert latest_rows["revision_activity_rate"].dropna().between(0, 1).all()
    assert latest_rows["revision_up_stock_rate"].dropna().between(0, 1).all()
    assert latest_rows["revision_up_weight_rate"].dropna().between(0, 1).all()
    assert latest_rows["diffusion_up"].dropna().between(0, 1).all()
    assert (
        latest_rows["matched_org_count"]
        == latest_rows["up_org_count"] + latest_rows["down_or_flat_org_count"]
    ).all()


def test_index_pipeline_two_month_fixture(isolated_database_url):
    """Run the real member queries against a tiny private PostgreSQL fixture."""
    import psycopg2
    from contextlib import closing
    from datetime import date

    with closing(psycopg2.connect(isolated_database_url)) as conn, conn.cursor() as q:
        q.execute("""
            CREATE TEMP TABLE stock_basic AS
              SELECT '600000.SH'::text AS ts_code, DATE '2000-01-01' AS list_date,
                     NULL::date AS delist_date, 'SSE'::text AS exchange, 'CNY'::text AS curr_type;
            CREATE TEMP TABLE stock_dailybasic AS
              SELECT ts_code, d AS trade_date, 100::numeric AS total_mv FROM stock_basic
              CROSS JOIN (VALUES (DATE '2026-10-31'), (DATE '2026-11-30')) AS dates(d);
            CREATE TEMP TABLE index_weight AS
              SELECT unnest(%s::text[]) AS index_code, trade_date, ts_code AS con_code, 100 AS weight
              FROM stock_dailybasic;
            CREATE TEMP TABLE pit_stock_fttm_monthly AS
              SELECT trade_date AS obs_date, ts_code, 'sample' AS org_name, 12 AS fttm_np,
                     %s::text AS formula_version, trade_date AS selected_report_date,
                     2026 AS fy1_year, 2027 AS fy2_year, 10 AS fy1_np_raw,
                     14 AS fy2_np_raw, 0.5 AS fy1_weight, 0.5 AS fy2_weight
              FROM stock_dailybasic;
        """, ([spec.code for spec in IMPORTANT_INDEX_SPECS], StockFTTMCalculator.FORMULA_VERSION))

        class FixtureContext:
            def query_dataframe(self, sql, params=None):
                q.execute(sql.replace("rawdata.", "pg_temp.").replace("pit.", "pg_temp."), params)
                return pd.DataFrame(q.fetchall(), columns=[c.name for c in q.description])

        _verify_index_sample(FixtureContext(), date(2026, 12, 15))
