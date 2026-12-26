"""Regression cases for dated inputs, installed SQL and reversible upgrades."""

from datetime import date

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
import pytest

from alphahome.features.recipes.mv.fund.fund_holdings_quarterly import (
    FundHoldingsQuarterlyMV,
)
from alphahome.features.recipes.mv.derivatives.futures_features_daily import (
    FuturesFeaturesDailyMV,
)
from alphahome.features.recipes.mv.index.index_features_daily import (
    IndexFeaturesDailyMV,
)
from alphahome.features.recipes.mv.macro.macro_liquidity_monthly import (
    MacroLiquidityMonthlyMV,
)
from alphahome.features.recipes.mv.macro.macro_rate_daily import MacroRateDailyMV
from alphahome.features.recipes.mv.market.etf_flow_daily import ETFFlowDailyMV
from alphahome.features.recipes.mv.stock.stock_analyst_coverage import (
    StockAnalystCoverageMV,
)
from alphahome.providers.data_access import AlphaDataTool
from scripts.curation import extend_exchange_fund_sources as ext
from scripts.database.migrate_reviewed_features import (
    plan_view,
    lock_pipeline,
    plan_hash,
)

pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


@pytest.fixture
def db(isolated_database_url):
    conn = psycopg2.connect(isolated_database_url)
    try:
        with conn.cursor() as q:
            q.execute("""CREATE SCHEMA IF NOT EXISTS rawdata; CREATE SCHEMA IF NOT EXISTS features;
                         CREATE SCHEMA IF NOT EXISTS akshare; CREATE SCHEMA IF NOT EXISTS tushare""")
            yield conn, q
    finally:
        conn.rollback()
        conn.close()


def tool_for(conn):
    class Database:
        def fetch_sync(self, sql, params=None):
            with conn.cursor(cursor_factory=RealDictCursor) as q:
                q.execute(sql, params)
                return q.fetchall()

    return AlphaDataTool(Database())


def install(q, recipe):
    q.execute(recipe.get_create_sql())
    q.execute(f"REFRESH MATERIALIZED VIEW {recipe.full_name}")


def upgrade(conn, q, recipe):
    # A stale definition must be explicitly replaced even when refresh would work.
    q.execute(f"CREATE MATERIALIZED VIEW {recipe.full_name} AS SELECT 1 AS obsolete")
    lock_pipeline(conn)
    change = plan_view(conn, recipe)
    assert change.action == "replace"
    assert plan_hash([change]) == plan_hash([plan_view(conn, recipe)])
    q.execute(change.forward)
    assert plan_view(conn, recipe).action == "current"


def test_holdings_unchanged_when_later_announcement_arrives(db):
    conn, q = db
    q.execute("""CREATE TABLE rawdata.fund_portfolio(ts_code text,ann_date date,end_date date,symbol text,
        mkv numeric,amount numeric,stk_mkv_ratio numeric,update_time timestamp);
        INSERT INTO rawdata.fund_portfolio VALUES ('F1','2025-04-15','2025-03-31','000001.SZ',123,100,1,'2025-04-15')""")
    install(q, FundHoldingsQuarterlyMV())

    def asof(cutoff):
        return tool_for(conn).get_feature_data(
            "fund_holdings_quarterly", cutoff, ["000001.SZ"]
        )

    initial = asof("2025-05-01")
    assert len(initial) == 1 and str(initial.iloc[0].query_end_date).startswith(
        "2099-12-31"
    )
    q.execute("""INSERT INTO rawdata.fund_portfolio VALUES
        ('F1','2025-07-17','2025-06-30','000001.SZ',456,100,1,'2025-07-17');
        REFRESH MATERIALIZED VIEW features.mv_fund_holdings_quarterly""")
    pd.testing.assert_frame_equal(asof("2025-05-01"), initial)
    pd.testing.assert_frame_equal(asof("2025-07-17"), initial)
    assert len(asof("2025-07-18")) == 2


def test_calendar_and_monthly_weights_respect_exchange_and_index_snapshot(db):
    conn, q = db
    q.execute("""CREATE TABLE rawdata.others_calendar(exchange text,cal_date date,is_open integer,pretrade_date date);
    INSERT INTO rawdata.others_calendar VALUES ('SSE','2026-01-30',1,'2026-01-29'),
        ('SSE','2026-01-31',0,'2026-01-30'),('OTHER','2026-01-31',1,'2026-01-29');
    CREATE TABLE tushare.index_weight(index_code text,con_code text,trade_date date,weight numeric);
    INSERT INTO tushare.index_weight VALUES ('000300.SH','X','2026-01-30',99),
        ('000300.SH','X','2026-02-05',60),('000300.SH','Y','2026-02-27',100),
        ('000300.SH','X','2026-03-31',55),('000300.SH','Y','2026-03-31',45)""")
    tool = tool_for(conn)
    dates = tool.get_trade_dates("2026-01-30", "2026-01-31")
    assert (
        dates.is_open.tolist() == [1, 0]
        and dates.pretrade_date.iloc[-1] == dates.cal_date.iloc[0]
    )

    def weights(end, members):
        return tool.get_index_weights(
            "000300.SH", "2026-01-01", end, symbols=members, monthly=True
        )

    result = weights("2026-03-31", ["X"])
    assert result.con_code.tolist() == ["X", "X"] and result.weight.tolist() == [99, 55]
    assert weights("2026-02-14", ["X"]).weight.tolist() == [99, 60]
    assert weights("2026-03-31", []).empty


def test_etf_missing_row_then_whole_session_absent_and_delisting(db):
    conn, q = db
    q.execute("""CREATE TABLE tushare.fund_basic(ts_code text primary key,status text,due_date date,delist_date date);
    CREATE TABLE tushare.others_calendar(exchange text,cal_date date,is_open integer);
    CREATE TABLE tushare.fund_etf_basic(ts_code text,index_code text,name text,list_date date,found_date date);
    CREATE TABLE tushare.fund_share(ts_code text,trade_date date,fd_share numeric);
    CREATE TABLE tushare.fund_nav(ts_code text,nav_date date,ann_date date,unit_nav numeric);
    INSERT INTO tushare.fund_etf_basic SELECT code,'000300.SH',code,'2024-02-01','2024-01-01'
        FROM (VALUES ('510001.SH'),('159002.SZ'),('510001.OF'),('160001.SZ'),('501111.SH')) t(code);
    INSERT INTO tushare.fund_basic VALUES ('159002.SZ','D','2026-01-30','2026-02-02');
    INSERT INTO tushare.others_calendar SELECT 'SSE', d, 1
        FROM generate_series('2026-01-26'::date,'2026-02-04'::date,'1 day') d WHERE extract(isodow from d)<6;
    INSERT INTO tushare.others_calendar VALUES ('SSE','2026-01-31',0);
    INSERT INTO tushare.fund_share VALUES ('510001.SH','2026-01-31',12345),
        ('160001.SZ','2026-01-29',100),('510001.OF','2026-01-29',100),('501111.SH','2026-01-29',100);
    INSERT INTO tushare.fund_nav VALUES ('510001.SH','2026-01-23','2026-01-26',1),('159002.SZ','2026-01-23','2026-01-26',1);
    INSERT INTO tushare.fund_share VALUES ('510001.SH','2026-01-26',10000),('159002.SZ','2026-01-26',10000),
        ('510001.SH','2026-01-27',10000),('159002.SZ','2026-01-27',10000),('510001.SH','2026-01-28',10000),
        ('159002.SZ','2026-01-28',10000),('510001.SH','2026-01-29',10000),('510001.SH','2026-01-30',10000),
        ('159002.SZ','2026-01-30',20000),('510001.SH','2026-02-03',15000),('510001.SH','2026-02-04',15000)""")
    upgrade(conn, q, ETFFlowDailyMV())
    q.execute("""SELECT etf_count,expected_etf_count,missing_etf_count,gap_etf_count,total_net_flow,
        net_flow_5d,interval_share_changes FROM features.mv_etf_flow_daily ORDER BY trade_date""")
    rows = q.fetchall()
    assert len(rows) == 8
    assert rows[6][-1]["510001.SH"]["from"] == "2026-01-30"
    assert rows[2][:5] == (2, 2, 0, 0, 0)
    assert rows[3][:6] == (1, 2, 1, 0, None, None)
    assert rows[4][:6] == (2, 2, 0, 1, None, None)
    assert rows[4][-1] == {
        "159002.SZ": {"from": "2026-01-28", "to": "2026-01-30", "change_10k_shares": 10000}
    }
    assert rows[5][:5] == (0, 1, 1, 0, None)
    assert rows[6][:5] == (1, 1, 0, 1, None)
    assert rows[7][:6] == (1, 1, 0, 0, 0, None)


def test_analyst_events_are_unique_and_eps_has_one_horizon(db):
    conn, q = db
    q.execute("""CREATE TABLE rawdata.stock_report_rc(ts_code text,report_date date,org_name text,
        author_name text,report_title text,quarter text,classify text,rating text,tp numeric,eps numeric);
    INSERT INTO rawdata.stock_report_rc SELECT 'X',CURRENT_DATE-1,'A','B',title,
        to_char(CURRENT_DATE,'YYYY')::int+horizon||'Q4','公司研究',rating,10,eps
        FROM (VALUES ('R1',0,'买入',1),('R1',1,'买入',9),('R2',0,'中性',3)) v(title,horizon,rating,eps);
    INSERT INTO rawdata.stock_report_rc VALUES ('X',CURRENT_DATE+1,'A','B','R3',NULL,NULL,'买入',NULL,NULL)""")
    upgrade(conn, q, StockAnalystCoverageMV())
    q.execute("""SELECT report_count_90d,buy_count,positive_rating_pct,eps_consensus,
        eps_forecast_year=extract(year FROM CURRENT_DATE) FROM features.mv_stock_analyst_coverage""")
    assert q.fetchone() == (2, 1, 50, 2, True)


def test_macro_missing_month_never_shifts_base(db):
    conn, q = db
    q.execute("""CREATE TABLE rawdata.macro_sf_month(month text,month_end_date date,inc_month numeric,inc_cumval numeric,stk_endval numeric);
    CREATE TABLE rawdata.macro_cn_m(month text,month_end_date date,m0 numeric,m1 numeric,m2 numeric,m0_yoy numeric,m1_yoy numeric,m2_yoy numeric);
    INSERT INTO rawdata.macro_sf_month(month,month_end_date,inc_month,stk_endval)
    SELECT to_char(m,'YYYYMM'),(m+interval '1 month -1 day')::date,1,
           CASE WHEN m='2025-01-01' THEN 100 WHEN m='2025-02-01' THEN 150 ELSE 200 END
    FROM generate_series('2025-01-01'::date,'2026-06-01'::date,interval '1 month') m WHERE m<>'2025-06-01'""")
    upgrade(conn, q, MacroLiquidityMonthlyMV())
    q.execute("""SELECT sf_stock_yoy::float,sf_pulse FROM features.mv_macro_liquidity_monthly
        WHERE month IN ('202602','202606') ORDER BY month""")
    assert q.fetchall() == [(pytest.approx(100 / 3), None), (None, None)]


def test_macro_rate_upgrade_ranks_only_observed_rates_against_prior_quotes(db):
    conn, q = db
    # Equal quotes through day 1260 make each exact warm-up boundary observable.
    # The next three dates have CN only, US only, and no 10y quote on either side.
    q.execute("""
        CREATE TABLE akshare.macro_bond_rate(date date, country text, term text, yield numeric);
        INSERT INTO akshare.macro_bond_rate
        SELECT DATE '2020-01-01' + d, country, '10y', rate
        FROM generate_series(0, 1260) AS d
        CROSS JOIN (VALUES ('CN', 3), ('US', 4)) AS rates(country, rate);
        INSERT INTO akshare.macro_bond_rate
        SELECT DATE '2020-01-01' + d, country, term, rate
        FROM (VALUES (1261, 'CN', '10y', 3), (1262, 'US', '10y', 4),
                     (1263, 'CN', '2y', 1),
                     (1264, 'CN', '10y', 0), (1264, 'US', '10y', 2),
                     (1265, 'CN', '10y', 0), (1265, 'US', '10y', 2),
                     (1266, 'CN', '10y', 3), (1266, 'US', '10y', 3))
        AS quotes(d, country, term, rate)
    """)
    upgrade(conn, q, MacroRateDailyMV())

    with conn.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute("SELECT * FROM features.mv_macro_rate_daily ORDER BY trade_date")
        rows = cursor.fetchall()
    assert len(rows) == 1267
    for field, windows, missing_days in (
        ("cn_10y", (1, 3, 5), (1262, 1263)),
        ("us_10y", (1, 3, 5), (1261, 1263)),
        ("cnus_spread_10y", (1, 3), (1261, 1262, 1263)),
    ):
        for years in windows:
            n = 252 * years
            column = f"{field}_pctl_{years}y"
            assert rows[n - 1][column] is None, column
            assert rows[n][column] == 1, column
            for day in (1261, 1262, 1263):
                assert rows[day][column] == (None if day in missing_days else 1), column
            # A new low is a real zero. Only the second tied low has a prior match.
            assert rows[1264][column] == 0, column
            assert rows[1265][column] == pytest.approx(1 / n), column
    assert rows[1264]["cn_10y"] == 0
    assert rows[1266]["cnus_spread_10y"] == 0
    assert rows[1266]["cnus_spread_10y_pctl_1y"] == 1
    assert rows[1266]["cnus_spread_10y_pctl_3y"] == 1


def test_missing_yield_differs_from_zero_and_quotes_cannot_look_ahead(db):
    conn, q = db
    q.execute("""CREATE TABLE tushare.index_dailybasic(ts_code text,trade_date date,pe_ttm numeric,pb numeric);
    CREATE TABLE tushare.index_factor_pro(ts_code text,trade_date date,close numeric);
    CREATE TABLE akshare.macro_bond_rate(country text,term text,date date,yield numeric);
    INSERT INTO tushare.index_dailybasic VALUES ('000300.SH','2026-01-29',20,2),('000300.SH','2026-01-30',20,2);
    INSERT INTO akshare.macro_bond_rate VALUES ('CN','10y','2026-01-30',0)""")
    upgrade(conn, q, IndexFeaturesDailyMV())
    q.execute(
        "SELECT cn_10y_date,cn_10y_yield,erp::float FROM features.mv_index_features_daily ORDER BY trade_date"
    )
    assert q.fetchall() == [(None, None, None), (date(2026, 1, 30), 0, 0.05)]


def test_top20_uses_brokers_across_contracts(db):
    conn, q = db
    q.execute("""CREATE TABLE tushare.future_daily(ts_code text,trade_date date,oi numeric,close numeric);
    CREATE TABLE tushare.future_holding(trade_date date,symbol text,broker text,exchange text,
        long_hld bigint,short_hld bigint,long_chg bigint,short_chg bigint);
    CREATE TABLE rawdata.index_factor_pro(ts_code text,trade_date date,close numeric);
    INSERT INTO tushare.future_holding(trade_date,symbol,broker,exchange,long_hld,short_hld)
    SELECT DATE '2026-01-30','IF2602','B'||i,'CFFEX',100+i,0 FROM generate_series(1,19) i
    UNION ALL SELECT '2026-01-30','IF2603','B19','CFFEX',320,0
    UNION ALL SELECT '2026-01-30','IF2603','B20','CFFEX',100,0""")
    upgrade(conn, q, FuturesFeaturesDailyMV())
    q.execute(
        "SELECT if_member_net_long,if_top20_net_long FROM features.mv_futures_features_daily"
    )
    assert q.fetchone() == (2510, 2510)


def test_fund_upgrade_matches_fresh_install_and_restores_legacy_consumers(db):
    from alphahome.curation import etf_candidate_confirmation as confirmation
    from alphahome.curation import etf_candidate_master as master

    conn, q = db
    q.execute("""CREATE TABLE rawdata.fund_basic(ts_code text,name text,list_date date,found_date date,
        delist_date date,market text,status text,m_fee numeric,c_fee numeric,update_time timestamp,
        benchmark text,invest_type text,fund_type text);
    CREATE TABLE rawdata.fund_daily(ts_code text,trade_date date,close numeric,amount numeric);
    CREATE TABLE rawdata.fund_nav(ts_code text,nav_date date,ann_date date,unit_nav numeric,net_asset numeric,
        total_netasset numeric,update_time timestamp);
    CREATE TABLE rawdata.fund_share(ts_code text,trade_date date,fd_share numeric,update_time timestamp);
    CREATE TABLE rawdata.fund_etf_basic(ts_code text,index_code text,name text,market text,etf_type text,
        m_fee numeric,status text,found_date date,list_date date,update_time timestamp,benchmark text);
    CREATE TABLE rawdata.others_calendar(exchange text,cal_date date,is_open integer,pretrade_date date);
    CREATE TABLE rawdata.fund_overview_em(fund_code text,net_asset_size_text text,snapshot_date date);
    INSERT INTO rawdata.others_calendar SELECT 'SSE',d,1,NULL
        FROM generate_series('2026-01-05'::date,'2026-01-30'::date,'1 day') d WHERE extract(isodow from d)<6;
    INSERT INTO rawdata.fund_basic(ts_code,name,list_date,found_date,market,status,m_fee,c_fee) SELECT
        code,code,'2024-02-01','2024-01-01','E','L',0.50,fee FROM
        (VALUES ('510001.SH',NULL),('510002.SH',0),('160001.SZ',0.10)) t(code,fee);
    INSERT INTO rawdata.fund_etf_basic(ts_code,index_code,name,m_fee,status,found_date,list_date)
        SELECT ts_code,'000300.SH',name,m_fee,status,found_date,list_date FROM rawdata.fund_basic WHERE ts_code LIKE '51%';
    INSERT INTO rawdata.fund_daily SELECT ts_code,cal_date,1,100000 FROM rawdata.fund_basic
        CROSS JOIN rawdata.others_calendar WHERE cal_date<>'2026-01-29';
    INSERT INTO rawdata.fund_nav SELECT ts_code,'2026-01-28','2026-01-29',1,100000000,100000000,now() FROM rawdata.fund_basic;
    INSERT INTO rawdata.fund_nav SELECT ts_code,'2026-01-30','2026-02-02',2,500000000,500000000,now() FROM rawdata.fund_basic;
    INSERT INTO rawdata.fund_share SELECT ts_code,'2026-01-30',10000,now() FROM rawdata.fund_basic""")
    q.execute(master.SCHEMA_SQL)
    q.execute(confirmation.MIGRATION_SQL)
    q.execute(confirmation.PIT_SCHEMA_SQL)
    q.execute(
        (ext.ROOT / "scripts/database/fund_candidate_daily_quote.sql").read_text(
            encoding="utf-8"
        )
    )
    q.execute("""INSERT INTO wind.fund_no_trade_daily SELECT ts_code,'2026-01-29','交易',1,1,0,0,now(),repeat('a',64)
                 FROM rawdata.fund_basic; SAVEPOINT fresh""")

    def facts():
        q.execute("""SELECT fund_code,product_type,amount_20d_days,_source_table LIKE '%wind.fund_no_trade_daily%',
        nav_ann_date,aum_100m,total_fee_pct,core_facts_complete FROM features.exchange_fund_product_facts_current ORDER BY fund_code""")
        return q.fetchall()

    changes, sql, _ = ext.plan_extension(conn)
    assert [c.action for c in changes] == ["create", "create"]
    q.execute(sql)
    fresh = facts()
    assert len(fresh) == 3 and [row[1] for row in fresh] == ["LOF", "ETF", "ETF"]
    assert all(row[2:6] == (20, True, date(2026, 1, 29), 1) for row in fresh)
    assert fresh[1][-2:] == (None, False) and fresh[2][-2:] == (0.5, True)
    q.execute("ROLLBACK TO SAVEPOINT fresh")
    for cls in (ext.ETFProductFactsCurrentMV, ext.LOFProductFactsCurrentMV):
        recipe = cls()
        ddl = recipe.get_create_sql().replace(
            "rawdata.fund_candidate_daily_quote",
            "(SELECT *, 'tushare'::text AS source FROM rawdata.fund_daily) AS legacy",
        )
        q.execute(ddl.replace("AS legacy d", "AS d"))
        for idx in recipe.get_post_create_sqls():
            q.execute(idx)
        q.execute(f"REFRESH MATERIALIZED VIEW {recipe.full_name}")
    q.execute(ext.UNIFIED_FACTS_SQL + ext.ENRICHED_VIEW_SQL + ext.USABLE_SCHEMA)
    q.execute("""CREATE VIEW features.consumer AS SELECT fund_code,amount_20d_days FROM features.exchange_fund_product_facts_current;
        GRANT SELECT ON features.mv_etf_product_facts_current TO PUBLIC;
        CREATE INDEX fact_custom ON features.mv_etf_product_facts_current(fund_name);
        COMMENT ON MATERIALIZED VIEW features.mv_etf_product_facts_current IS '存量视图'""")
    legacy = facts()
    assert all(row[2:4] == (19, False) for row in legacy)
    changes, sql, payload = ext.plan_extension(conn)
    assert [c.action for c in changes] == ["replace", "replace"]
    assert payload == ext.plan_extension(conn)[2]
    q.execute(sql)
    assert facts() == fresh
    changes2, sql2, _ = ext.plan_extension(conn)
    assert [c.action for c in changes2] == ["current", "current"]
    q.execute(sql2)
    assert facts() == fresh

    def check_metadata(days):
        q.execute("""SELECT min(amount_20d_days),to_regclass('features.fact_custom') IS NOT NULL,
            obj_description('features.mv_etf_product_facts_current'::regclass,'pg_class'),
            EXISTS(SELECT 1 FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) a
                WHERE c.oid='features.mv_etf_product_facts_current'::regclass
                AND a.grantee=0 AND a.privilege_type='SELECT') FROM features.consumer""")
        assert q.fetchone() == (days, True, "存量视图", True)

    check_metadata(20)
    for change in reversed(changes):
        q.execute(change.restore)
    assert facts() == legacy
    check_metadata(19)
