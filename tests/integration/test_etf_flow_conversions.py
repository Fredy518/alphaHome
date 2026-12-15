from datetime import date, timedelta
from decimal import Decimal

import psycopg2
import pytest

from alphahome.features.recipes.mv.market.etf_flow_daily import ETFFlowDailyMV
from alphahome.features.storage.definition_drift import definition_drift
from scripts.database.migrate_etf_flow_conversions import migrate


pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


@pytest.mark.parametrize(
    "code,index,day,closing,vendor",
    [
        ("510680.SH", "000016.SH", date(2015, 12, 15), Decimal("372.47"), 400),
        ("159908.SZ", "399006.SZ", date(2018, 12, 10), Decimal("3422.90"), 3423),
    ],
)
def test_conversion_survives_upgrade_and_regular_refresh(
    isolated_database_url, code, index, day, closing, vendor
):
    conn = psycopg2.connect(isolated_database_url)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS tushare; CREATE SCHEMA IF NOT EXISTS features")
            cur.execute("""
                CREATE TABLE tushare.fund_basic(ts_code text PRIMARY KEY, status text, due_date date, delist_date date);
                CREATE TABLE tushare.others_calendar(exchange text, cal_date date, is_open integer)
            """)
            cur.execute(
                "CREATE TABLE tushare.fund_etf_basic(ts_code text PRIMARY KEY,index_code text,name text,list_date date,found_date date)"
            )
            cur.execute(
                "CREATE TABLE tushare.fund_nav(ts_code text,nav_date date,ann_date date,unit_nav numeric)"
            )
            cur.execute(
                "CREATE TABLE tushare.fund_share(ts_code text,trade_date date,fd_share numeric)"
            )
            cur.execute(
                "INSERT INTO tushare.fund_etf_basic VALUES (%s,%s,'ETF',%s,%s),('510999.SH',%s,'510999.SH',%s,%s)",
                (code, index, day, day, index, day - timedelta(days=30), day - timedelta(days=30)),
            )
            cur.executemany(
                "INSERT INTO tushare.fund_nav VALUES (%s,%s,%s,2)",
                [
                    (stock, day - timedelta(days=40), day - timedelta(days=40))
                    for stock in (code, "510999.SH")
                ],
            )
            cur.execute(
                "INSERT INTO tushare.fund_share VALUES (%s,%s,%s),(%s,%s,%s),(%s,%s,%s)",
                (
                    code,
                    day - timedelta(days=1),
                    8000,
                    code,
                    day,
                    vendor,
                    code,
                    day + timedelta(days=1),
                    vendor + 10,
                ),
            )
            cur.executemany(
                "INSERT INTO tushare.fund_share VALUES ('510999.SH',%s,%s)",
                [(day + timedelta(days=i), 100 + i) for i in range(-25, 2)],
            )
            cur.execute(
                "CREATE MATERIALIZED VIEW features.mv_etf_flow_daily AS SELECT current_date AS trade_date"
            )
            cur.execute(
                "CREATE UNIQUE INDEX original_date_idx ON features.mv_etf_flow_daily(trade_date)"
            )
            assert migrate(conn, check=True) == "migration_required"
            cur.execute("SELECT pg_get_viewdef('features.mv_etf_flow_daily'::regclass)")
            assert definition_drift(ETFFlowDailyMV(), cur.fetchone()[0], None)
            cur.execute(
                "CREATE TEMP VIEW flow_consumer AS SELECT * FROM features.mv_etf_flow_daily"
            )
            cur.execute("SAVEPOINT before_upgrade")
            with pytest.raises(psycopg2.errors.DependentObjectsStillExist):
                migrate(conn)
            cur.execute("ROLLBACK TO SAVEPOINT before_upgrade")
            cur.execute("SELECT trade_date FROM flow_consumer")
            assert cur.fetchone() is not None
            cur.execute("DROP VIEW flow_consumer")
            assert migrate(conn) == "migrated"
            cur.execute("SELECT pg_get_viewdef('features.mv_etf_flow_daily'::regclass)")
            assert definition_drift(ETFFlowDailyMV(), cur.fetchone()[0], None) is None
            cur.execute("SELECT 'features.mv_etf_flow_daily'::regclass::oid")
            oid = cur.fetchone()[0]
            assert migrate(conn) == migrate(conn, check=True) == "current"
            cur.execute(
                "SELECT 'features.mv_etf_flow_daily'::regclass::oid, to_regclass('features.original_date_idx')"
            )
            assert cur.fetchone() == (oid, "features.original_date_idx")
            cur.execute("REFRESH MATERIALIZED VIEW features.mv_etf_flow_daily")
            cur.execute(
                """SELECT etf_count,total_aum,total_net_flow,net_flow_5d,net_flow_20d
                           FROM features.mv_etf_flow_daily WHERE trade_date=%s""",
                (day,),
            )
            assert cur.fetchone() == (
                2,
                (closing + 100) * 2 / 10000,
                Decimal(".0002"),
                Decimal(".001"),
                Decimal(".004"),
            )
            cur.execute(
                "SELECT total_net_flow FROM features.mv_etf_flow_daily WHERE trade_date=%s",
                (day + timedelta(days=1),),
            )
            assert cur.fetchone()[0] == Decimal(".0022")
            # Same product and dates, different mandate: the unknown opening stays unknown.
            cur.execute(
                "UPDATE tushare.fund_etf_basic SET index_code='000300.SH' WHERE ts_code=%s", (code,)
            )
            cur.execute("REFRESH MATERIALIZED VIEW features.mv_etf_flow_daily")
            cur.execute(
                "SELECT total_net_flow,net_flow_5d,net_flow_20d FROM features.mv_etf_flow_daily WHERE trade_date=%s",
                (day,),
            )
            assert cur.fetchone() == (None, None, None)
    finally:
        conn.rollback()
        conn.close()
