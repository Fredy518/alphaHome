from pathlib import Path

import asyncpg
import pytest

from alphahome.pit.issuer_income_evidence import EVIDENCE, attribution_sql

pytestmark = [pytest.mark.integration, pytest.mark.requires_db, pytest.mark.asyncio]
MIGRATIONS = Path(__file__).resolve().parents[2] / "scripts/production/migrations"


async def test_replay_preserves_periods_and_exact_issuer_evidence(isolated_database_url):
    db = await asyncpg.connect(isolated_database_url)
    tx = db.transaction()
    await tx.start()
    try:
        await db.execute("""
            CREATE SCHEMA IF NOT EXISTS tinysoft;
            CREATE SCHEMA IF NOT EXISTS pit;
            CREATE TABLE tinysoft.fina_pit_ext (
              ts_code text, trade_date date, finance_source text, metric_name text, report_date date,
              PRIMARY KEY(ts_code,trade_date,finance_source,metric_name));
            INSERT INTO tinysoft.fina_pit_ext VALUES ('ABC','20261031','f','m','20260630')
        """)
        for _ in range(2):
            for name in ("tinysoft_financial_period", "verified_issuer_balance"):
                await db.execute((MIGRATIONS / f"20261217_{name}.sql").read_text(encoding="utf-8"))
        await db.execute("INSERT INTO tinysoft.fina_pit_ext VALUES ('ABC','20261031','f','m','20260930')")
        assert await db.fetchval("SELECT count(*) FROM tinysoft.fina_pit_ext") == 2
        assert await db.fetchval("SELECT count(*) FROM pit.verified_issuer_balance") == 4
        assert await db.fetchval("SELECT tot_assets FROM pit.verified_issuer_balance "
                                 "WHERE ts_code='600190.SH'") * 100 == 1579398369164
        amount, basis = attribution_sql('source', 'default')
        for row in EVIDENCE:
            values = await db.fetch(f"""
                SELECT {amount} AS profit, {basis} AS basis
                FROM (SELECT $1::text ts_code, $2::text::date end_date, $3::text::date ann_date,
                      $3::text::date + i f_ann_date, $4::bigint n_income_attr_p
                      FROM generate_series(0,1) AS i) source ORDER BY f_ann_date
            """, row.code, row.period, row.disclosed, row.vendor)
            assert list(map(tuple, values)) == [(row.ordinary, "issuer_ordinary_profit_v1"),
                                                (row.vendor, "default")]
    finally:
        await tx.rollback()
        await db.close()
