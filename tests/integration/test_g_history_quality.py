"""Isolated, rollback-only checks of historical G scheduling and quality tiers."""

from datetime import date
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor
import pytest

from alphahome.factors.repository import FactorRepository

pytestmark = [pytest.mark.integration, pytest.mark.requires_db]
DDL = Path(__file__).resolve().parents[2] / "scripts/production/migrations/20261224_g_factor_quality.sql"


def test_g_discovery_and_quality(isolated_database_url):
    db = psycopg2.connect(isolated_database_url)

    class Reader:
        def fetch_sync(self, query, params):
            with db.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query, params)
                return cur.fetchall()

    repo = FactorRepository(Reader())
    target = date(2004, 2, 6)

    def pending():
        return repo.historical_g_recovery_dates(date(2004, 2, 7), 730)

    try:
        with db.cursor() as q:
            q.execute("SAVEPOINT no_g_table")
            q.execute("CREATE SCHEMA IF NOT EXISTS factors")
            q.execute(
                (
                    Path(__file__).resolve().parents[2]
                    / "alphahome/factors/database/create_factor_governance_tables.sql"
                ).read_text(encoding="utf-8")
            )
            q.execute(
                "CREATE TABLE factors.p_factor (ts_code varchar(20), calc_date date)"
            )
            assert repo.historical_g_recovery_dates(date(2004, 2, 7), 730) == []
            from alphahome.factors.coordinator import FactorCoordinator

            class PlanDB:
                def _get_sync_connection(self):
                    return db

                def fetch_sync(self, query, params=None):
                    with db.cursor(cursor_factory=RealDictCursor) as cur:
                        cur.execute(query, params)
                        return cur.fetchall()

                def fetch_val_sync(self, query, params=None):
                    with db.cursor() as cur:
                        cur.execute(query, params)
                        row = cur.fetchone()
                        return row[0] if row else None

            plan = FactorCoordinator(PlanDB()).plan(
                ["factor_g"], mode="smart", expand_dependencies=False
            )
            assert plan.status == "migration_required"
            assert "factors.g_factor" in plan.message
            q.execute("ROLLBACK TO SAVEPOINT no_g_table")

            q.execute("""
                CREATE SCHEMA IF NOT EXISTS factors;
                CREATE TABLE factors.factor_run_date (
                    task_name text, calc_date date, is_current boolean, status text,
                    output_count bigint, created_at timestamptz DEFAULT now(),
                    PRIMARY KEY(task_name,calc_date)
                );
                CREATE TABLE factors.g_factor (
                    calc_date date, rank_es numeric, rank_em numeric, rank_rm numeric, rank_pm numeric
                );
                INSERT INTO factors.factor_run_date(task_name,calc_date,is_current,status,output_count)
                SELECT 'factor_p', DATE '2004-02-06' - 7*i, true, 'success', 100 FROM generate_series(0,106) i;
                INSERT INTO factors.factor_run_date VALUES
                    ('factor_g','2004-02-06',true,'blocked_p_history_gap',0,now());
            """)
            q.execute(DDL.read_text(encoding="utf-8"))
            assert pending() == [target]
            assert not repo.historical_g_recovery_dates(target, 730)
            q.execute("UPDATE factors.factor_run_date SET is_current=false WHERE calc_date='2002-02-08'")
            assert not pending()
            q.execute("""UPDATE factors.factor_run_date SET is_current=true, status='expected_no_data',
                         output_count=0 WHERE calc_date <= '2002-02-08'""")
            assert pending() == [target]
            q.execute("""UPDATE factors.factor_run_date SET status='success', output_count=100
                         WHERE task_name='factor_g'""")
            assert pending() == [target]  # Receipt exists, but its data is missing.
            q.execute("""INSERT INTO factors.g_factor
                         SELECT '2004-02-06', 1, 2, 3, 4 FROM generate_series(1,100)""")
            assert not pending()

            def quality():
                q.execute("""SELECT history_tier,component_tier,valid_component_count
                             FROM factors.g_factor_quality LIMIT 1""")
                return q.fetchone()

            assert quality() == ("warmup", "complete", 4)
            q.execute("""UPDATE factors.factor_run_date SET output_count=100,status='success'
                         WHERE calc_date='2002-02-08'""")
            assert quality() == ("standard", "complete", 4)
            q.execute("UPDATE factors.factor_run_date SET output_count=10 WHERE calc_date='2002-02-08'")
            q.execute("UPDATE factors.g_factor SET rank_es=NULL, rank_em=NULL")
            assert quality() == ("limited_history", "partial", 2)
            q.execute("UPDATE factors.factor_run_date SET output_count=10 WHERE calc_date='2004-02-06'")
            q.execute("UPDATE factors.g_factor SET rank_rm=NULL, rank_pm=NULL")
            assert quality() == ("thin_cross_section", "no_components", 0)
            q.execute("DELETE FROM factors.g_factor")
            q.execute("""INSERT INTO factors.g_factor(calc_date)
                         SELECT '2004-02-06' FROM generate_series(1,10)""")
            assert not pending()
            q.execute("""UPDATE factors.factor_run_date SET created_at=now()+interval '1 hour'
                         WHERE calc_date='2002-02-08'""")
            assert pending() == [target]
            assert quality()[0] == "unverified"
            q.execute("UPDATE factors.factor_run_date SET status='error' WHERE calc_date='2002-02-08'")
            assert not pending()
    finally:
        db.rollback()
        db.close()
