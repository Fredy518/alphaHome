"""Run the checked-in production migration SQL against disposable PostgreSQL."""

from contextlib import closing
from datetime import date
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import psycopg2
from psycopg2 import sql
import pytest

from alphahome.common.run_models import target_fingerprint
from scripts.production import migrate_database as migrate
from scripts.database.alphadb_nas_parallel_rebuild import replace_database_in_url
from test_nas_security_isolated import temporary_pg


ROOT = Path(__file__).resolve().parents[2]
BASELINE = ["wind_monthly_history", "wind_p0_dictionary"]
pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1",
    reason="opt-in PostgreSQL migration rehearsal",
)


@pytest.fixture(scope="module")
def cluster():
    with pytest.MonkeyPatch.context() as monkeypatch:
        with tempfile.TemporaryDirectory(prefix="alphahome-migration-test-") as folder:
            with temporary_pg(Path(folder) / "primary", monkeypatch) as (admin, _):
                yield admin


@pytest.fixture
def database(cluster, monkeypatch):
    def create(name):
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", cluster)
        admin = psycopg2.connect(cluster)
        try:
            admin.autocommit = True
            with admin.cursor() as q:
                q.execute(
                    sql.SQL("CREATE DATABASE {}").format(
                        sql.Identifier("alphahome_test_" + name)
                    )
                )
        finally:
            admin.close()
        url = replace_database_in_url(cluster, "alphahome_test_" + name)
        monkeypatch.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
        return url

    return create


def rows(conn, statement, params=None):
    with conn, conn.cursor() as q:
        q.execute(statement, params)
        return q.fetchall()


def foundations(conn, registry, *, index_rows=True):
    with conn, conn.cursor() as q:
        q.execute("""
            CREATE SCHEMA rawdata;
            CREATE SCHEMA tinysoft;
            CREATE SCHEMA features;
            CREATE TABLE rawdata.macro_bond_rate (
                country text, term text, date date, yield double precision);
            CREATE TABLE rawdata.others_calendar(exchange text, cal_date date, is_open integer);
            CREATE TABLE rawdata.global_exchange_sessions(series_id varchar(48), date date);
            CREATE TABLE rawdata.index_basic(ts_code varchar(16), list_date date);
            CREATE TABLE tinysoft.fina_pit_ext (
                ts_code text, trade_date date, finance_source text, metric_name text,
                report_date date, PRIMARY KEY(ts_code,trade_date,finance_source,metric_name));
        """)
        for name in ("pit_index_fttm_monthly", "pit_industry_fttm_monthly"):
            file = ROOT / "alphahome/pit/database" / f"create_{name}_table.sql"
            q.execute(file.read_text(encoding="utf-8"))
        # Legacy pit.pit_income_quarterly missing forecast_proxy_fields
        q.execute("""
            CREATE TABLE pit.pit_income_quarterly (
                ts_code text NOT NULL,
                end_date date NOT NULL,
                ann_date date NOT NULL,
                data_source text NOT NULL,
                UNIQUE (ts_code, end_date, ann_date, data_source)
            )
        """)
        q.execute("""CREATE MATERIALIZED VIEW features.mv_industry_earnings_observation_monthly AS
                     SELECT count(*) AS rows FROM pit.pit_industry_fttm_monthly""")
        q.execute(
            (
                ROOT / "alphahome/factors/database/create_factor_governance_tables.sql"
            ).read_text(encoding="utf-8")
        )
        q.execute("""CREATE TABLE factors.g_factor (
                    ts_code varchar(20), calc_date date, g_score numeric,
                    rank_es numeric, rank_em numeric, rank_rm numeric, rank_pm numeric,
                    PRIMARY KEY(ts_code,calc_date))""")
        if index_rows:
            codes = re.findall(
                r"\('([0-9]{6}\.[A-Z]+)',",
                registry["wind_index_ftm_scope"]["sql"].split("ALTER TABLE", 1)[0],
            )
            assert len(set(codes)) == 47 == len(codes)
            q.executemany(
                "INSERT INTO rawdata.index_basic VALUES(%s,%s)",
                [(code, date(2020, 1, 2)) for code in codes],
            )


def operate(url, conn, registry, mode="plan", *, targets=None, **kwargs):
    return migrate.transact(
        conn, registry, targets, mode, target_fingerprint(url), **kwargs
    )


def test_clean_install_and_repeat(database, monkeypatch):
    url = database("fresh")
    registry = migrate.load_registry()
    monkeypatch.setenv("ALPHAHOME_MIGRATION_DATABASE_URL", url)
    result = subprocess.run(
        [sys.executable, "-B", "-m", "scripts.production.migrate_database", "plan"],
        cwd=ROOT,
        capture_output=True,
        encoding="utf-8",
        timeout=20,
        check=False,
    )
    assert result.returncode == 1 and '"status": "blocked"' in result.stdout
    conn = psycopg2.connect(url)
    try:
        first = operate(url, conn, registry)
        assert first["status"] == "blocked"
        assert any(
            "missing relation rawdata.others_calendar" in b for b in first["blockers"]
        )
        assert rows(
            conn,
            "SELECT to_regnamespace('wind'),to_regclass('alphahome_admin.production_migration')",
        ) == [(None, None)]
        foundations(conn, registry)
        conn.set_session(readonly=True)
        preview = operate(url, conn, registry)
        assert preview["status"] == "ready" and len(preview["pending"]) == 18
        conn.set_session(readonly=False)
        with pytest.raises(migrate.MigrationError, match="plan has changed"):
            operate(url, conn, registry, "apply", expected="wrong")
        result = operate(url, conn, registry, "apply", expected=preview["plan_hash"])
        assert result["completed"] == preview["pending"]
        assert rows(conn, "SELECT count(*) FROM wind.p0_definition") == [(33,)]
        assert rows(
            conn,
            """SELECT count(*) = 3 FROM information_schema.columns
               WHERE table_schema='issuer' AND table_name='valuation_attempt'
                 AND column_name IN ('outcome', 'observed_as_of', 'completed_at')""",
        ) == [(True,)]
        assert rows(
            conn,
            """SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema='pit' AND table_name='pit_income_quarterly'
                  AND column_name='forecast_proxy_fields'
            )""",
        ) == [(True,)]
        assert rows(
            conn,
            "SELECT count(*) FROM wind.index_ftm_universe WHERE published_on IS NOT NULL",
        ) == [(47,)]
        assert rows(conn, "SELECT count(*) FROM pit.verified_issuer_balance") == [(4,)]
        assert rows(conn, "SELECT count(*) FROM wind.credit_freight_monthly") == [(0,)]
        ledger = rows(conn, f"SELECT * FROM {migrate.LEDGER} ORDER BY migration_id")
        before = operate(url, conn, registry, "export")
    finally:
        conn.close()
    with closing(psycopg2.connect(url)) as observer:
        again = operate(url, observer, registry, "apply", expected=preview["plan_hash"])
        assert again["status"] == "no_op"
        assert (
            rows(observer, f"SELECT * FROM {migrate.LEDGER} ORDER BY migration_id")
            == ledger
        )
        assert operate(url, observer, registry, "export") == before
        for ddl, relation in (
            ("ALTER TABLE pit.pit_income_quarterly DROP COLUMN forecast_proxy_fields", "pit.pit_income_quarterly"),
            ("ALTER TABLE pit.pit_income_quarterly ALTER COLUMN forecast_proxy_fields TYPE text", "pit.pit_income_quarterly"),
            ("ALTER TABLE issuer.valuation_attempt DROP COLUMN outcome", "issuer.valuation_attempt"),
            ("ALTER TABLE issuer.valuation_attempt DROP CONSTRAINT valuation_attempt_outcome_check", "issuer.valuation_attempt"),
        ):
            with observer.cursor() as q:
                q.execute(ddl)
                drift = migrate.plan(q, registry, migrate.ordered(registry), target_fingerprint(url))
                assert drift["status"] == "blocked"
                assert any(relation in message for message in drift["blockers"])
            observer.rollback()
        with observer, observer.cursor() as q:
            q.execute("ALTER TABLE issuer.valuation_attempt DROP COLUMN outcome")
        with pytest.raises(migrate.MigrationError, match="issuer.valuation_attempt"):
            operate(url, observer, registry, "apply", expected=preview["plan_hash"])
        with pytest.raises(migrate.MigrationError, match="checksum mismatch"):
            rows(
                observer,
                f"UPDATE {migrate.LEDGER} SET checksum=repeat('0',64) WHERE migration_id='wind_p0' RETURNING migration_id",
            )
            operate(url, observer, registry)


def test_legacy_upgrade_keeps_observations_and_rejects_drift(database, monkeypatch):
    registry = migrate.load_registry()
    ref_url = database("reference")
    with closing(psycopg2.connect(ref_url)) as ref:
        foundations(ref, registry)
        pre = operate(ref_url, ref, registry, targets=BASELINE)
        operate(
            ref_url, ref, registry, "apply", targets=BASELINE, expected=pre["plan_hash"]
        )
        reference = operate(ref_url, ref, registry, "export", targets=BASELINE)
    old_url = database("legacy")
    with closing(psycopg2.connect(old_url)) as legacy:
        foundations(legacy, registry)
        for item in migrate.ordered(registry, BASELINE):
            with legacy, legacy.cursor() as q:
                q.execute("CREATE SCHEMA IF NOT EXISTS wind")
                q.execute(item["sql"])
        fixture = rows(
            legacy,
            """INSERT INTO wind.p0_observation
             (profile,obs_date,code,field,value,unit,source,observed_at)
             VALUES('global_value','2026-11-30','SPX.GI','pe_ttm',24,'倍','WSS','2026-12-01T02:00:00Z')
             RETURNING profile,obs_date,code,field,value,observed_at""",
        )
        old_ftm = rows(
            legacy,
            """
            INSERT INTO wind.index_ftm_monthly
                (trade_date,ts_code,estpe_fy1,west_netprofit_fy1,west_netprofit_ftm,ftm_pe,observed_at)
            VALUES ('2026-11-30','000300.SH',12,100,80,15,'2026-12-01T02:00:00Z')
            RETURNING trade_date,ts_code,ftm_pe,observed_at
        """,
        )
        rows(
            legacy,
            """
            INSERT INTO wind.index_ftm_monthly_request(month_end,trade_date,requested_at)
            VALUES ('2026-11-30','2026-11-30','2026-12-01T02:00:00Z') RETURNING month_end
        """,
        )
        assert operate(old_url, legacy, registry)["status"] == "blocked"
        with legacy, legacy.cursor() as q:
            q.execute("SAVEPOINT drift")
            q.execute("ALTER TABLE wind.p0_definition ADD COLUMN unreviewed text")
            drift = migrate.plan(
                q,
                registry,
                migrate.ordered(registry, BASELINE),
                target_fingerprint(old_url),
                reference=reference,
            )
            assert drift["status"] == "blocked"
            q.execute("ROLLBACK TO SAVEPOINT drift")
        pre = operate(old_url, legacy, registry, targets=BASELINE, reference=reference)
        assert pre["status"] == "ready", pre["blockers"]
        adopted = operate(
            old_url,
            legacy,
            registry,
            "adopt",
            targets=BASELINE,
            reference=reference,
            expected=pre["plan_hash"],
        )
        assert adopted["status"] == "success"
        after = operate(old_url, legacy, registry)
        assert after["status"] == "ready" and len(after["pending"]) == 13
        operate(old_url, legacy, registry, "apply", expected=after["plan_hash"])
        assert (
            rows(
                legacy,
                "SELECT profile,obs_date,code,field,value,observed_at FROM wind.p0_observation",
            )
            == fixture
        )
        assert rows(
            legacy,
            "SELECT method,count(*) FROM alphahome_admin.production_migration GROUP BY method ORDER BY method",
        ) == [("adopted", 5), ("applied", 13)]
        assert (
            rows(
                legacy,
                "SELECT trade_date,ts_code,ftm_pe,observed_at FROM wind.index_ftm_monthly",
            )
            == old_ftm
        )
        assert rows(
            legacy, "SELECT requested_codes FROM wind.index_ftm_monthly_request"
        ) == [(["000300.SH", "801120.SI"],)]
        assert (
            operate(old_url, legacy, registry, "apply", expected=after["plan_hash"])[
                "status"
            ]
            == "no_op"
        )


def test_missing_publication_dates_block_before_ddl(database):
    url = database("missing_dates")
    registry = migrate.load_registry()
    with closing(psycopg2.connect(url)) as conn:
        foundations(conn, registry, index_rows=False)
        targets = ["wind_index_ftm_coverage"]
        pre = operate(url, conn, registry, targets=targets)
        assert pre["status"] == "blocked" and "index_dates failed" in pre["blockers"][0]
        with pytest.raises(migrate.MigrationError, match="index_dates failed"):
            operate(
                url, conn, registry, "apply", targets=targets, expected=pre["plan_hash"]
            )
        assert rows(
            conn,
            "SELECT to_regnamespace('wind'),to_regclass('alphahome_admin.production_migration')",
        ) == [(None, None)]


def test_sql_failure_rolls_back_earlier_ddl_and_receipts(database):
    url = database("rollback")
    registry = migrate.load_registry()
    # Use real earlier DDL, then cause a failure before the final receipt.
    registry["wind_p0_dictionary"]["sql"] += "SELECT 1/0;"
    with closing(psycopg2.connect(url)) as conn:
        foundations(conn, registry)
        targets = ["wind_p0_dictionary"]
        pre = operate(url, conn, registry, targets=targets)
        assert pre["status"] == "ready"
        with pytest.raises(
            migrate.MigrationError, match="wind_p0_dictionary: SQL failed"
        ):
            operate(
                url, conn, registry, "apply", targets=targets, expected=pre["plan_hash"]
            )
        assert rows(
            conn,
            "SELECT to_regnamespace('wind'),to_regclass('alphahome_admin.production_migration')",
        ) == [(None, None)]


def test_pit_schema_sql_adds_forecast_proxy_fields_fresh_legacy_repeat(database):
    from alphahome.pit.schema import render_schema_sql

    sql_text = render_schema_sql(["pit_income_quarterly"])
    assert '"forecast_proxy_fields" varchar(32)' in sql_text

    # Fresh empty database
    fresh_url = database("pit_schema_fresh")
    with closing(psycopg2.connect(fresh_url)) as conn:
        with conn, conn.cursor() as q:
            q.execute(sql_text)
        assert rows(
            conn,
            """SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema='pit' AND table_name='pit_income_quarterly'
                  AND column_name='forecast_proxy_fields'
            )""",
        ) == [(True,)]
        # Repeat execution must be idempotent
        with conn, conn.cursor() as q:
            q.execute(sql_text)

    # Legacy database without forecast_proxy_fields
    legacy_url = database("pit_schema_legacy")
    with closing(psycopg2.connect(legacy_url)) as conn:
        with conn, conn.cursor() as q:
            q.execute("CREATE SCHEMA pit")
            q.execute("""
                CREATE TABLE pit.pit_income_quarterly (
                    ts_code text NOT NULL,
                    end_date date NOT NULL,
                    ann_date date NOT NULL,
                    data_source text NOT NULL,
                    UNIQUE (ts_code, end_date, ann_date, data_source)
                )
            """)
        with conn, conn.cursor() as q:
            q.execute(sql_text)
        assert rows(
            conn,
            """SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema='pit' AND table_name='pit_income_quarterly'
                  AND column_name='forecast_proxy_fields'
            )""",
        ) == [(True,)]
