"""Monthly revalidation reads one snapshot without blocking source ingestion."""
from datetime import date

import psycopg2
import pytest

from alphahome.curation import etf_usable_pool_monthly as pool

pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


def test_monthly_handoff_uses_observed_open_and_known_time(isolated_database_url):
    conn = psycopg2.connect(isolated_database_url)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS fund_pool_on")
            cur.execute(pool.SCHEMA_SQL)
            cur.execute("""
                INSERT INTO fund_pool_on.etf_usable_pool_monthly_run
                  VALUES ('handoff-test','handoff-test','2080-09-01','2081-01-01','OBSERVED',now(),'{}','{}')
            """)

            def batch(name, month, recorded, start, end, kind="OBSERVED"):
                cur.execute("""
                    INSERT INTO fund_pool_on.etf_usable_pool_monthly_batch
                        (snapshot_id,month_hash,run_id,maintenance_month,facts_cutoff,decision_cutoff,
                         scheduled_effective_at,effective_from,effective_to,recorded_at,record_kind,
                         policy,source_hash,result_hash,summary,row_count)
                    VALUES (%s,%s,'handoff-test',%s,%s,%s::timestamptz-interval '30 minutes',%s,%s,%s,%s,
                            %s,'{}','source','result','{}',1)
                """, (name, name, month, month, start, start, start, end, recorded, kind))

            def member(name, code, delisted=None):
                cur.execute("""
                    INSERT INTO fund_pool_on.etf_usable_pool_monthly_snapshot
                        (snapshot_id,fund_code,delist_date,selection_status,group_id,historical_mapping_available,
                         reasons,quality_flags,product_facts,classification_as_of,input_fingerprint)
                    VALUES(%s,%s,%s,'STANDALONE',%s,false,'[]','[]','{}','{}','test')
                """, (name, code, delisted, code))

            def observed(at):
                cur.execute("""SELECT fund_code,effective_to='infinity'::timestamptz
                               FROM fund_pool_on.etf_usable_pool_monthly_as_of(%s) ORDER BY fund_code""", (at,))
                return cur.fetchall()

            def reconstructed(at, known):
                cur.execute("""SELECT fund_code FROM fund_pool_on.etf_usable_pool_monthly_reconstructed_as_of(%s,%s)
                               ORDER BY fund_code""", (at, known))
                return [row[0] for row in cur.fetchall()]

            october_start = "2080-11-05 09:30+08"
            planned_switch = "2080-12-01 09:30+08"
            late_switch = "2080-12-02 09:30+08"
            next_open = "2081-01-02 09:30+08"
            batch("test-rebuild", "2080-09-01", "2080-11-01 16:00+08", "2080-10-01 09:30+08",
                  "2080-11-01 09:30+08", "HISTORICAL_RECONSTRUCTION")
            member("test-rebuild", "510999.SH")
            batch("test-oct", "2080-10-01", "2080-11-05 09:05+08", october_start, planned_switch)
            member("test-oct", "510001.SH")
            member("test-oct", "510002.SH", "2080-12-01")
            cur.execute(pool.SCHEMA_SQL)  # migrate an existing observed batch with a nominal end
            assert observed(planned_switch) == [("510001.SH", True)]
            assert observed("2080-10-05 10:00+08") == []
            assert reconstructed("2080-10-05 10:00+08", planned_switch) == ["510999.SH"]

            batch("test-nov", "2080-11-01", "2080-12-01 10:59+08", late_switch, next_open)
            member("test-nov", "510003.SH")
            cur.execute(pool.SYNC_OBSERVED_ENDS_SQL)
            assert cur.rowcount == 2
            cur.execute(pool.SYNC_OBSERVED_ENDS_SQL)
            assert cur.rowcount == 0
            assert observed(planned_switch) == [("510001.SH", True)]  # successor still unknown
            assert observed("2080-12-02 09:29:59.999999+08") == [("510001.SH", False)]
            assert observed(late_switch) == [("510003.SH", True)]
            assert observed("2081-02-01 09:30+08") == [("510003.SH", True)]  # next release missing
            assert reconstructed(late_switch, planned_switch) == ["510001.SH"]
            assert reconstructed(late_switch, "2080-12-01 11:00+08") == ["510003.SH"]

            # A revision received during trading only replaces the earlier
            # revision at its own open, including when its selected set is empty.
            batch("test-nov-v2", "2080-11-01", "2080-12-02 11:00+08", "2080-12-03 09:30+08", next_open)
            cur.execute(pool.SYNC_OBSERVED_ENDS_SQL)
            assert observed("2080-12-02 15:00+08") == [("510003.SH", False)]
            assert observed("2080-12-03 09:30+08") == []
    finally:
        conn.rollback()
        conn.close()


def test_monthly_revalidation_does_not_lock_source_writes(isolated_database_url, monkeypatch):
    reader = psycopg2.connect(isolated_database_url)
    writer = psycopg2.connect(isolated_database_url)
    writer.autocommit = True
    with writer.cursor() as cur:
        cur.execute("SELECT to_regclass('public.review_monthly_source')")
        assert cur.fetchone()[0] is None
        cur.execute("CREATE TABLE public.review_monthly_source (id integer PRIMARY KEY, value integer)")
        cur.execute("INSERT INTO public.review_monthly_source VALUES (1,10)")
    payload = dict(executable=True, start_month="2026-09-01", end_month="2026-09-01",
                   as_of="2026-10-07", record_kind="HISTORICAL_RECONSTRUCTION")
    plan = pool.MonthlyPlan(payload, [])
    monkeypatch.setattr(pool, "schema_plan", lambda _: {"missing_objects": []})
    monkeypatch.setattr(pool, "lock_candidate_master", lambda _: None)

    def revalidate(conn, **kwargs):
        with conn.cursor() as cur:
            cur.execute("SHOW transaction_isolation")
            assert cur.fetchone()[0] == "repeatable read"
            cur.execute("SELECT value FROM public.review_monthly_source")
            assert cur.fetchone()[0] == 10
            with writer.cursor() as other:
                other.execute("SET lock_timeout='300ms'")
                other.execute("UPDATE public.review_monthly_source SET value=11 WHERE id=1")
            cur.execute("SELECT value FROM public.review_monthly_source")
            assert cur.fetchone()[0] == 10
        # Exercise the fail-closed path after observing the stable source snapshot.
        return pool.MonthlyPlan({**payload, "drift": True}, [])

    monkeypatch.setattr(pool, "build_monthly_plan", revalidate)
    try:
        with pytest.raises(pool.MonthlyPoolError, match="source changed"):
            pool.execute_monthly_plan(reader, plan, expected_plan_hash=plan.plan_hash)
        with writer.cursor() as cur:
            cur.execute("SELECT value FROM public.review_monthly_source")
            assert cur.fetchone()[0] == 11  # Reader rollback never undoes collection.
    finally:
        reader.rollback()
        reader.close()
        with writer.cursor() as cur:
            cur.execute("DROP TABLE public.review_monthly_source")
        writer.close()
