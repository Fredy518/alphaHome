"""Only a temporary PostgreSQL cluster is allowed in this test."""

from contextlib import closing
from datetime import date
import os
import pytest
import psycopg2
from test_nas_security_isolated import temporary_pg
from alphahome.common.source_observations import CREATE_SQL
from alphahome.governance.fund_intake import insert, baseline
from alphahome.governance.local import fingerprint


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="requires temporary PostgreSQL"
)
def test_fund_intake_transaction_boundaries(tmp_path, monkeypatch):
    with (
        temporary_pg(tmp_path / "test", monkeypatch) as (url, _),
        closing(psycopg2.connect(url)) as db,
        db.cursor() as q,
    ):
        q.execute("create schema tushare")
        q.execute(CREATE_SQL)
        q.execute("""create table tushare.fund_daily(ts_code varchar(15),trade_date date,
         open numeric(15,4),high numeric(15,4),low numeric(15,4),close numeric(15,4),
         pre_close numeric(15,4),change numeric(15,4),pct_chg numeric(10,4),volume numeric(20,2),
         amount numeric(20,3),update_time timestamp default now(), primary key(ts_code,trade_date));
         create table tushare.fund_adjfactor(ts_code varchar(15),trade_date date,
         adj_factor numeric(12,8),update_time timestamp default now(),primary key(ts_code,trade_date));
         create table tushare.fund_share(ts_code varchar(15),trade_date date,fd_share numeric(20,2),
         update_time timestamp default now(),primary key(ts_code,trade_date))""")
        db.commit()
        d = date(2026, 12, 29)
        candidate = {
            "fund_daily": {
                "510300.SH": [
                    "510300.SH",
                    str(d),
                    "1.0000",
                    "1.1000",
                    "0.9900",
                    "1.0500",
                    "1.0100",
                    "0.0400",
                    "3.9604",
                    "10000.00",
                    "1010.000",
                ]
            },
            "fund_adjfactor": {"510300.SH": ["510300.SH", str(d), "1.01000000"]},
            "fund_share": {"510300.SH": ["510300.SH", str(d), "1700.20"]},
        }
        with pytest.raises(RuntimeError, match="interrupted"), db:
            for name, v in candidate.items():
                assert insert(q, name, d, {}, v) == 1
            raise RuntimeError("interrupted")
        for n in candidate:
            assert baseline(q, n, d) == {}
        q.execute("select count(*) from tushare.financial_source_observation")
        assert q.fetchone() == (0,)
        with db:
            for n, v in candidate.items():
                assert insert(q, n, d, {}, v) == 1
        for n, v in candidate.items():
            assert fingerprint(baseline(q, n, d)) == fingerprint(v)
            assert insert(q, n, d, v, v) == 0
        q.execute(
            "select source_table,observation_role from tushare.financial_source_observation"
        )
        assert q.fetchall() == [("tushare.fund_share", "incoming_received")]
        with pytest.raises(ValueError, match="would_overwrite"):
            insert(q, "fund_share", d, candidate["fund_share"], {})
