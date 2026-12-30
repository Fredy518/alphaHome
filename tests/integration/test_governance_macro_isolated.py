"""Run only on a throwaway loopback cluster. Validate transactional materialization."""

from datetime import date
import os
from decimal import Decimal
from contextlib import closing
import pytest
import psycopg2
from test_nas_security_isolated import temporary_pg
from alphahome.governance.macro_intake import BOND, existing, stage, digest, rate_check


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="temporary cluster required"
)
def test_macro_data_and_view_rollback(tmp_path, monkeypatch):
    day = date(2026, 1, 5)
    with (
        temporary_pg(tmp_path / "demo", monkeypatch) as (url, _),
        closing(psycopg2.connect(url)) as db,
        db.cursor() as q,
    ):
        q.execute("""create schema akshare; create schema features;
            create table akshare.macro_bond_rate (date date,country text,term text,yield numeric(10,4),
                                                         primary key(date,country,term));
            insert into akshare.macro_bond_rate values ('2026-01-05','CN','10y',1.5);
            create materialized view features.mv_macro_rate_daily as
            select date as trade_date, max(yield) filter(where country='CN') as cn_10y,
            max(yield) filter(where country='US') as us_10y,
            max(yield) filter(where country='CN')-max(yield) filter(where country='US') as cnus_spread_10y,
            null::numeric as cnus_spread_10y_pctl_1y,null::numeric as cnus_spread_10y_pctl_3y
            from akshare.macro_bond_rate group by date""")
        db.commit()
        before = existing(q, BOND, day)
        us = (day, "US", "10y", Decimal("4.5000"))
        after = {**before, us[:3]: us}
        args = (q, BOND, day, digest(before), digest(after), [us])
        with pytest.raises(RuntimeError, match="abort"), db:
            stage(*args)
            q.execute("select cnus_spread_10y from features.mv_macro_rate_daily")
            assert q.fetchone() == (Decimal("-3"),)
            raise RuntimeError("abort")
        assert existing(q, BOND, day) == before and rate_check(q)["bad"] == 0
        with db:
            stage(*args)
        assert existing(q, BOND, day) == after and rate_check(q)["bad"] == 0
        with pytest.raises(ValueError, match="target_drift"), db:
            stage(*args)
        with db:
            stage(q, BOND, day, digest(after), digest(after), [])
        assert existing(q, BOND, day) == after
