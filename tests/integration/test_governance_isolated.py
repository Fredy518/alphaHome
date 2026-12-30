"""Disposable localhost cluster only. No credentials or external data."""

from datetime import date
from contextlib import closing
import os

import psycopg2
import pytest
from test_nas_security_isolated import temporary_pg

from alphahome.governance.nav import insert_verified, normalized, stored
from alphahome.governance.vault import pack, publish, load_release, restore_pointer
from alphahome.governance.acceptance import release_sql


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in temporary postgres"
)
def test_corrected_nav_then_replay_and_rollback(tmp_path, monkeypatch):
    with (
        temporary_pg(tmp_path / "cluster", monkeypatch) as (url, _),
        closing(psycopg2.connect(url)) as db,
        db.cursor() as q,
    ):
        q.execute("""create schema tushare;
             create table tushare.fund_nav(ts_code varchar(15),ann_date date,nav_date date,
             unit_nav numeric(15,6),accum_nav numeric(15,6),accum_div numeric(15,6),net_asset numeric(20,3),
             total_netasset numeric(20,3),adj_nav numeric(15,6),update_time timestamp default now(),
             primary key(ts_code,nav_date))""")
        db.commit()
        day = date(2020, 1, 2)
        rows = normalized(
            [
                (
                    "000001.OF",
                    "20200103",
                    "20200102",
                    "1.2",
                    "1.4",
                    None,
                    None,
                    None,
                    None,
                )
            ],
            day,
            date(2020, 1, 3),
        )
        with db:
            assert insert_verified(q, day, {}, list(rows.values())) == 1
        assert stored(q, day) == rows
        with pytest.raises(ValueError, match="invalid_delta"), db:
            insert_verified(q, day, rows, list(rows.values()))
        with pytest.raises(RuntimeError, match="simulated"), db:
            r = list(next(iter(rows.values())))
            r[0] = "000002.OF"
            insert_verified(q, day, rows, [r])
            raise RuntimeError("simulated crash before commit")
        assert stored(q, day) == rows
        root = tmp_path / "evidence"

        def post(n):
            q.execute(
                "select ts_code,nav_date,ann_date,unit_nav,accum_nav from tushare.fund_nav"
            )
            records = q.fetchall()
            product = pack(
                root, [d.name for d in q.description], ["ts_code", "nav_date"], records
            )
            return publish(
                root,
                "nav",
                day,
                dict(nav=product),
                dict(valid=True),
                run_id="test" + str(n),
                inputs=dict(input=str(n)),
                formula="v1",
            )

        first = post(1)
        assert post(1)["status"] == "unchanged"
        q.execute("update tushare.fund_nav set unit_nav=1.3")
        second = post(2)
        assert first["release"] != second["release"]
        assert (
            str(release_sql(q, root, "nav", first["release"], "nav")[0][3])
            == "1.200000"
        )
        assert (
            str(release_sql(q, root, "nav", second["release"], "nav")[0][3])
            == "1.300000"
        )
        restore_pointer(
            root, "nav", expected=second["release"], previous=first["release"]
        )
        assert load_release(root, "nav")["version"] == first["version"]
        with pytest.raises(ValueError, match="rollback_scope_changed"):
            restore_pointer(
                root, "nav", expected=second["release"], previous=first["release"]
            )
