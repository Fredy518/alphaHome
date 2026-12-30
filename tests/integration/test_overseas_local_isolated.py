"""Disposable PostgreSQL. No connection to either user machine's database."""

import os
from contextlib import closing
import psycopg2
import pytest
from test_nas_security_isolated import temporary_pg
from scripts.database import alphadb_nas_mirror as mirror
from alphahome.overseas import warehouse, panels, sources


@pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in temp cluster"
)
def test_scope_and_historical_replay(tmp_path, monkeypatch):
    with (
        temporary_pg(tmp_path / "cluster", monkeypatch) as (url, _),
        closing(psycopg2.connect(url)) as db,
        db.cursor() as q,
    ):
        q.execute("CREATE TABLE shared_quote(i int primary key)")
        before = mirror.schema_signature(q)
        q.execute(warehouse.ddl())
        assert mirror.schema_signature(q) != before
        q.execute("SET LOCAL alphahome.mirror_source='on'")
        assert mirror.schema_signature(q) == before
        assert list(mirror.tokens(q)) == ["public.shared_quote"]
        assert list(mirror.delta.key_catalog(q)) == ["public.shared_quote"]
        assert mirror.sequences(q) == {}
        q.execute("ALTER TABLE shared_quote ADD COLUMN x int")
        assert mirror.schema_signature(q) != before
        q.execute("ALTER TABLE shared_quote DROP COLUMN x")
        q.execute("COMMENT ON SCHEMA overseas_local IS NULL")
        assert mirror.schema_signature(q) != before
        q.execute("COMMENT ON SCHEMA overseas_local IS 'alphahome:laptop-only:v1'")

        def put(a, b, suffix):
            source = dict(
                sources.asset(tmp_path, (a + b).encode(), ".csv"),
                product="test",
                observed=sources.now(),
            )
            rows = [("1991-01-01", [a]), ("2020-01-01", [b])]
            blocks = [
                dict(
                    name="one",
                    measure="factor_pct",
                    freq="D",
                    fields=["t"],
                    parts=panels.numeric(tmp_path, rows, ["t"]),
                )
            ]
            item = dict(source=source, version="202610", blocks=blocks, group="french")
            return warehouse.append(
                q, tmp_path, tmp_path / suffix, item, "overseas_local"
            )

        assert put("2", "4", "one")[1] == 2
        assert put("2", "4", "same") == (None, 0)
        assert put("3", "4", "revision")[1] == 1
        q.execute("select count(*) from overseas_local.edition")
        assert q.fetchone() == (2,)
        q.execute("select sum(return_decimal) from overseas_local.series")
        assert q.fetchone()[0] == pytest.approx(0.07)
        q.execute("""select vals from overseas_local.member join overseas_local.point using(segment_id)
                     where edition_id=1 order by period_end""")
        assert q.fetchall() == [([2.0],), ([4.0],)]
        q.execute("SAVEPOINT invalid_segment")
        with pytest.raises(ValueError, match="invalid numeric slice"):
            put("NaN", "4", "invalid")
        q.execute("ROLLBACK TO SAVEPOINT invalid_segment")
        q.execute("SELECT count(*) FROM overseas_local.edition")
        assert q.fetchone() == (2,)
        assert mirror.schema_signature(q) == before
        db.rollback()
