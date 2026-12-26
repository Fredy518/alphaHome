"""Two disposable databases. No live configuration, network share or NAS."""
from contextlib import closing
import os
from urllib.parse import urlsplit

import psycopg2
import pytest

from scripts.database import alphadb_nas_mirror as m
from test_nas_security_isolated import temporary_pg

pytestmark = pytest.mark.skipif(
    os.getenv("ALPHAHOME_TEST_TEMP_PG") != "1", reason="opt-in isolated PostgreSQL"
)


def test_export_interruption_replay_and_independent_changes(monkeypatch, tmp_path):
    with temporary_pg(tmp_path / "cluster", monkeypatch) as (src, dst):
        profile = {"spool": str(tmp_path / "queue")}
        root = tmp_path / "queue"
        root.mkdir()
        original_connection = m.connection
        original_read = m.read

        def read(path):
            if path.name == "config.json":
                return {"database": {"url": src}}
            return original_read(path)

        monkeypatch.setattr(m, "read", read)
        monkeypatch.setenv("NASPG_URL", dst)

        def pinned(p, side, **kwargs):
            with monkeypatch.context() as guard:
                guard.setenv("ALPHAHOME_TEST_DATABASE_URL", src if side == "source" else dst)
                return original_connection(p, side, **kwargs)

        monkeypatch.setattr(m, "connection", pinned)
        for side, url in [("source", src), ("target", dst)]:
            with monkeypatch.context() as guard:
                guard.setenv("ALPHAHOME_TEST_DATABASE_URL", url)
                u = urlsplit(url)
                with closing(psycopg2.connect(url)) as c, c.cursor() as q:
                    q.execute("""SELECT system_identifier::text,oid FROM pg_control_system(),
                              pg_database WHERE datname=current_database()""")
                    cluster, oid = q.fetchone()
                    profile[side] = dict(cluster=cluster, oid=oid, database=u.path[1:],
                                         host=u.hostname, port=u.port)
                    q.execute("""CREATE TABLE sample(id serial PRIMARY KEY, value text);
                                 INSERT INTO sample(value) VALUES ('first')""")
                    if side == "source":
                        q.execute("CREATE MATERIALIZED VIEW snap AS SELECT * FROM sample")
                    else:
                        name = m.snapshot_table("public.snap")
                        q.execute("CREATE SCHEMA ah_mirror; CREATE TABLE private_extra(id INT); "
                                  "INSERT INTO private_extra VALUES(55)")
                        q.execute(f"CREATE TABLE {name} AS SELECT * FROM sample")
                        q.execute(f"CREATE MATERIALIZED VIEW snap AS SELECT * FROM {name}")
                    c.commit()
        with closing(pinned(profile, "source")) as source, source.cursor() as sq, \
                closing(pinned(profile, "target", writable=True)) as dest, dest.cursor() as dq:
            sq.execute("SHOW transaction_read_only")
            assert sq.fetchone() == ("on",)
            before = m.tokens(sq)
            prior = dict(format=1, generation="initial", tokens=before, target_tokens=m.tokens(dq),
                         digests={n: m.fingerprint(sq, n) for n in before},
                         source_shape=m.schema_signature(sq), target_shape=m.schema_signature(dq),
                         sequences=m.sequences(sq), captured="initial", applied="initial")
            m.initialize(dq, prior)
            dest.commit()

        def write_source(sql):
            with closing(psycopg2.connect(src)) as c, c.cursor() as q:
                q.execute(sql)
                q.execute("SELECT pg_stat_force_next_flush()")
                c.commit()

        def write_target(sql):
            with closing(pinned(profile, "target", writable=True)) as c, c.cursor() as q:
                q.execute(sql)
                c.commit()

        write_source("""INSERT INTO sample(value) SELECT 'row'||i FROM generate_series(2,90) i;
                        REFRESH MATERIALIZED VIEW snap""")
        real_writer = m.PartWriter
        monkeypatch.setattr(m, "PartWriter", lambda p: real_writer(p, limit=100))
        real_open = m.gzip.open
        reads = []

        def disconnect(path, mode, *args, **kwargs):
            if mode == "rb":
                reads.append(path)
                if len(reads) == 2:
                    raise ConnectionResetError("injected after durable part")
            return real_open(path, mode, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(m.gzip, "open", disconnect)
            with pytest.raises(ConnectionResetError):
                m.sync(profile)
        assert m.inspect(profile)["parts"] == 1
        assert (root / "pending.json").is_file()
        with closing(pinned(profile, "target")) as c, c.cursor() as q:
            q.execute("SELECT count(*) FROM sample")
            assert q.fetchone() == (1,)
        first = reads[0]
        first.rename(first.with_suffix(".unavailable"))
        # Reconnection must not request the first part. Simulate loss of commit reply.
        with monkeypatch.context() as mp:
            def no_reply(*args):
                raise ConnectionResetError("lost commit reply")
            mp.setattr(m, "readback", no_reply)
            with pytest.raises(ConnectionResetError, match="lost commit"):
                m.sync(profile)
        assert m.sync(profile)["resumed"] == 1
        assert not (root / "pending.json").exists()
        assert m.inspect(profile, verify=True)["status"] == "verified"
        assert m.sync(profile)["changed"] == 0
        with closing(pinned(profile, "target")) as c, c.cursor() as q:
            q.execute("SELECT * FROM private_extra")
            assert q.fetchall() == [(55,)]
            q.execute("SELECT count(*) FROM snap")
            assert q.fetchone() == (90,)
        write_target("UPDATE sample SET value='independent' WHERE id=1")
        with pytest.raises(m.Blocked, match="independent target change"):
            m.sync(profile)
        write_source("DELETE FROM sample WHERE id = 1")
        with pytest.raises(m.Blocked, match="independent target change"):
            m.sync(profile)
        write_target("ALTER TABLE sample ADD COLUMN later integer")
        with pytest.raises(m.Blocked, match="schema drift"):
            m.sync(profile)
