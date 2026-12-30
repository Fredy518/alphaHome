"""Transactional key journal and selective publication for the enrolled AlphaDB mirror.

No replication slot, high-water timestamp or maximum event ID. An acknowledgement
deletes only the top-level XIDs visible in the exact source export snapshot.
"""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
from pathlib import Path


from psycopg2 import sql
from psycopg2.extras import Json

from . import alphadb_nas_mirror as m

KEY_PREFIX = "keys:"
EVENTS = (
    ("i", "INSERT", "NEW TABLE AS delta_new"),
    ("u", "UPDATE", "OLD TABLE AS delta_old NEW TABLE AS delta_new"),
    ("d", "DELETE", "OLD TABLE AS delta_old"),
    ("t", "TRUNCATE", ""),
)


def key_catalog(q):
    # Only unconditional, immediate unique indexes over real, non-null columns.
    # Inheritance/partitions, extension types, expression indexes and generated
    # columns use the original complete-snapshot path.
    q.execute(
        f"""SELECT DISTINCT ON (c.oid) n.nspname||'.'||c.relname,c.oid,
        ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(id,pos)
             JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.id
             WHERE k.pos<=i.indnkeyatts ORDER BY k.pos)
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_index i ON i.indrelid=c.oid
        WHERE c.relkind='r' AND NOT c.relispartition AND NOT c.relhassubclass
          AND n.nspname !~ '^pg_' AND n.nspname NOT IN ('information_schema','ah_mirror','ah_queries')
          {m.SOURCE_SCOPE}
          AND i.indisunique AND i.indisvalid AND i.indisready AND i.indimmediate
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts<=16
          AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid)
          AND NOT EXISTS (SELECT FROM pg_attribute a WHERE a.attrelid=c.oid AND
            (a.attgenerated<>'' OR (a.attnum=ANY(i.indkey) AND (NOT a.attnotnull OR
             a.atttypid NOT IN ('int2'::regtype,'int4'::regtype,'int8'::regtype,'date'::regtype,
              'timestamp'::regtype,'timestamptz'::regtype,'uuid'::regtype,'text'::regtype,
              'varchar'::regtype,'bpchar'::regtype,'bool'::regtype,'numeric'::regtype)))))
        ORDER BY c.oid,i.indisprimary DESC,i.indnkeyatts,i.indexrelid"""
    )
    return {name: keys for name, _, keys in q.fetchall()}


def columns(keys, alias=None):
    return sql.SQL(",").join(
        sql.Identifier(alias, col) if alias else sql.Identifier(col) for col in keys
    )


def join_on(keys, left, right):
    return sql.SQL(" AND ").join(
        sql.SQL("{}={}").format(sql.Identifier(left, k), sql.Identifier(right, k)) for k in keys
    )


def source_writer(profile):
    # Only callers below (enrolment and journal acknowledgement) use this.
    c = m.connection(profile, "source")
    c.rollback()
    c.set_session(readonly=False, isolation_level="READ COMMITTED")
    return c


def capture_function(q, name, keys):
    func = sql.Identifier("ah_mirror", "capture_" + m.digest_name(name))

    def pack(alias, other=None):
        items = []
        for key in keys:
            val = sql.Identifier(alias, key)
            if other:
                val = sql.SQL("coalesce({},{})").format(val, sql.Identifier(other, key))
            items.extend((sql.Literal(key), val))
        return sql.SQL("jsonb_build_object({})").format(sql.SQL(",").join(items))

    # A statement trigger avoids a Python/SQL round trip or a PL/pgSQL insert
    # per source row. FULL JOIN includes both sides of a primary-key change.
    body = sql.SQL(
        """
    BEGIN
      IF TG_OP='INSERT' THEN
        INSERT INTO ah_mirror.dirty SELECT pg_current_xact_id(),TG_RELID,{} FROM delta_new n;
      ELSIF TG_OP='DELETE' THEN
        INSERT INTO ah_mirror.dirty SELECT pg_current_xact_id(),TG_RELID,{} FROM delta_old o;
      ELSIF TG_OP='UPDATE' THEN
        INSERT INTO ah_mirror.dirty
          SELECT pg_current_xact_id(),TG_RELID,{} FROM delta_old o FULL JOIN delta_new n ON {}
          WHERE {} IS NULL OR {} IS NULL OR record_send(o) IS DISTINCT FROM record_send(n);
      ELSE
        INSERT INTO ah_mirror.dirty VALUES(pg_current_xact_id(),TG_RELID,NULL);
      END IF;
      RETURN NULL;
    END
    """
    ).format(
        pack("n"),
        pack("o"),
        pack("n", "o"),
        join_on(keys, "o", "n"),
        sql.Identifier("o", keys[0]),
        sql.Identifier("n", keys[0]),
    )
    q.execute(
        sql.SQL(
            """CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
                   SET search_path=pg_catalog SET timezone='UTC' SET datestyle='ISO, MDY'
                   AS {}"""
        ).format(func, sql.Literal(body.as_string(q)))
    )
    q.execute(sql.SQL("REVOKE ALL ON FUNCTION {}() FROM PUBLIC").format(func))
    for suffix, event, refs in EVENTS:
        trigger = sql.Identifier("ah_track_" + suffix)
        q.execute(
            sql.SQL(
                "CREATE TRIGGER {} AFTER {} ON {} {} FOR EACH STATEMENT EXECUTE FUNCTION {}()"
            ).format(
                trigger,
                sql.SQL(event),
                m.ident(name),
                sql.SQL("REFERENCING " + refs if refs else ""),
                func,
            )
        )
        q.execute(
            sql.SQL("ALTER TABLE ONLY {} ENABLE ALWAYS TRIGGER {}").format(m.ident(name), trigger)
        )


def install_source(q, keys):
    q.execute(
        """CREATE SCHEMA IF NOT EXISTS ah_mirror;
      REVOKE ALL ON SCHEMA ah_mirror FROM PUBLIC;
      CREATE TABLE ah_mirror.dirty (x xid8 NOT NULL, rel oid NOT NULL, k jsonb);
      -- FOR ALL TABLES publications include the journal. Acknowledgement
      -- deletes must be legal even though duplicate keys/events are valid.
      ALTER TABLE ah_mirror.dirty REPLICA IDENTITY FULL;
      CREATE INDEX dirty_rel ON ah_mirror.dirty(rel);
      REVOKE ALL ON ah_mirror.dirty FROM PUBLIC"""
    )
    for name, fields in keys.items():
        capture_function(q, name, fields)


def install_guard(q, keys):
    # Normal target-side writes, including a user's TRUNCATE, leave durable
    # evidence even before the statistics collector reports them. The mirror
    # publishes under session_replication_role=replica only inside apply().
    q.execute(
        """CREATE TABLE ah_mirror.external_write(rel oid PRIMARY KEY);
      REVOKE ALL ON ah_mirror.external_write FROM PUBLIC;
      CREATE FUNCTION ah_mirror.notice_write() RETURNS trigger LANGUAGE plpgsql
      SECURITY DEFINER SET search_path=pg_catalog AS $$
      BEGIN
        INSERT INTO ah_mirror.external_write VALUES(TG_RELID) ON CONFLICT DO NOTHING;
        RETURN NULL;
      END $$;
      REVOKE ALL ON FUNCTION ah_mirror.notice_write() FROM PUBLIC"""
    )
    for name in keys:
        q.execute(
            sql.SQL(
                """CREATE TRIGGER ah_check_write AFTER INSERT OR DELETE OR UPDATE OR TRUNCATE
            ON {} FOR EACH STATEMENT EXECUTE FUNCTION ah_mirror.notice_write()"""
            ).format(m.ident(name))
        )


def protection_hash(q, side):
    table = "dirty" if side == "source" else "external_write"
    q.execute(
        """SELECT c.oid,c.relpersistence,a.attname,a.atttypid FROM pg_class c JOIN pg_attribute a
        ON a.attrelid=c.oid WHERE c.oid=to_regclass(%s) AND a.attnum>0 AND NOT a.attisdropped
        ORDER BY a.attnum""",
        ("ah_mirror." + table,),
    )
    rows = q.fetchall()
    m.require(rows and rows[0][1] == "p", "missing durable journal or target guard")
    q.execute(
        """SELECT proname,pg_get_functiondef(oid) FROM pg_proc
        WHERE pronamespace='ah_mirror'::regnamespace AND
        (proname LIKE 'capture_%' OR proname='notice_write') ORDER BY 1"""
    )
    return hashlib.sha256(json.dumps(rows + q.fetchall()).encode()).hexdigest()


def check_guard(q):
    q.execute("SELECT rel::regclass::text FROM ah_mirror.external_write LIMIT 1")
    entry = q.fetchone()
    m.require(not entry, "independent target change " + (entry[0] if entry else ""))


def exclusive_snapshot(q, prior):
    m.copy_settings(q)
    names = m.tokens(q).keys() - prior["tokens"].keys()
    seq = m.sequences(q)
    return dict(
        digests={n: m.fingerprint(q, n) for n in sorted(names)},
        sequences={n: seq[n] for n in seq.keys() - prior["sequences"].keys()},
    )


def check_exclusive(q, prior):
    if "exclusive" in prior:
        m.require(exclusive_snapshot(q, prior) == prior["exclusive"], "NAS-only data changed")


def enable(profile):
    """Called explicitly once against an idle, previously verified generation."""
    root = Path(profile["spool"])
    plan = root / "tracker-install.json"
    with (
        m.locked_target(profile) as dest,
        dest.cursor() as tq,
        closing(source_writer(profile)) as src,
        src.cursor() as sq,
    ):
        prior = m.state(tq)
        m.require(not (root / "pending.json").exists(), "finish pending transfer before upgrade")
        m.ensure_shapes(tq, prior, "target")
        if "tracker" in prior:
            m.ensure_shapes(sq, prior, "source")
            return dict(status="enabled", tracked=len(prior["tracker"]["keys"]))
        m.audit_target(tq, prior)
        tq.execute("SELECT count(*) FROM ah_mirror.parts")
        m.require(not tq.fetchone()[0], "unclaimed staging parts")
        extras = exclusive_snapshot(tq, prior)
        raw = m.schema_signature(sq)
        if raw == prior["source_shape"]:
            a, b = key_catalog(sq), key_catalog(tq)
            keys = {n: a[n] for n in sorted(a) if n in prior["tokens"] and a[n] == b.get(n)}
            m.require(keys, "no suitable shared key")
            # Acquire DDL locks before recording the cutover. Abort if the
            # earlier verified source has changed or the two shapes moved.
            sq.execute("SELECT to_regnamespace('ah_mirror')")
            m.require(sq.fetchone()[0] is None, "reserved source schema exists")
            install_source(sq, keys)
            sq.execute("SELECT pg_stat_clear_snapshot()")
            m.require(
                m.tokens(sq) == prior["tokens"] and m.sequences(sq) == prior["sequences"],
                "sync source before enrolling tracker",
            )
            manifest = dict(
                parent=prior["generation"],
                keys=keys,
                original_source=raw,
                original_target=prior["target_shape"],
                source_shape=m.schema_signature(sq),
                source_guard=protection_hash(sq, "source"),
            )
            m.publish_file(plan, manifest)
            src.commit()
        else:
            # A connection may have been lost between the two database commits.
            m.require(plan.is_file(), "source schema drift")
            manifest = m.read(plan)
            m.require(
                manifest["parent"] == prior["generation"]
                and manifest["source_shape"] == raw
                and manifest["source_guard"] == protection_hash(sq, "source")
                and manifest["original_source"] == prior["source_shape"]
                and manifest["original_target"] == prior["target_shape"],
                "unrelated tracker installation",
            )
            keys = manifest["keys"]
        install_guard(tq, keys)
        m.require(
            m.tokens(tq) == prior["target_tokens"], "target changed during tracker installation"
        )
        prior["exclusive"] = extras
        prior.update(
            tracker=dict(
                keys=keys, source=manifest["source_guard"], target=protection_hash(tq, "target")
            ),
            source_shape=manifest["source_shape"],
            target_shape=m.schema_signature(tq),
        )
        tq.execute("UPDATE ah_mirror.control SET details=%s WHERE singleton", (Json(prior),))
        dest.commit()
        return dict(status="enabled", tracked=len(keys), generation=prior["generation"])


def dirty(q, prior):
    if "tracker" not in prior:
        return {}
    q.execute("""SELECT rel,bool_or(k IS NULL) FROM ah_mirror.dirty GROUP BY rel""")
    by_oid = {t[1]: name for name, t in prior["tokens"].items()}
    result = {}
    for oid, reset in q.fetchall():
        name = by_oid.get(oid)
        m.require(name in prior["tracker"]["keys"], "unrecognized change journal relation")
        result[name] = reset
    return result


def acknowledge(profile, job):
    if not job.get("snapshot"):
        return
    with closing(source_writer(profile)) as c, c.cursor() as q:
        m.require(protection_hash(q, "source") == job["source_guard"], "source journal changed")
        q.execute(
            "DELETE FROM ah_mirror.dirty WHERE pg_visible_in_snapshot(x,%s::pg_snapshot)",
            (job["snapshot"],),
        )
        c.commit()


def key_query(name, keys, oid):
    # Restrict to this snapshot's visible events, including arbitrarily late
    # corrections. Cast keys using the relation's actual column types.
    return sql.SQL(
        """SELECT DISTINCT {} FROM ah_mirror.dirty d
      CROSS JOIN LATERAL jsonb_populate_record(NULL::{},d.k) t
      WHERE d.rel={}::oid AND d.k IS NOT NULL"""
    ).format(columns(keys, "t"), m.ident(name), sql.Literal(oid))


def subset(name, keys, key_sql):
    return sql.SQL("SELECT d.* FROM ONLY {} d JOIN ({}) k ON {}").format(
        m.ident(name), key_sql, join_on(keys, "d", "k")
    )


def stream(q, query, sink):
    q.copy_expert(sql.SQL("COPY ({}) TO STDOUT").format(query), sink)


def write_part(q, folder, entry, query):
    writer = m.PartWriter(folder / m.digest_name(entry))
    try:
        stream(q, query, writer)
        writer.finish_part()
        return writer.parts
    finally:
        if writer.file:
            writer.file.close()


def stage(q, entry, job):
    dest = m.ident(m.incoming_table(entry))
    if entry.startswith(KEY_PREFIX):
        name = entry[len(KEY_PREFIX) :]
        q.execute(
            sql.SQL("CREATE TABLE {} AS SELECT {} FROM ONLY {} WITH NO DATA").format(
                dest, columns(job["keys"][name]), m.ident(name)
            )
        )
    else:
        q.execute(sql.SQL("CREATE TABLE {} (LIKE {})").format(dest, m.ident(entry)))


def delta_digest(prior, old, new):
    n = prior[0] - old[0] + new[0]
    size = prior[1] - old[1] + new[1]
    m.require(n >= 0 and size >= 0, "invalid delta digest totals")
    return [
        n,
        size,
        format((int(prior[2], 16) - int(old[2], 16) + int(new[2], 16)) & m.MASK, "064x"),
    ]


def publish_delta(q, name, job, prior):
    keys = job["keys"][name]
    m.require(keys == prior["tracker"]["keys"].get(name), "invalid staged key contract")
    data = m.incoming_table(name)
    lookup = m.incoming_table(KEY_PREFIX + name)
    expected = m.merge(job["changes"][name])
    touched = m.merge(job["keyparts"][name])
    m.require(touched[0] > 0 and expected[0] <= touched[0], "invalid changed key set")
    for table, digest in ((lookup, touched), (data, expected)):
        m.require(m.fingerprint(q, table) == digest, "staging digest mismatch " + name)
        q.execute(sql.SQL("CREATE UNIQUE INDEX ON {} ({})").format(m.ident(table), columns(keys)))
        q.execute(sql.SQL("ANALYZE {}").format(m.ident(table)))
    incoming = m.ident(data)
    target = m.ident(name)
    key_table = m.ident(lookup)
    q.execute(
        sql.SQL("SELECT 1 FROM {} s WHERE NOT EXISTS(SELECT FROM {} k WHERE {}) LIMIT 1").format(
            incoming, key_table, join_on(keys, "s", "k")
        )
    )
    m.require(not q.fetchone(), "unexpected staged key " + name)
    query = subset(name, keys, sql.SQL("SELECT * FROM {}").format(key_table))

    def scan():
        digest = m.RowDigest()
        stream(q, query, digest)
        return digest.result()

    old = scan()
    deleted = inserted = 0
    if old != expected:
        # Remove only deleted or materially changed rows. Deleting the whole
        # changed set before inserting also permits swaps of alternate keys.
        q.execute(
            sql.SQL(
                """DELETE FROM ONLY {} d USING {} k WHERE {} AND NOT EXISTS
            (SELECT FROM {} s WHERE {} AND pg_catalog.record_send(d)=pg_catalog.record_send(s))"""
            ).format(target, key_table, join_on(keys, "d", "k"), incoming, join_on(keys, "d", "s"))
        )
        deleted = q.rowcount
        q.execute(
            sql.SQL(
                """INSERT INTO {} OVERRIDING SYSTEM VALUE SELECT s.* FROM {} s
                       WHERE NOT EXISTS (SELECT FROM ONLY {} d WHERE {})"""
            ).format(target, incoming, target, join_on(keys, "d", "s"))
        )
        inserted = q.rowcount
    m.require(
        old[0] + inserted - deleted == expected[0] and scan() == expected,
        "published key set mismatch " + name,
    )
    q.execute(sql.SQL("DROP TABLE {}").format(key_table))
    return delta_digest(prior["digests"][name], old, expected), dict(
        keys=touched[0],
        removed=deleted,
        inserted=inserted,
        rows=expected[0],
        bytes=expected[1] + touched[1],
    )


def publish_complete(q, name, job, prior, referenced):
    """Fallback for rebuilds, unkeyed tables and materialized snapshots."""
    expected = m.merge(job["changes"][name])
    mv = prior["tokens"][name][0] == "m"
    destination = m.ident(m.snapshot_table(name) if mv else name)
    incoming = m.ident(m.incoming_table(name))
    keys = prior.get("tracker", {}).get("keys", {}).get(name)
    mode = "snapshot"
    if expected == prior["digests"][name]:
        mode = "identical"
    elif keys and expected[1] >= 48 * 1024**2:
        # Full reconciliation after TRUNCATE or a requested full scan. Staged
        # input is complete here; never use NOT MATCHED BY SOURCE for deltas.
        q.execute(
            """SELECT attname,attidentity FROM pg_attribute WHERE attrelid=to_regclass(%s)
                      AND attnum>0 AND NOT attisdropped ORDER BY attnum""",
            (name,),
        )
        fields = q.fetchall()
        if not any(identity for _, identity in fields):
            names = [col for col, _ in fields]
            assignments = sql.SQL(",").join(
                sql.SQL("{}=s.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in names
            )
            q.execute("SET LOCAL work_mem='96MB'")
            q.execute(
                sql.SQL(
                    """MERGE INTO ONLY {} d USING {} s ON {}
              WHEN MATCHED AND record_send(d) IS DISTINCT FROM record_send(s) THEN UPDATE SET {}
              WHEN NOT MATCHED BY SOURCE THEN DELETE
              WHEN NOT MATCHED BY TARGET THEN INSERT ({}) VALUES ({})"""
                ).format(
                    destination,
                    incoming,
                    join_on(keys, "d", "s"),
                    assignments,
                    columns(names),
                    columns(names, "s"),
                )
            )
            q.execute("SET LOCAL work_mem=DEFAULT")
            mode = "reconcile"
    if mode == "snapshot":
        clear = "DELETE FROM ONLY {}" if name in referenced else "TRUNCATE ONLY {}"
        q.execute(sql.SQL(clear).format(destination))
        q.execute(
            sql.SQL("INSERT INTO {} OVERRIDING SYSTEM VALUE SELECT * FROM {}").format(
                destination, incoming
            )
        )
        m.require(q.rowcount == expected[0], "staged row count mismatch " + name)
        if mv:
            q.execute(sql.SQL("REFRESH MATERIALIZED VIEW {}").format(m.ident(name)))
    m.require(m.fingerprint(q, name) == expected, "published content mismatch " + name)
    return expected, dict(mode=mode, rows=expected[0], bytes=expected[1])
