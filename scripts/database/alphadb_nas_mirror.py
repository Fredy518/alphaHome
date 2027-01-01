"""Resumable, one-way AlphaDB snapshot mirror. Never bootstraps a new target.

A local REPEATABLE READ export is durable before the first data part is sent.
Only the inactive staging tables are filled across network interruptions.
The active tables and the new generation receipt commit in one transaction.
"""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager, nullcontext
import datetime as dt
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import time
import uuid
from urllib.parse import urlsplit, unquote

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json

# Keep the CLI and imported test/maintenance entry points on the same module.
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    __package__ = "scripts.database"
if __name__ == "__main__":
    from scripts.database.alphadb_nas_mirror import main as cli

    sys.exit(cli())

from . import alphadb_mirror_delta as delta
from . import alphadb_transfer_policy as policy


PROFILE = Path.home() / ".alphahome" / "nas_mirror.json"
PART_SIZE = 128 * 1024**2
LOCK_ID = 6165343683388
# PostgreSQL text COPY escapes newlines occurring inside a value.
# Preserve multiplicity and compare independent of heap insertion order.
MASK = (1 << 256) - 1


class Blocked(Exception):
    """Safe operator-facing reason, without driver error text or credentials."""


class MirrorBusy(Blocked):
    """A different session owns the target's advisory lock."""


class RelayUnavailable(Exception):
    """Temporary connection loss; retry with a fresh, fully verified tunnel."""


def require(condition, reason):
    if not condition:
        raise Blocked(reason)


def timestamp():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def publish_file(path, value):
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf8") as stream:
        json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)


def ident(name):
    require(re.fullmatch(r"[a-zA-Z_][\w]*\.[a-zA-Z_][\w]*", name), "unexpected relation name")
    return sql.Identifier(*name.split("."))


def digest_name(name):
    return hashlib.sha256(name.encode()).hexdigest()[:20]


def snapshot_table(name):
    return "ah_mirror.snap_" + digest_name(name)


def incoming_table(name):
    return "ah_mirror.in_" + digest_name(name)


def merge(parts):
    rows, size, signature = 0, 0, 0
    for n, length, digest in parts:
        rows += n
        size += length
        signature += int(digest, 16)
    return [rows, size, format(signature & MASK, "064x")]


class RowDigest:
    def __init__(self):
        self.n = self.size = self.total = 0
        self.tail = b""

    def write(self, data):
        self.size += len(data)
        if not self.tail and data.endswith(b"\n") and data.count(b"\n") == 1:
            self.total += int.from_bytes(hashlib.sha256(data).digest(), "big")
            self.n += 1
            return
        rows = (self.tail + data).split(b"\n")
        self.tail = rows.pop()
        self.n += len(rows)
        self.total += sum(
            int.from_bytes(hashlib.sha256(row + b"\n").digest(), "big") for row in rows
        )

    def result(self):
        require(not self.tail, "truncated COPY row")
        return [self.n, self.size, format(self.total & MASK, "064x")]


class PartWriter:
    def __init__(self, directory, limit=PART_SIZE):
        self.directory = directory
        self.directory.mkdir()
        self.limit = limit
        self.parts = []
        self.file = None
        self.digest = RowDigest()

    def finish_part(self):
        if self.file:
            self.file.close()
            self.file = None
            self.parts.append(self.digest.result())
            self.digest = RowDigest()

    def write(self, data):
        if not self.file:
            self.file = gzip.open(
                self.directory / f"{len(self.parts):06d}.gz", "wb", compresslevel=1
            )
        self.file.write(data)
        self.digest.write(data)
        if self.digest.size >= self.limit and not self.digest.tail:
            self.finish_part()


def copy_settings(q):
    q.execute(
        """SET LOCAL timezone='Asia/Shanghai';
        SET LOCAL DateStyle='ISO, MDY'; SET LOCAL IntervalStyle='postgres';
        SET LOCAL extra_float_digits=3; SET LOCAL bytea_output='hex';
        SET LOCAL max_parallel_workers_per_gather=0; SET LOCAL synchronize_seqscans=off"""
    )


def copy_to(q, name, sink):
    q.copy_expert(sql.SQL("COPY (SELECT * FROM ONLY {}) TO STDOUT").format(ident(name)), sink)


def fingerprint(q, name):
    sink = RowDigest()
    copy_to(q, name, sink)
    return sink.result()


def connection(profile, side, *, writable=False):
    target = side == "target"
    require(target or not writable, "source is read only")
    require(
        not any(os.getenv(key) for key in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE")),
        "libpq endpoint overrides are not supported",
    )
    require(
        (profile["source"]["cluster"], profile["source"]["oid"])
        != (profile["target"]["cluster"], profile["target"]["oid"]),
        "identical endpoints",
    )
    url = (
        os.environ.get("NASPG_URL", "").strip()
        if target
        else read(Path.home() / ".alphahome" / "config.json")["database"]["url"]
    )
    u = urlsplit(url)
    expected = profile[side]
    require(
        u.scheme in ("postgres", "postgresql")
        and not u.query
        and not u.fragment
        and u.hostname == expected["host"]
        and (u.port or 5432) == expected["port"]
        and u.path == "/" + expected["database"],
        "endpoint does not match enrolled database",
    )
    if not target:
        require(u.hostname in ("localhost", "127.0.0.1", "::1"), "non-local source")
    host, port = u.hostname, u.port or 5432
    if target:
        from .alphadb_mirror_route import Forwarded

        if isinstance(profile, Forwarded):
            host, port = profile.destination()
    c = psycopg2.connect(
        host=host,
        port=port,
        user=unquote(u.username),
        password=unquote(u.password),
        dbname=expected["database"],
        connect_timeout=8,
        application_name="alphahome_mirror",
        options="-c default_transaction_read_only=on -c lock_timeout=5000 "
        "-c statement_timeout=14400000 -c timezone=Asia/Shanghai"
        + (" -c alphahome.mirror_source=on" if not target else ""),
    )
    try:
        c.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with c.cursor() as q:
            q.execute(
                """SELECT system_identifier::text,d.oid,pg_is_in_recovery(),
                         current_setting('transaction_read_only')
                         FROM pg_control_system(),pg_database d WHERE datname=current_database()"""
            )
            require(
                q.fetchone() == (expected["cluster"], expected["oid"], False, "on"),
                "database identity or access mode changed",
            )
        c.rollback()
        if writable:
            c.set_session(readonly=False, isolation_level="READ COMMITTED")
        return c
    except Exception:
        c.close()
        raise


# Laptop-only data has independent, versioned storage. Keep every enrolled object
# and everything on the target inside the existing schema and drift checks.
SOURCE_SCOPE = """AND NOT (
    coalesce(current_setting('alphahome.mirror_source',true),'')='on'
    AND nspname IN ('overseas_local','jkp_personal')
    AND coalesce(obj_description(n.oid,'pg_namespace'),'')='alphahome:laptop-only:v1'
)"""


def schema_signature(q):
    # DDL changes require review. Never replicate arbitrary DDL, roles or extension code.
    q.execute(
        f"""WITH space AS (
       SELECT oid,nspname FROM pg_namespace n WHERE nspname !~ '^pg_'
        AND nspname NOT IN ('information_schema','ah_mirror','ah_queries')
        {SOURCE_SCOPE}
    ), rel AS (
       SELECT c.oid,nspname||'.'||relname AS name,relkind,relispartition,relpartbound
       FROM pg_class c JOIN space s ON s.oid=c.relnamespace
       WHERE relkind IN ('r','m','p','v','S','f')
    )
    SELECT name,relkind::text,COALESCE(
       (SELECT string_agg(concat_ws(':',attname,format_type(atttypid,atttypmod),
               attnotnull,attidentity,attgenerated,pg_get_expr(adbin,adrelid)),',' ORDER BY attnum)
          FROM pg_attribute a LEFT JOIN pg_attrdef d ON (attrelid,attnum)=(adrelid,adnum)
          WHERE attrelid=r.oid AND attnum>0 AND NOT attisdropped),''),
       CASE WHEN relkind IN ('m','v') THEN pg_get_viewdef(oid,false)
            WHEN relispartition THEN pg_get_expr(relpartbound,oid) END
       FROM rel r
    UNION ALL SELECT name,'constraint',conname,pg_get_constraintdef(c.oid)
       FROM pg_constraint c JOIN rel r ON r.oid=conrelid
    UNION ALL SELECT name,'index',indisvalid::text,pg_get_indexdef(indexrelid)
       FROM pg_index JOIN rel ON oid=indrelid
    UNION ALL SELECT name,'trigger',tgenabled::text,pg_get_triggerdef(t.oid)
       FROM pg_trigger t JOIN rel r ON r.oid=tgrelid WHERE NOT tgisinternal
    UNION ALL SELECT nspname,'routine',proname,pg_get_functiondef(p.oid)
       FROM pg_proc p JOIN space s ON s.oid=pronamespace WHERE prokind IN ('f','p')
    """
    )
    rows = sorted(json.dumps(row, ensure_ascii=False) for row in q.fetchall())
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False).encode()).hexdigest()


def tokens(q):
    q.execute(
        f"""SELECT nspname||'.'||c.relname,c.relkind,c.oid,pg_relation_filenode(c.oid),
                 COALESCE(s.n_tup_ins,0),COALESCE(s.n_tup_upd,0),COALESCE(s.n_tup_del,0)
                 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                 LEFT JOIN pg_stat_all_tables s ON s.relid=c.oid
                 WHERE c.relkind IN ('r','m') AND nspname !~ '^pg_'
                 AND nspname NOT IN ('information_schema','ah_mirror','ah_queries')
                 {SOURCE_SCOPE}
                 ORDER BY 1"""
    )
    return {r[0]: list(r[1:]) for r in q.fetchall()}


def sequences(q):
    q.execute(
        f"""SELECT nspname||'.'||relname FROM pg_class c
                 JOIN pg_namespace n ON n.oid=c.relnamespace
                 WHERE c.relkind='S' AND nspname !~ '^pg_'
                 AND nspname NOT IN ('information_schema','ah_mirror','ah_queries')
                 {SOURCE_SCOPE}
                 ORDER BY 1"""
    )
    result = {}
    for (name,) in q.fetchall():
        q.execute(sql.SQL("SELECT last_value,is_called FROM {}").format(ident(name)))
        result[name] = list(q.fetchone())
    return result


def set_sequences(q, values):
    for name, (value, called) in values.items():
        q.execute("SELECT pg_catalog.setval(%s::regclass,%s,%s)", (name, value, called))


def state(q):
    q.execute("SELECT details FROM ah_mirror.control WHERE singleton")
    r = q.fetchone()
    require(r and r[0].get("format") == 1, "no mirror receipt")
    return r[0]


def ensure_shapes(q, prior, side):
    policy.check_manifest(prior)
    if side == "source":
        policy.private_schemas(q)
    require(prior[side + "_shape"] == schema_signature(q), side + " schema drift")
    if "tracker" in prior:
        require(delta.protection_hash(q, side) == prior["tracker"][side], side + " tracker drift")


def audit_target(q, prior):
    """Treat counters as change hints only. Check actual rows before accepting drift."""
    current = tokens(q)
    if "tracker" in prior:
        delta.check_guard(q)
    copy_settings(q)
    for name, stamp in prior.get("target_tokens", {}).items():
        if name in prior["digests"] and current.get(name) != stamp:
            require(
                fingerprint(q, name) == prior["digests"][name], "independent target change " + name
            )
    return current


@contextmanager
def locked_target(profile):
    with closing(connection(profile, "target", writable=True)) as c:
        with c.cursor() as q:
            q.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,))
            if not q.fetchone()[0]:
                raise MirrorBusy("another mirror run is active")
            q.execute(
                "SELECT count(*) FROM pg_subscription WHERE subdbid="
                "(SELECT oid FROM pg_database WHERE datname=current_database())"
            )
            require(q.fetchone()[0] == 0, "target subscription detected")
            c.commit()
        yield c


def initialize(q, baseline):
    # Called once by the baseline installer, only on the checked build database.
    q.execute(
        """CREATE TABLE ah_mirror.control (
        singleton boolean PRIMARY KEY CHECK(singleton), details jsonb NOT NULL);
        CREATE TABLE ah_mirror.parts (
        job text NOT NULL, name text NOT NULL, ordinal integer NOT NULL,
        info jsonb NOT NULL, PRIMARY KEY(job,name,ordinal))"""
    )
    q.execute("INSERT INTO ah_mirror.control VALUES (true,%s)", (Json(baseline),))


def export_job(q, prior, root, full=False):
    copy_settings(q)
    ensure_shapes(q, prior, "source")
    current = tokens(q)
    require(current.keys() == prior["tokens"].keys(), "source relation set changed")
    seq = sequences(q)
    require(seq.keys() == prior["sequences"].keys(), "source sequences changed")
    q.execute("SELECT stats_reset::text FROM pg_stat_database WHERE datname=current_database()")
    reset = q.fetchone()[0]
    full = full or reset != prior.get("stats_reset")
    dirty = delta.dirty(q, prior)
    changed = [
        name for name in current if full or name in dirty or current[name] != prior["tokens"][name]
    ]
    if not changed and seq == prior["sequences"]:
        return None
    tracked = prior.get("tracker", {}).get("keys", {})
    job = dict(
        job=uuid.uuid4().hex,
        parent=prior["generation"],
        started=timestamp(),
        tokens=current,
        sequences=seq,
        stats_reset=reset,
        changes={},
        keys={},
        keyparts={},
        metrics={},
    )
    if dirty:
        q.execute("SELECT pg_current_snapshot()::text")
        job.update(snapshot=q.fetchone()[0], source_guard=prior["tracker"]["source"])
    folder = root / job["job"]
    folder.mkdir()
    try:
        for name in changed:
            start = time.monotonic()
            require(shutil.disk_usage(root).free > 5 * 1024**3, "insufficient spool space")
            if (
                name in tracked
                and not full
                and current[name][:3] == prior["tokens"][name][:3]
                and not dirty.get(name)
            ):
                if name not in dirty:
                    # Counters include rolled-back DML and no-op updates.
                    job["metrics"][name] = {"mode": "counter-only"}
                    continue
                keys = tracked[name]
                key_sql = delta.key_query(name, keys, current[name][1])
                job["keys"][name] = keys
                job["keyparts"][name] = delta.write_part(
                    q, folder, delta.KEY_PREFIX + name, key_sql
                )
                rows = delta.write_part(q, folder, name, delta.subset(name, keys, key_sql))
                mode = "delta"
            else:
                query = sql.SQL("SELECT * FROM ONLY {}").format(ident(name))
                rows = delta.write_part(q, folder, name, query)
                if merge(rows) == prior["digests"][name]:
                    job["metrics"][name] = dict(
                        mode="identical", export_s=round(time.monotonic() - start, 3)
                    )
                    continue
                mode = "snapshot"
            job["changes"][name] = rows
            job["metrics"][name] = dict(mode=mode, export_s=round(time.monotonic() - start, 3))
        if "tracker" in prior:
            job["manifest_digest"] = manifest_digest(job)
        publish_file(root / "pending.json", job)
    except BaseException:
        if not (root / "pending.json").exists():
            shutil.rmtree(folder)
        raise
    return job


class PartReader:
    def __init__(self, fp):
        self.fp = fp
        self.digest = RowDigest()

    def read(self, size):
        data = self.fp.read(size)
        self.digest.write(data)
        return data


def upload(c, root, job, prior):
    with c.cursor() as q:
        ensure_shapes(q, prior, "target")
        require(job["parent"] == prior["generation"], "stale export")
        validate_job(job, prior)
        entries = {delta.KEY_PREFIX + k: v for k, v in job.get("keyparts", {}).items()}
        entries.update(job["changes"])
        q.execute("SELECT job,name,ordinal,info FROM ah_mirror.parts")
        existing = {}
        for batch, table, index, info in q.fetchall():
            require(batch == job["job"] and table in entries, "unrelated pending transfer")
            existing.setdefault(table, {})[index] = info
        c.commit()
        for name, parts in entries.items():
            started = time.monotonic()
            incoming = ident(incoming_table(name))
            completed = existing.get(name, {})
            if -1 not in completed:
                require(not completed, "missing table receipt")
                delta.stage(q, name, job)
                q.execute(
                    "INSERT INTO ah_mirror.parts VALUES (%s,%s,-1,%s)",
                    (job["job"], name, Json(merge(parts))),
                )
                c.commit()
            else:
                require(completed[-1] == merge(parts), "changed pending digest")
            for index, info in enumerate(parts):
                if index in completed:
                    require(completed[index] == info, "changed part")
                    continue
                copy_settings(q)
                path = root / job["job"] / digest_name(name) / f"{index:06d}.gz"
                with gzip.open(path, "rb") as f:
                    reader = PartReader(f)
                    q.copy_expert(
                        sql.SQL("COPY {} FROM STDIN").format(incoming), reader, size=262144
                    )
                    require(
                        q.rowcount == info[0] and reader.digest.result() == info, "bad COPY part"
                    )
                q.execute(
                    "INSERT INTO ah_mirror.parts VALUES (%s,%s,%s,%s)",
                    (job["job"], name, index, Json(info)),
                )
                c.commit()
            table = name.removeprefix(delta.KEY_PREFIX)
            data = job.setdefault("metrics", {}).setdefault(table, {})
            data["upload_s"] = round(data.get("upload_s", 0) + time.monotonic() - started, 3)
            data["parts_reused"] = data.get("parts_reused", 0) + sum(i >= 0 for i in completed)


def apply(c, prior, job):
    """Caller holds the target advisory lock. DML, checks and receipt are atomic."""
    with c.cursor() as q:
        copy_settings(q)
        ensure_shapes(q, prior, "target")
        require(state(q)["generation"] == job["parent"], "target generation changed")
        active = sorted(job["changes"])
        q.execute(
            """SELECT DISTINCT nspname||'.'||relname FROM pg_constraint
                     JOIN pg_class ON confrelid=pg_class.oid
                     JOIN pg_namespace n ON n.oid=relnamespace WHERE contype='f'"""
        )
        referenced = {r[0] for r in q.fetchall()}
        # Lock once in stable order, before comparing the old data. Never erase
        # independent edits, even if the source changed the same table.
        for name in active:
            if prior["tokens"][name][0] == "r":
                q.execute(
                    sql.SQL("LOCK TABLE ONLY {} IN SHARE ROW EXCLUSIVE MODE").format(ident(name))
                )
        if "tracker" in prior:
            delta.check_guard(q)
        for name in active:
            if name not in job.get("keys", {}):
                require(
                    fingerprint(q, name) == prior["digests"][name],
                    "independent target change " + name,
                )
        q.execute("SET LOCAL session_replication_role=replica")
        updated = dict(prior["digests"])
        for name in active:
            start = time.monotonic()
            if name in job.get("keys", {}):
                digest, stats = delta.publish_delta(q, name, job, prior)
            else:
                digest, stats = delta.publish_complete(q, name, job, prior, referenced)
            updated[name] = digest
            job.setdefault("metrics", {}).setdefault(name, {}).update(
                stats, apply_s=round(time.monotonic() - start, 3)
            )
            q.execute(sql.SQL("DROP TABLE {}").format(ident(incoming_table(name))))
        q.execute("SET LOCAL session_replication_role=origin")
        q.execute("DELETE FROM ah_mirror.parts WHERE job=%s", (job["job"],))
        receipt = dict(
            prior,
            generation=job["job"],
            tokens=job["tokens"],
            digests=updated,
            sequences=job["sequences"],
            stats_reset=job["stats_reset"],
            captured=job["started"],
            applied=timestamp(),
            changed=len(active),
            snapshot=job.get("snapshot"),
            last_metrics=job.get("metrics", {}),
        )
        q.execute("UPDATE ah_mirror.control SET details=%s WHERE singleton", (Json(receipt),))
        # PostgreSQL setval is non-transactional. Run it last and replay the
        # same pending values if the transaction did not commit.
        seq_now = sequences(q)
        for name, value in job["sequences"].items():
            require(
                seq_now.get(name) in (prior["sequences"][name], value), "target sequence changed"
            )
        set_sequences(q, job["sequences"])
        q.execute("SELECT pg_stat_force_next_flush()")
    c.commit()


def readback(c, job):
    with c.cursor() as q:
        receipt = state(q)
        require(
            receipt["generation"] == job["job"] and receipt.get("snapshot") == job.get("snapshot"),
            "commit not yet confirmed",
        )
        job["metrics"] = receipt.get("last_metrics", job.get("metrics", {}))
        seq = sequences(q)
        require(
            all(seq.get(n) == x for n, x in job["sequences"].items()), "sequence readback failed"
        )
        q.execute("SELECT count(*) FROM ah_mirror.parts")
        require(q.fetchone()[0] == 0, "unfinished parts")
        # Read fresh counters after commit. The rows were verified in apply().
        # If there was a disconnect, independently verify any counter changes.
        if "tracker" in receipt and job.get("confirmed_here"):
            delta.check_guard(q)
            current = tokens(q)
            copy_settings(q)
            for name, stamp in receipt["target_tokens"].items():
                if (
                    name not in job["changes"]
                    and name in receipt["digests"]
                    and current.get(name) != stamp
                ):
                    require(
                        fingerprint(q, name) == receipt["digests"][name],
                        "independent target change " + name,
                    )
            receipt["target_tokens"] = current
        else:
            receipt["target_tokens"] = audit_target(q, receipt)
        q.execute("UPDATE ah_mirror.control SET details=%s WHERE singleton", (Json(receipt),))
    c.commit()


def clear_job(root, job):
    require(re.fullmatch("[a-f0-9]{32}", job["job"]), "invalid job id")
    path = root / job["job"]
    require(path.resolve().parent == root.resolve(), "spool link")
    (root / "pending.json").unlink()
    if path.is_dir():
        shutil.rmtree(path)


def manifest_digest(job):
    payload = {k: v for k, v in job.items() if k != "manifest_digest"}
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def validate_job(job, prior):
    policy.check_manifest(prior)
    policy.check_manifest(job)
    if "tracker" in prior:
        require(job.get("manifest_digest") == manifest_digest(job), "damaged pending manifest")
    require(re.fullmatch("[a-f0-9]{32}", job["job"]), "invalid pending id")
    require(
        job["tokens"].keys() == prior["tokens"].keys()
        and job["sequences"].keys() == prior["sequences"].keys(),
        "pending object set changed",
    )
    require(
        job["job"] == prior["generation"] or job["parent"] == prior["generation"],
        "orphan pending generation",
    )
    require(job["changes"].keys() <= prior["tokens"].keys(), "unknown relation in export")
    keys = job.get("keys", {})
    require(
        keys.keys() == job.get("keyparts", {}).keys() and keys.keys() <= job["changes"].keys(),
        "invalid incremental key list",
    )
    require(
        all(prior.get("tracker", {}).get("keys", {}).get(n) == k for n, k in keys.items()),
        "unrecognized key definition",
    )


def sync(profile, full=False):
    root = Path(profile["spool"])
    root.mkdir(parents=True, exist_ok=True)
    pending = root / "pending.json"
    changed = resumed = 0
    summary = {}
    with locked_target(profile) as target:
        # Finish an interrupted generation first, then check for newer source changes.
        for _ in range(2):
            with target.cursor() as q:
                prior = state(q)
                ensure_shapes(q, prior, "target")
                audit_target(q, prior)
            target.commit()
            if pending.exists():
                job = read(pending)
                job.pop("confirmed_here", None)
                with closing(connection(profile, "source")) as src, src.cursor() as sq:
                    ensure_shapes(sq, prior, "source")
                validate_job(job, prior)
                resumed += 1
            else:
                with closing(connection(profile, "source")) as source, source.cursor() as sq:
                    job = export_job(sq, prior, root, full)
                if not job:
                    return dict(
                        status="current",
                        generation=prior["generation"],
                        captured=prior["captured"],
                        changed=changed,
                        resumed=resumed,
                        **summary,
                    )
            if job["job"] != prior["generation"]:
                policy.check_manifest(job)
                upload(target, root, job, prior)
                apply(target, prior, job)
                job["confirmed_here"] = True
            readback(target, job)
            delta.acknowledge(profile, job)
            metrics = job.get("metrics", {})
            summary = dict(
                delta_tables=len(job.get("keys", {})),
                rows=sum(merge(v)[0] for v in job["changes"].values()),
                bytes=sum(
                    merge(v)[1]
                    for v in list(job["changes"].values()) + list(job.get("keyparts", {}).values())
                ),
                affected_keys=sum(merge(v)[0] for v in job.get("keyparts", {}).values()),
            )
            publish_file(
                root / ("metrics-" + job["job"] + ".json"), dict(summary=summary, tables=metrics)
            )
            clear_job(root, job)
            changed += len(job["changes"])
            if not resumed:
                break
    return dict(
        status="applied",
        generation=job["job"],
        captured=job["started"],
        changed=changed,
        resumed=resumed,
        **summary,
    )


def inspect(profile, verify=False, *, parallel=False):
    with (
        closing(connection(profile, "target")) as dest,
        dest.cursor() as q,
        closing(connection(profile, "source")) as source,
        source.cursor() as sq,
    ):
        for cursor in (sq, q):
            copy_settings(cursor)
        prior = state(q)
        ensure_shapes(q, prior, "target")
        ensure_shapes(sq, prior, "source")
        if not verify:
            audit_target(q, prior)
        else:
            if "tracker" in prior:
                delta.check_guard(q)
            delta.check_exclusive(q, prior)
        current = tokens(sq)
        require(
            current.keys() == prior["tokens"].keys() == prior["digests"].keys(),
            "unexpected verification scope",
        )
        dirty = delta.dirty(sq, prior)
        changed = [n for n in current if current[n] != prior["tokens"].get(n) or n in dirty]
        seq, seq_target = sequences(sq), sequences(q)
        q.execute("SELECT count(*) FILTER (WHERE ordinal>=0),count(*) FROM ah_mirror.parts")
        parts, markers = q.fetchone()
        mismatch = []
        checked = 0
        if verify and parallel and len(current) >= 8:
            from .alphadb_mirror_maintenance import parallel_scan

            mismatch = parallel_scan(profile, sq, q, prior["digests"])
            checked = len(current)
        elif verify:
            for name in sorted(current):
                a, b = fingerprint(sq, name), fingerprint(q, name)
                if a != b or b != prior["digests"].get(name):
                    mismatch.append(name)
                checked += 1
        seq_ok = seq == prior["sequences"] and all(seq_target.get(n) == x for n, x in seq.items())
        pending = (Path(profile["spool"]) / "pending.json").exists()
        ready = not (changed or mismatch or markers or pending) and seq_ok
        return dict(
            status="verified" if verify and ready else "current" if ready else "difference",
            generation=prior["generation"],
            captured=prior["captured"],
            applied=prior["applied"],
            changed=len(changed),
            mismatches=mismatch,
            checked=checked,
            sequences_equal=seq_ok,
            pending=pending,
            parts=parts,
            stage_receipts=markers,
            tracked=len(prior.get("tracker", {}).get("keys", {})),
            dirty_tables=len(dirty),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    from . import alphadb_mirror_maintenance as maintenance
    from .alphadb_mirror_route import tunnel

    parser.add_argument("--tailscale", action="store_true", help="Use the pinned desktop relay")

    parser.add_argument(
        "action",
        choices=[
            "status",
            "run",
            "verify",
            "full",
            "enable-delta",
            "scheduled",
            "daily",
            "monthly",
            "weekly",
        ],
    )
    args = parser.parse_args()
    profile = read(PROFILE)
    root = Path(profile["spool"])
    result = {"at": timestamp(), "action": args.action}
    try:
        if args.tailscale:
            result["route"] = "tailscale_ssh"
            require(args.action in ("status", "run", "daily", "scheduled"),
                    "this operation needs the enrolled LAN route")
        with (tunnel(profile) if args.tailscale else nullcontext(profile)) as connected:
            if args.action == "scheduled":
                result.update(maintenance.scheduled(connected))
            elif args.action in ("daily", "weekly", "monthly"):
                report = maintenance.check(connected, args.action)
                result.update(
                    status=report["status"], checked=report.get("checked", report.get("objects"))
                )
            elif args.action == "enable-delta":
                result.update(delta.enable(connected))
            elif args.action in ("run", "full"):
                result.update(sync(connected, full=args.action == "full"))
            else:
                result.update(inspect(connected, args.action == "verify", parallel=True))
        code = 0 if result["status"] != "difference" else 2
    except (Blocked, policy.TransferBlocked) as exc:
        result.update(status="blocked", reason=str(exc))
        code = 2
    except (RelayUnavailable, psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
        result.update(
            status="retry", error=type(exc).__name__, sqlstate=getattr(exc, "pgcode", None)
        )
        code = 3
    except Exception as exc:
        result.update(
            status="error", error=type(exc).__name__, sqlstate=getattr(exc, "pgcode", None)
        )
        code = 1
    result["ended"] = timestamp()
    print(json.dumps(result, ensure_ascii=True))
    if args.action not in ("verify", "status"):
        with (root / "history.jsonl").open("a", encoding="utf8") as stream:
            stream.write(json.dumps(result, ensure_ascii=True) + "\n")
        if code or args.action == "scheduled":
            publish_file(root / "alert.json", dict(active=bool(code), code=code, **result))
    return code
