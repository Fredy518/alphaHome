"""Checks and independent local archives for the enrolled AlphaDB mirror."""

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta
import gzip
import hashlib
import io
import json
import multiprocessing
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
import uuid

from psycopg2 import sql

from . import alphadb_nas_mirror as m
from . import alphadb_transfer_policy as policy

MIB = 1024 * 1024
DAILY_FIELDS = {
    "tushare.stock_daily": "trade_date",
    "tushare.stock_dailybasic": "trade_date",
    "tushare.fund_nav": "nav_date",
    "tushare.fund_share": "trade_date",
    "tushare.fund_daily": "trade_date",
    "features.mv_etf_flow_daily": "trade_date",
    "features.mv_macro_rate_daily": "trade_date",
    "features.mv_stock_daily_enriched": "trade_date",
    "pit.pit_income_quarterly": "ann_date",
    "pit.pit_financial_indicators": "ann_date",
    "factors.p_factor": "calc_date",
    "factors.g_factor": "calc_date",
    "massive.stock_us_daily": "trade_date",
    "fundpos.estimation_run": "valuation_date",
    "fundpos.publication": None,
    "alphahome_admin.production_migration": None,
}


def daily(profile):
    """Compare recent business rows (including values) and the private inventory."""
    started = m.timestamp()
    with (
        closing(m.connection(profile, "source")) as src,
        src.cursor() as sq,
        closing(m.connection(profile, "target")) as dest,
        dest.cursor() as tq,
    ):
        prior = m.state(tq)
        for q, side in ((sq, "source"), (tq, "target")):
            m.copy_settings(q)
            m.ensure_shapes(q, prior, side)
        m.delta.check_exclusive(tq, prior)
        if "tracker" in prior:
            m.delta.check_guard(tq)
        checks = {}
        for name, field in DAILY_FIELDS.items():
            if name not in prior["tokens"]:
                continue
            query = sql.SQL("SELECT * FROM ONLY {}").format(m.ident(name))
            latest = None
            if field:
                sq.execute(
                    sql.SQL("SELECT max({})::date FROM ONLY {}").format(
                        sql.Identifier(field), m.ident(name)
                    )
                )
                latest = sq.fetchone()[0]
                if latest:
                    query += sql.SQL(" WHERE {} >= {}").format(
                        sql.Identifier(field), sql.Literal(latest - timedelta(days=6))
                    )
            a, b = m.RowDigest(), m.RowDigest()
            m.delta.stream(sq, query, a)
            m.delta.stream(tq, query, b)
            m.require(a.result() == b.result(), "daily data difference " + name)
            checks[name] = dict(latest=str(latest) if latest else None, digest=a.result())
        sequences = m.sequences(tq)
        m.require(
            prior["sequences"] == m.sequences(sq)
            and all(sequences.get(k) == v for k, v in prior["sequences"].items()),
            "daily sequence difference",
        )
    return dict(
        at=started,
        ended=m.timestamp(),
        generation=prior["generation"],
        status="verified",
        checked=len(checks),
        checks=checks,
        exclusive=len(prior.get("exclusive", {}).get("digests", {})),
    )


def pg_binary(name):
    # The enrolled Windows host may launch with only the system PATH.
    installed = Path("E:/PostgreSQL/17/bin") / (name + ".exe")
    path = str(installed) if os.name == "nt" and installed.is_file() else shutil.which(name)
    m.require(path is not None, "missing PostgreSQL archive tools")
    return path


def run_pg(cmd, env=None):
    r = subprocess.run(
        [pg_binary(cmd[0]), *cmd[1:]],
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=4 * 3600,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    m.require(r.returncode == 0, cmd[0] + " failed")
    return r.stdout


def sample_restore(profile, archive, name, expected):
    # Never execute SQL from the dump. Extract the selected COPY payload only.
    schema, table = name.split(".")
    raw = run_pg(
        ["pg_restore", "-a", "-n", schema, "-t", table, "--strict-names", "-f", "-", str(archive)]
    )
    payload = raw.replace(b"\r\n", b"\n")
    matches = list(re.finditer(rb"(?m)^COPY ([^ \n]+) \([^\n]*\) FROM stdin;\n", payload))
    m.require(
        len(matches) == 1 and matches[0][1].replace(b'"', b"").decode() == name,
        "unexpected archive sample header",
    )
    start = matches[0].end()
    end = payload.find(b"\\.\n", start)
    m.require(end >= start and payload[end - 1 : end] == b"\n", "missing sample terminator")
    with closing(m.delta.source_writer(profile)) as c, c.cursor() as q:
        m.copy_settings(q)
        q.execute(
            sql.SQL(
                "CREATE TEMP TABLE ah_restore_sample ON COMMIT DROP AS SELECT * FROM ONLY {} WITH NO DATA"
            ).format(m.ident(name))
        )
        q.copy_expert("COPY pg_temp.ah_restore_sample FROM STDIN", io.BytesIO(payload[start:end]))
        m.require(
            m.fingerprint(q, "pg_temp.ah_restore_sample") == expected,
            "archive restore mismatch " + name,
        )
        c.rollback()


def sha_file(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def backup_private(parent, batch, names, snapshot, env):
    """Same snapshot, independent local archive. Never put these files in monthly/."""
    folder = policy.private_folder(parent, batch)
    folder.mkdir(parents=True, exist_ok=False)
    archive = folder / "local-only.dump"
    run_pg([
        "pg_dump", "-w", "-Fc", "-Z", "gzip:1", "--lock-wait-timeout=10s",
        "--snapshot=" + snapshot, *policy.NO_LOGICAL, *("--schema=" + name for name in names),
        "-f", str(archive),
    ], env)
    toc = run_pg(["pg_restore", "--list", str(archive)])
    for name in names:
        for table in ("asset", "edition", "member", "item", "segment"):
            m.require(f" TABLE DATA {name} {table} ".encode() in toc, "local archive incomplete")
    m.require(b" PUBLICATION " not in toc and b" SUBSCRIPTION " not in toc, "unexpected logical configuration")
    result = dict(batch=batch, scope="local_only", schemas=names, bytes=archive.stat().st_size,
                  sha256=sha_file(archive), restore="local restricted use only")
    m.publish_file(folder / "verified.json", result)
    return result["sha256"]


def backup(profile):
    """One consistent directory archive, exact MV results and real COPY restore samples."""
    started = m.timestamp()
    root = Path(profile["spool"])
    with closing(m.connection(profile, "source")) as src, src.cursor() as q:
        q.execute("SELECT pg_try_advisory_lock(%s)", (m.LOCK_ID + 1,))
        m.require(q.fetchone()[0], "archive in progress")
        m.copy_settings(q)
        q.execute("SELECT pg_export_snapshot(),pg_database_size(current_database())")
        snap, size = q.fetchone()
        m.require(
            shutil.disk_usage(root).free > max(5 * 1024**3, size // 3), "insufficient backup space"
        )
        folder = root.parent / "monthly" / (started[:10] + "-" + uuid.uuid4().hex[:10])
        folder.mkdir(parents=True)
        archive = folder / "dump"
        private = policy.private_schemas(q)
        inventory = m.tokens(q)
        policy.check_manifest({"tokens": inventory})
        samples = [
            n
            for n in (
                "tushare.stock_basic",
                "tushare.others_calendar",
                "alphahome_admin.production_migration",
            )
            if n in inventory
        ]
        if not samples:
            q.execute(
                f"""SELECT nspname||'.'||relname FROM pg_class c JOIN pg_namespace n
               ON c.relnamespace=n.oid WHERE relkind='r' AND nspname !~ '^pg_'
               AND nspname NOT IN ('information_schema','ah_mirror','ah_queries')
               {m.SOURCE_SCOPE}
               AND pg_total_relation_size(c.oid)<16*1024*1024 ORDER BY 1 LIMIT 1"""
            )
            samples = [n for n, in q.fetchall()]
        m.require(samples, "no eligible archive restore sample")
        expected = {name: m.fingerprint(q, name) for name in samples}
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.upper().startswith("PG") and k != "NASPG_URL"
        }
        env.update(
            PGUSER=src.info.user,
            PGHOST=src.info.host,
            PGDATABASE=src.info.dbname,
            PGPORT=str(src.info.port),
            PGPASSWORD=src.info.password or "",
            PGCLIENTENCODING="UTF8",
            PGCONNECT_TIMEOUT="8",
            PGOPTIONS="-c default_transaction_read_only=on -c timezone=Asia/Shanghai",
        )
        run_pg(
            [
                "pg_dump",
                "-w",
                "-Fd",
                "-j",
                "3",
                "-Z",
                "gzip:1",
                "--lock-wait-timeout=10s",
                "--snapshot=" + snap,
                *policy.SHARED_DUMP,
                "--exclude-table-data=ah_mirror.dirty",
                "-f",
                str(archive),
            ],
            env,
        )
        listing = run_pg(["pg_restore", "--list", str(archive)])
        policy.check_listing(listing)
        (folder / "toc.list").write_bytes(listing)
        mv = folder / "mv"
        mv.mkdir()
        for name, stamp in inventory.items():
            if stamp[0] == "m":
                with gzip.open(mv / (name + ".gz"), "wb", compresslevel=1) as sink:
                    m.copy_to(q, name, sink)
            else:
                entry = (" TABLE DATA " + name.replace(".", " ") + " ").encode()
                m.require(entry in listing, "table missing from archive " + name)
        for name, digest in expected.items():
            sample_restore(profile, archive, name, digest)
        local_sha = backup_private(root.parent, folder.name, private, snap, env) if private else None
        assets = [f for f in folder.rglob("*") if f.is_file()]
        files = {f.relative_to(folder).as_posix(): sha_file(f) for f in assets}
        m.publish_file(folder / "sha256.json", files)
        result = dict(
            at=started,
            ended=m.timestamp(),
            status="verified",
            path=str(folder),
            files=len(files),
            bytes=sum(f.stat().st_size for f in assets),
            objects=len(inventory),
            mv=sum(v[0] == "m" for v in inventory.values()),
            samples=expected,
            manifest_sha256=sha_file(folder / "sha256.json"),
            scope="shared", local_companion_sha256=local_sha,
        )
        m.publish_file(folder / "verified.json", result)
        m.publish_file(root / "monthly.json", result)
        return result


def _scan_lane(profile, side, snapshot, names, log):
    result = {}
    with (
        closing(m.connection(profile, side)) as c,
        c.cursor() as q,
        log.open("w", encoding="utf8") as stream,
    ):
        q.execute("SET TRANSACTION SNAPSHOT %s", (snapshot,))
        m.copy_settings(q)
        for n in names:
            result[n] = m.fingerprint(q, n)
            print(
                json.dumps(dict(at=m.timestamp(), name=n, digest=result[n])),
                file=stream,
                flush=True,
            )
    return result


def parallel_scan(profile, sq, tq, digests):
    """Two lanes per endpoint. Hold both parent transactions until all imports finish."""
    names = sorted(digests, key=lambda n: -digests[n][1])
    root = Path(profile["spool"])
    workers = {}
    with ProcessPoolExecutor(
        max_workers=4, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        for side, cur in (("source", sq), ("target", tq)):
            cur.execute("SELECT pg_export_snapshot()")
            snapshot = cur.fetchone()[0]
            for lane in (0, 1):
                log = root / f"scan-{side}-{lane}.jsonl"
                workers[side, lane] = pool.submit(
                    _scan_lane, profile, side, snapshot, names[lane::2], log
                )
        data = {
            side: {**workers[side, 0].result(), **workers[side, 1].result()}
            for side in ("source", "target")
        }
    return [n for n in names if not data["source"][n] == data["target"][n] == digests[n]]


def due(root, kind, now, generation=None):
    path = root / (kind + ".json")
    if not path.exists():
        return True
    data = m.read(path)
    if data.get("status") != "verified":
        return True
    last = datetime.fromisoformat(data["ended"])
    if kind == "monthly":
        folder = Path(data["path"])
        if data.get("local_companion_sha256"):
            local = policy.private_folder(root.parent, folder.name)
            if not (local / "local-only.dump").is_file() or not (local / "verified.json").is_file():
                return True
        return (
            last.strftime("%Y-%m") != now.strftime("%Y-%m")
            or not (folder / "verified.json").is_file()
            or not (folder / "dump" / "toc.dat").is_file()
        )
    if kind == "weekly":
        return (now.date() - last.date()).days >= 7
    return last.date() != now.date() or generation != data["generation"]


def check(profile, kind):
    root = Path(profile["spool"])
    started = m.timestamp()
    if kind == "monthly":
        return backup(profile)
    if kind == "daily":
        result = daily(profile)
    else:
        result = m.inspect(profile, verify=True, parallel=True)
        result.update(at=started, ended=m.timestamp())
        m.require(result["status"] == "verified", "weekly verification failed")
    after = m.inspect(profile)
    m.require(
        after["status"] == "current" and after["generation"] == result["generation"],
        "changes during verification; retry after sync",
    )
    m.publish_file(root / (kind + ".json"), result)
    return result


def scheduled(profile):
    from .alphadb_mirror_route import Forwarded

    root = Path(profile["spool"])
    # A manual transfer can overlap the two-hour trigger. Do not report
    # success until we have acquired the same lock and caught up ourselves.
    for attempt in range(121):
        try:
            result = m.sync(profile)
            break
        except m.MirrorBusy:
            if attempt == 120:
                raise
            time.sleep(30)
    if attempt:
        result["lock_retries"] = attempt
    result["checks"] = []
    now = datetime.now().astimezone()
    for kind in ("daily", "weekly", "monthly"):
        if kind == "weekly" and isinstance(profile, Forwarded):
            # The full COPY comparison streams the entire database to the client.
            # Never advance this watermark on an offsite daily check.
            if due(root, kind, now, result["generation"]):
                result["weekly_pending_lan"] = True
            continue
        # Keep the long scans off the daytime publication path, with catch-up
        # after weekends spent away. Backups use the local database only.
        if kind != "daily" and 8 <= now.hour < 20 and now.weekday() < 5:
            continue
        if due(root, kind, now, result["generation"]):
            report = check(profile, kind)
            result["checks"].append(dict(kind=kind, at=report["at"], ended=report["ended"]))
    return result
