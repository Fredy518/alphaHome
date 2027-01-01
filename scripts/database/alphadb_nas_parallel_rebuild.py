#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
AlphaDB 本机 -> NAS 并行基线重建脚本。

流程：
1. 在本机创建 logical replication slot，并导出与该 slot 对齐的 snapshot。
2. 使用 pg_dump directory format + 并行 worker 导出该 snapshot 的整库基线。
3. 校验全量文件，在 NAS 临时库恢复并追平增量，保留原库和订阅。
4. 在同一事务交换库名，核验成功后仅退役原订阅实际绑定的槽。

设计目标：
- 比串行 pg_dump | psql 更快。
- 不再出现“全量快照”和“后续增量”之间的缺口。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import tempfile
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import parse_dsn

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from alphahome.common.config_manager import get_database_url
from alphahome.common.run_models import fingerprint
from scripts.database import alphadb_nas_logical_sync as sync
from scripts.database.alphadb_transfer_policy import check_listing

LOGGER = logging.getLogger("alphadb_nas_parallel_rebuild")

DEFAULT_SLOT = "alphadb_nas_slot"
DEFAULT_SUBSCRIPTION = "alphadb_nas_sub"
DEFAULT_DUMP_JOBS = 8
DEFAULT_RESTORE_JOBS = 6
DEFAULT_COMPRESS_LEVEL = 0
DEFAULT_PROXY_PORT = 0
DEFAULT_DUMP_DIR = Path("D:/alphadb_nas_parallel_dump")
META_FILE = "codex_parallel_rebuild_meta.json"


def setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def open_connection(dsn: str):
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    return conn


@contextmanager
def connection_scope(dsn: str):
    # psycopg2 在 `with conn:` 下会重新进入事务块；这里显式 close，保留 autocommit 语义。
    conn = open_connection(dsn)
    try:
        yield conn
    finally:
        conn.close()


def local_database_url() -> str:
    url = get_database_url()
    if not url:
        raise RuntimeError("未能从 ~/.alphahome/config.json 读取本地 DATABASE_URL")
    return url


def nas_database_url() -> str:
    url = os.environ.get("NASPG_URL")
    if not url:
        raise RuntimeError("环境变量 NASPG_URL 未设置")
    return url.strip()


def replace_database_in_url(url: str, dbname: str) -> str:
    parsed = urlparse(url)
    if not parsed.path or parsed.path == "/":
        raise RuntimeError("URL 未包含数据库名")
    return urlunparse(parsed._replace(path=f"/{dbname}"))


def host_from_url(url: str) -> str:
    parsed = urlparse(url)
    if not parsed.hostname:
        raise RuntimeError("URL 未包含主机名")
    return parsed.hostname


def port_from_url(url: str, default: int = 5432) -> int:
    parsed = urlparse(url)
    return parsed.port or default


def with_replication_param(url: str) -> str:
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query["replication"] = "database"
    return urlunparse(parsed._replace(query=urlencode(query)))


def can_reach(host: str, port: int, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def detect_local_ip_for_target(target_host: str, target_port: int) -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect((target_host, target_port))
        return sock.getsockname()[0]


def resolve_publisher_host(explicit_host: str, nas_url: str) -> str:
    if explicit_host:
        return explicit_host
    return detect_local_ip_for_target(host_from_url(nas_url), port_from_url(nas_url))


def find_pg_binary(name: str) -> str:
    found = shutil.which(name)
    if found:
        return found
    fallback = Path("E:/PostgreSQL/17/bin") / f"{name}.exe"
    if fallback.exists():
        return str(fallback)
    raise RuntimeError(f"未找到 PostgreSQL 可执行文件: {name}")


def validate_names(slot_name: str, subscription_name: str = DEFAULT_SUBSCRIPTION) -> None:
    if not re.fullmatch(r"[a-z0-9_]{1,63}", slot_name):
        raise ValueError("复制槽名称无效")
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,62}", subscription_name):
        raise ValueError("订阅名称无效")


def pg_options(dsn: str) -> dict:
    try:
        options = parse_dsn(dsn)
    except psycopg2.Error:
        raise ValueError("PostgreSQL 连接配置无效") from None
    allowed = {
        "host", "port", "dbname", "user", "password", "sslmode", "sslcert",
        "sslkey", "sslrootcert", "application_name", "connect_timeout", "channel_binding",
    }
    if options.keys() - allowed or not options.get("host") or not options.get("user"):
        raise ValueError("缺少主机、用户或包含不支持的连接参数")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,63}", options.get("dbname", "")):
        raise ValueError("无效的数据库名")
    if any("\r" in v or "\n" in v for v in options.values()):
        raise ValueError("连接参数不允许换行")
    url = urlparse(dsn)
    if (url.scheme not in {"postgres", "postgresql"} or not url.hostname
            or any(k in {"user", "host", "port", "dbname", "password"}
                   for k, _ in parse_qsl(url.query))):
        raise ValueError("数据库目标及身份必须明确指定在 URL 中")
    options.setdefault("port", "5432")
    return options


def source_id(dsn: str) -> str:
    options = pg_options(dsn)
    return fingerprint({key: options[key] for key in ("host", "port", "dbname", "user")})


@contextmanager
def pg_environment(dsn: str):
    options = pg_options(dsn)
    password = options.pop("password", "")
    env = {k: os.environ[k] for k in (
        "PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "HOME", "USERPROFILE",
        "APPDATA", "LOCALAPPDATA", "LANG", "LC_ALL", "LD_LIBRARY_PATH",
    ) if k in os.environ}
    names = {"dbname": "PGDATABASE", "application_name": "PGAPPNAME",
             "channel_binding": "PGCHANNELBINDING"}
    for key, value in options.items():
        env[names.get(key, "PG" + key.upper())] = value
    with tempfile.TemporaryDirectory(prefix="alphahome-pg-") as directory:
        path = Path(directory) / "pgpass"
        env["PGPASSFILE"] = str(path)
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
                       "w", encoding="utf-8", newline="\n") as stream:
            if password:
                escaped = password.replace("\\", "\\\\").replace(":", "\\:")
                stream.write(f"*:*:*:*:{escaped}\n")
        yield env


def run_subprocess(cmd: list[str], *, label: str, dsn: str | None = None,
                   child_env: dict | None = None) -> None:
    LOGGER.info("开始执行 %s", label)
    if dsn is None:
        completed = subprocess.run(cmd, check=False, env=child_env)
    else:
        with pg_environment(dsn) as env:
            completed = subprocess.run(cmd, check=False, env=env)
    if completed.returncode != 0:
        raise RuntimeError(f"{label} 失败，退出码={completed.returncode}")
    LOGGER.info("%s 完成", label)


def write_meta(dump_dir: Path, meta: dict) -> None:
    (dump_dir / META_FILE).write_text(
        json.dumps(meta, ensure_ascii=True, indent=2),
        encoding="utf-8",
    )


def read_meta(dump_dir: Path) -> dict:
    path = dump_dir / META_FILE
    if not path.exists():
        raise RuntimeError(f"缺少 dump 元数据文件: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def get_database_settings(dsn: str) -> dict:
    with connection_scope(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    datname,
                    pg_encoding_to_char(encoding) AS encoding,
                    datcollate,
                    datctype,
                    datlocprovider,
                    datlocale,
                    daticurules
                FROM pg_database
                WHERE datname = current_database()
                """
            )
            row = cur.fetchone()
    if not row:
        raise RuntimeError("无法读取数据库设置")
    return {
        "datname": row[0],
        "encoding": row[1],
        "datcollate": row[2],
        "datctype": row[3],
        "datlocprovider": row[4],
        "datlocale": row[5],
        "daticurules": row[6],
    }


def database_exists(dsn: str) -> bool:
    try:
        with connection_scope(dsn):
            return True
    except psycopg2.OperationalError as exc:
        if 'database "' in str(exc) and '" does not exist' in str(exc):
            return False
        raise


def is_locale_compat_error(exc: psycopg2.Error) -> bool:
    message = str(exc).lower()
    return any(
        needle in message
        for needle in (
            "invalid lc_collate",
            "invalid lc_ctype",
            "invalid locale name",
            "invalid icu locale",
            "could not open collator",
            "locale provider",
            "does not match locale",
            "incompatible locale",
            "cannot use icu",
            "new collation",
            "not supported on this platform",
        )
    )


def cluster_id(dsn: str) -> str:
    """Resolve aliases before any operation that could drop the source."""
    with connection_scope(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT system_identifier::text FROM pg_control_system()")
        return cur.fetchone()[0]


def ensure_slot_absent(local_url: str, slot_name: str) -> None:
    with connection_scope(local_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT active, database = current_database() AND plugin = 'pgoutput'
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                [slot_name],
            )
            row = cur.fetchone()
            if not row:
                return
            if not row[1]:
                raise RuntimeError("拒绝删除其他数据库或插件的复制槽")
            if row[0]:
                raise RuntimeError(f"复制槽 {slot_name!r} 当前为 active，无法重建")
            cur.execute("SELECT pg_drop_replication_slot(%s)", [slot_name])
            LOGGER.info("已删除旧 logical slot: %s", slot_name)


def drop_subscription_if_exists(nas_db_url: str, subscription_name: str) -> None:
    if not database_exists(nas_db_url):
        LOGGER.info("NAS 目标数据库不存在，跳过删除旧 subscription")
        return
    with connection_scope(nas_db_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_subscription WHERE subname = %s AND subdbid = (SELECT oid FROM pg_database WHERE datname=current_database())",
                [subscription_name],
            )
            if not cur.fetchone():
                return
            name = sql.Identifier(subscription_name)
            cur.execute(sql.SQL("ALTER SUBSCRIPTION {} DISABLE").format(name))
            cur.execute(sql.SQL("ALTER SUBSCRIPTION {} SET (slot_name = NONE)").format(name))
            cur.execute(sql.SQL("DROP SUBSCRIPTION {}").format(name))
            LOGGER.info("已删除旧 subscription: %s", subscription_name)


def make_build_slot_name(base_slot: str) -> str:
    suffix = f"_build_{secrets.token_hex(4)}"
    prefix = base_slot[: 63 - len(suffix)].rstrip("_")
    candidate = f"{prefix}{suffix}"
    if candidate == base_slot:
        candidate = f"b_{secrets.token_hex(4)}{suffix}"[:63]
    validate_names(candidate)
    return candidate


def slot_exists(local_url: str, slot_name: str) -> bool:
    with connection_scope(local_url) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s",
            [slot_name],
        )
        return cur.fetchone() is not None


def drop_slot_if_exists(
    local_url: str, slot_name: str, *, wait_seconds: float = 0.0
) -> None:
    deadline = time.monotonic() + max(0.0, wait_seconds)
    while True:
        with connection_scope(local_url) as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT active, database = current_database() AND plugin = 'pgoutput'
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                [slot_name],
            )
            row = cur.fetchone()
            if not row:
                return
            if not row[1]:
                raise RuntimeError("拒绝删除其他数据库或插件的复制槽")
            if not row[0]:
                cur.execute("SELECT pg_drop_replication_slot(%s)", [slot_name])
                LOGGER.info("已删除 logical slot: %s", slot_name)
                return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"复制槽 {slot_name!r} 当前为 active，无法删除")
        time.sleep(0.2)


def dump_manifest(directory: Path) -> dict:
    """Bind every payload to this export. Empty tables may have empty data files."""
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("导出目录完整性校验失败")
    files = {}
    for part in directory.iterdir():
        if part.is_symlink() or not part.is_file():
            raise ValueError("导出目录包含未受管文件")
        if part.name == META_FILE:
            continue
        with part.open("rb") as stream:
            files[part.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    if "toc.dat" not in files or not (directory / "toc.dat").stat().st_size:
        raise ValueError("导出目录缺少完整目录文件")
    return files


def verify_dump_matches_slot(local_url: str, dump_dir: Path, slot_name: str) -> dict:
    meta = read_meta(dump_dir)
    if (
        "local_url" in meta
        or meta.get("source_id") != source_id(local_url)
        or meta.get("slot_name") != slot_name
        or meta.get("plugin") != "pgoutput"
        or not (dump_dir / "toc.dat").is_file()
    ):
        raise ValueError("旧版或不匹配的 dump，不允许复用或切换")
    if not meta.get("files") or dump_manifest(dump_dir) != meta["files"]:
        raise ValueError("导出完整性校验失败，缺失清单、文件缺失或内容变化")
    ensure_reuse_slot_exists(local_url, slot_name, meta["consistent_point"])
    return meta


def create_slot_and_dump(
    *,
    local_url: str,
    dump_dir: Path,
    slot_name: str,
    dump_jobs: int,
    compress_level: int,
    pg_dump_bin: str,
    verbose: bool,
) -> dict:
    validate_names(slot_name)
    sync.check_legacy_source(local_url)
    identity = source_id(local_url)
    if dump_dir.exists():
        raise RuntimeError(f"dump 目录已存在，请更换 --dump-dir 或先清理: {dump_dir}")

    # Reserve the empty directory atomically. A losing process never owns it.
    dump_dir.mkdir(parents=True, exist_ok=False)
    owned_dir = dump_dir.stat()
    repl_conn = None
    slot_created = False
    try:
        repl_conn = open_connection(with_replication_param(local_url))
        with repl_conn.cursor() as cur:
            cur.execute(
                f"CREATE_REPLICATION_SLOT {slot_name} LOGICAL pgoutput (SNAPSHOT 'export')"
            )
            slot_name_res, consistent_point, snapshot_name, plugin = cur.fetchone()
            slot_created = True
        meta = {
            "created_at": datetime.now().isoformat(),
            "slot_name": slot_name_res,
            "consistent_point": consistent_point,
            "snapshot_name": snapshot_name,
            "plugin": plugin,
            "dump_jobs": dump_jobs,
            "compress_level": compress_level,
            "source_id": identity,
        }
        cmd = [
            pg_dump_bin,
            "-Fd",
            "-j",
            str(dump_jobs),
            f"--compress={compress_level}",
            f"--snapshot={snapshot_name}",
            "--no-owner",
            "--no-privileges",
            "--no-publications",
            "--no-subscriptions",
            "--file",
            str(dump_dir),
            "--no-password",
        ]
        if verbose:
            cmd.append("--verbose")
        run_subprocess(cmd, label="并行 pg_dump", dsn=local_url)
        meta["files"] = dump_manifest(dump_dir)
        write_meta(dump_dir, meta)
        return meta
    except BaseException:
        if repl_conn is not None:
            repl_conn.close()
        if slot_created:
            try:
                drop_slot_if_exists(local_url, slot_name)
            except Exception as cleanup_exc:
                LOGGER.warning("清理本次新建复制槽 %s 失败: %s", slot_name, cleanup_exc)
        if (dump_dir.exists() and not dump_dir.is_symlink()
                and os.path.samestat(owned_dir, dump_dir.stat())):
            shutil.rmtree(dump_dir, ignore_errors=True)
        raise
    finally:
        try:
            if repl_conn is not None and not repl_conn.closed:
                repl_conn.close()
        except Exception:
            pass


def ensure_reuse_slot_exists(local_url: str, slot_name: str, consistent_point: str) -> None:
    with connection_scope(local_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT active, database = current_database() AND plugin = 'pgoutput'
                       AND confirmed_flush_lsn = %s::pg_lsn AND wal_status <> 'lost'
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                [consistent_point, slot_name],
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError(f"dump 对应的逻辑复制槽 {slot_name!r} 不存在，不能复用 dump")
            if not row[1]:
                raise RuntimeError("复制槽与基线快照不一致，不能复用 dump")
            if row[0]:
                raise RuntimeError(f"逻辑复制槽 {slot_name!r} 当前为 active，不能复用 dump")


def _create_database_with_provider(
    cur, dbname: str, encoding: str, locale: str | None, provider: str
) -> None:
    create = sql.SQL("CREATE DATABASE {} WITH TEMPLATE = template0 ENCODING = %s").format(
        sql.Identifier(dbname)
    )
    if provider == "default":
        cur.execute(create, (encoding,))
    elif provider == "libc":
        cur.execute(
            create + sql.SQL(" LOCALE_PROVIDER = libc LOCALE = %s"),
            (encoding, locale),
        )
    else:
        cur.execute(
            create + sql.SQL(" LOCALE_PROVIDER = icu ICU_LOCALE = %s"),
            (encoding, locale),
        )


def probe_create_database_provider(cur, source_settings: dict) -> str:
    locale = source_settings["datlocale"] or source_settings["datcollate"]
    attempts = ["icu"] if source_settings["datlocprovider"] == "i" else ["libc", "icu"]
    attempts.append("default")
    probe_name = f"alphahome_rebuild_probe_{secrets.token_hex(6)}"
    for provider in attempts:
        created = False
        try:
            _create_database_with_provider(
                cur, probe_name, source_settings["encoding"], locale, provider
            )
            created = True
            return provider
        except psycopg2.Error as exc:
            if provider == "default" or not is_locale_compat_error(exc):
                raise
            LOGGER.warning("不支持 %s locale，继续回退", provider)
        finally:
            if created:
                cur.execute(
                    sql.SQL("DROP DATABASE IF EXISTS {}").format(
                        sql.Identifier(probe_name)
                    )
                )
    raise RuntimeError("未能找到可行的数据库创建方案")


def probe_nas_database_creation(nas_admin_url: str, source_settings: dict) -> str:
    """Validate locale/encoding/fallback feasibility on a disposable probe DB before any destructive step."""
    with connection_scope(nas_admin_url) as conn, conn.cursor() as cur:
        return probe_create_database_provider(cur, source_settings)


def recreate_nas_database(
    nas_admin_url: str,
    dbname: str,
    source_settings: dict,
    *,
    provider: str | None = None,
) -> None:
    locale = source_settings["datlocale"] or source_settings["datcollate"]
    name = sql.Identifier(dbname)
    with connection_scope(nas_admin_url) as conn, conn.cursor() as cur:
        # Validate locale/provider feasibility on a disposable probe DB BEFORE
        # terminating connections or dropping the existing target database.
        selected = (
            provider
            if provider is not None
            else probe_create_database_provider(cur, source_settings)
        )
        cur.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()", (dbname,),
        )
        cur.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(name))
        _create_database_with_provider(
            cur, dbname, source_settings["encoding"], locale, selected
        )
        LOGGER.info("已创建 NAS 数据库: %s (%s)", dbname, selected)


def terminate_nas_database_connections(nas_db_url: str) -> None:
    with connection_scope(nas_db_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                """
            )
    LOGGER.info("已终止 NAS 目标库上的其他连接")


def restore_dump(
    *,
    pg_restore_bin: str,
    dump_dir: Path,
    nas_db_url: str,
    restore_jobs: int,
    verbose: bool,
) -> None:
    listing = subprocess.run(
        [pg_restore_bin, "--list", str(dump_dir)],
        stdin=subprocess.DEVNULL, capture_output=True, timeout=120, check=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    check_listing(listing.stdout)
    cmd = [
        pg_restore_bin,
        "-j",
        str(restore_jobs),
        "--exit-on-error",
        "--clean",
        "--if-exists",
        "--no-owner",
        "--no-privileges",
        "--dbname",
        pg_options(nas_db_url)["dbname"],
        "--no-password",
        str(dump_dir),
    ]
    if verbose:
        cmd.append("--verbose")
    run_subprocess(cmd, label="并行 pg_restore", dsn=nas_db_url)


def run_logical_sync(
    *,
    publisher_host: str,
    slot_name: str,
    subscription_name: str,
    proxy_port: int,
    refresh_materialized_views: bool,
    verbose: bool,
    nas_url: str | None = None,
    state_path: Path | None = None,
) -> None:
    script = PROJECT_ROOT / "scripts" / "database" / "alphadb_nas_logical_sync.py"
    bootstrap_cmd = [
        sys.executable,
        str(script),
        "bootstrap",
        "--publisher-host",
        publisher_host,
        "--proxy-port",
        str(proxy_port),
    ]
    sync_cmd = [
        sys.executable,
        str(script),
        "sync-now",
        "--publisher-host",
        publisher_host,
        "--proxy-port",
        str(proxy_port),
    ]
    if verbose:
        bootstrap_cmd.insert(2, "--verbose")
        sync_cmd.insert(2, "--verbose")
    for cmd in (bootstrap_cmd, sync_cmd):
        cmd.extend(["--slot-name", slot_name, "--subscription-name", subscription_name])
    if refresh_materialized_views:
        sync_cmd.append("--refresh-materialized-views")
    env = None
    if nas_url is not None:
        if state_path is None:
            raise ValueError("缺少构建状态路径")
        env = {**os.environ, "NASPG_URL": nas_url, "ALPHAHOME_REBUILD_STATE": str(state_path)}
    run_subprocess(bootstrap_cmd, label="bootstrap 逻辑复制", child_env=env)
    run_subprocess(sync_cmd, label="sync-now 追平增量", child_env=env)


def maybe_cleanup_dump(dump_dir: Path, cleanup: bool) -> None:
    if not cleanup:
        return
    resolved = dump_dir.resolve(strict=True)
    protected_paths = {
        Path(resolved.anchor).resolve(),
        PROJECT_ROOT.resolve(),
        Path.home().resolve(),
    }
    if dump_dir.is_symlink() or any(resolved == path or resolved in path.parents for path in protected_paths):
        raise RuntimeError(f"拒绝删除受保护目录: {resolved}")
    if not (resolved / "toc.dat").is_file() or not (resolved / META_FILE).is_file():
        raise RuntimeError(f"拒绝删除缺少 {META_FILE} 标记的目录: {resolved}")
    if any(child.is_symlink() or not child.is_file()
           or not (child.name in (META_FILE, "toc.dat")
                   or re.fullmatch(r"(?:blob_)?[0-9]+\.dat(?:\.gz|\.lz4|\.zst)?|blobs(?:_[0-9]+)?\.toc", child.name))
           for child in resolved.iterdir()):
        raise RuntimeError("dump 目录含其他文件，拒绝自动清理")
    shutil.rmtree(resolved)
    LOGGER.info("已删除 dump 目录: %s", resolved)


@dataclass(frozen=True)
class Binding:
    oid: int
    slot: str
    enabled: bool


def binding(cur, dbname, subscription, local_url, host, proxy_port):
    """Validate the actual subscription, never infer ownership from a CLI slot name."""
    cur.execute(
        """SELECT s.oid, s.subname, s.subslotname, s.subenabled, s.subconninfo
           FROM pg_subscription s JOIN pg_database d ON d.oid=s.subdbid
           WHERE d.datname=%s""", (dbname,),
    )
    rows = cur.fetchall()
    if not rows:
        return None
    if len(rows) != 1 or rows[0][1] != subscription or not rows[0][2]:
        raise RuntimeError("订阅归属不明确，拒绝切换")
    oid, _, slot, enabled, conninfo = rows[0]
    publisher = parse_dsn(conninfo)
    source = pg_options(local_url)
    if (publisher.get("host") != host or publisher.get("dbname") != source["dbname"]
            or publisher.get("port", "5432") != str(proxy_port or source["port"])
            or publisher.get("hostaddr") or publisher.get("service")):
        raise RuntimeError("旧订阅绑定的发布端与本次源库不一致")
    cur.execute("SELECT 1 FROM pg_subscription WHERE subslotname=%s AND oid<>%s", (slot, oid))
    if cur.fetchone():
        raise RuntimeError("复制槽有其他订阅绑定，拒绝自动退役")
    return Binding(oid, slot, enabled)


def database_oid(cur, name):
    cur.execute("SELECT oid FROM pg_database WHERE datname=%s", (name,))
    row = cur.fetchone()
    return row[0] if row else None


def terminate_connections(cur, name):
    cur.execute(
        "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity "
        "WHERE datname=%s AND pid<>pg_backend_pid()", (name,),
    )
    if not all(row[0] for row in cur.fetchall()):
        raise RuntimeError("目标库连接未能全部关闭，拒绝切换")


def set_subscription(url, name, enabled):
    with connection_scope(url) as conn:
        fn = sync.enable_subscription if enabled else sync.disable_subscription
        fn(conn, name, dry_run=False)


def retire_database(cur, url, oid, subscription):
    """Only drop a database if its OID still identifies the intended object."""
    name = pg_options(url)["dbname"]
    if not oid or database_oid(cur, name) != oid:
        raise RuntimeError("临时库身份已变化，停止清理")
    drop_subscription_if_exists(url, subscription)
    terminate_connections(cur, name)
    cur.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def rename_database(cur, source, destination):
    cur.execute(sql.SQL("ALTER DATABASE {} RENAME TO {}").format(
        sql.Identifier(source), sql.Identifier(destination)))


def _allow_connections(cur, name, oid, enabled):
    """Fence a template before draining sessions, and reopen only the same DB."""
    cur.execute("SELECT datallowconn FROM pg_database WHERE datname=%s AND oid=%s", (name, oid))
    row = cur.fetchone()
    if not row or row[0] == enabled:
        raise RuntimeError("原库身份或连接状态发生变化，拒绝修改")
    cur.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS {}").format(
        sql.Identifier(name), sql.Literal(enabled)))


def staged_rebuild(args, cur, local_url, nas_url, publisher_host, provider, settings,
                   pg_dump_bin, pg_restore_bin, dump_dir, reuse_meta):
    dbname = pg_options(nas_url)["dbname"]
    sub = args.subscription_name
    def inspect(name):
        return binding(cur, name, sub, local_url, publisher_host, args.proxy_port)

    old_oid, old = database_oid(cur, dbname), inspect(dbname)
    slot = args.slot_name
    owned_slot = False
    if args.reuse_dump:
        if old and old.slot == slot:
            raise RuntimeError("不能复用旧订阅仍绑定的槽")
        cur.execute("SELECT 1 FROM pg_subscription WHERE subslotname=%s", (slot,))
        if cur.fetchone():
            raise RuntimeError("导出槽仍有订阅绑定")
    else:
        if slot_exists(local_url, slot):
            if not old or old.slot != slot:
                raise RuntimeError("指定复制槽未绑定当前订阅，无法确认归属")
            slot = make_build_slot_name(slot)
        elif old and old.slot == slot:
            raise RuntimeError("旧订阅绑定的复制槽已丢失")
        create_slot_and_dump(
            local_url=local_url, dump_dir=dump_dir, slot_name=slot, dump_jobs=args.dump_jobs,
            compress_level=args.compress_level, pg_dump_bin=pg_dump_bin, verbose=args.verbose,
        )
        owned_slot = True

    stage = "alphahome_rebuild_stage_" + secrets.token_hex(8)
    backup = "alphahome_rebuild_old_" + secrets.token_hex(8)
    stage_url = replace_database_in_url(nas_url, stage)
    stage_oid = None
    switched = False
    paused = False
    fenced = False
    try:
        meta = reuse_meta or verify_dump_matches_slot(local_url, dump_dir, slot)
        if reuse_meta:
            ensure_reuse_slot_exists(local_url, slot, meta["consistent_point"])
        if args.preserve_nas_extra_objects and old_oid:
            # Copy the old database, then clean only objects in the archive.
            # Never run pg_restore --clean against the live target.
            if old and old.enabled:
                set_subscription(nas_url, sub, False)
                paused = True
            # The clone cannot include later writes to NAS-only tables. Block
            # reconnects for the entire clone/restore/cutover interval.
            _allow_connections(cur, dbname, old_oid, False)
            fenced = True
            terminate_connections(cur, dbname)
            cur.execute(sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                sql.Identifier(stage), sql.Identifier(dbname)))
        else:
            _create_database_with_provider(cur, stage, settings["encoding"],
                                           settings["datlocale"] or settings["datcollate"], provider)
        stage_oid = database_oid(cur, stage)
        restore_dump(pg_restore_bin=pg_restore_bin, dump_dir=dump_dir, nas_db_url=stage_url,
                     restore_jobs=args.restore_jobs, verbose=args.verbose)
        ensure_reuse_slot_exists(local_url, slot, meta["consistent_point"])
        state_file = sync.STATE_FILE
        state_file.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="nas-build-", dir=state_file.parent) as tmp:
            pending_state = Path(tmp) / "state.json"
            if state_file.exists():
                shutil.copyfile(state_file, pending_state)
            run_logical_sync(
                publisher_host=publisher_host, slot_name=slot, subscription_name=sub,
                proxy_port=args.proxy_port, refresh_materialized_views=args.refresh_materialized_views,
                verbose=args.verbose, nas_url=stage_url, state_path=pending_state,
            )
            if not pending_state.is_file():
                raise RuntimeError("临时库缺失同步配置，拒绝切换")
            state = json.loads(pending_state.read_text(encoding="utf-8"))
            if state.get("slot_name") != slot or state.get("subscription_name") != sub:
                raise RuntimeError("临时同步配置与构建槽不符")
            candidate = inspect(stage)
            if not candidate or candidate.slot != slot or candidate.enabled:
                raise RuntimeError("临时库未完成同步或绑定了错误的槽")
            expected_old = Binding(old.oid, old.slot, False) if paused else old
            if database_oid(cur, dbname) != old_oid or inspect(dbname) != expected_old:
                raise RuntimeError("原库或订阅已被其他进程更改")
            if fenced:
                cur.execute("SELECT datallowconn FROM pg_database WHERE oid=%s", (old_oid,))
                if cur.fetchone() != (False,):
                    raise RuntimeError("原库写入保护失效，拒绝切换")
            if old and old.enabled and not paused:
                set_subscription(nas_url, sub, False)
                paused = True
            if old_oid:
                terminate_connections(cur, dbname)
            terminate_connections(cur, stage)
            # The two names change in one transaction. On rollback the original
            # database and subscription retain their OIDs and slot binding.
            with cur.connection:
                if old_oid:
                    rename_database(cur, dbname, backup)
                rename_database(cur, stage, dbname)
            switched = True
            paused = False
            os.replace(pending_state, state_file)
            if old and old.enabled:
                set_subscription(nas_url, sub, True)
            live = inspect(dbname)
            if (database_oid(cur, dbname) != stage_oid or not live
                    or live.oid != candidate.oid or live.slot != slot
                    or live.enabled != bool(old and old.enabled)):
                raise RuntimeError("切换后核验失败，保留原库供恢复")

        if old_oid:
            prior = inspect(backup)
            if old and (not prior or prior.oid != old.oid or prior.slot != old.slot):
                raise RuntimeError("旧订阅绑定发生变化，保留旧库")
            if fenced:
                _allow_connections(cur, backup, old_oid, True)
                fenced = False
            retire_database(cur, replace_database_in_url(nas_url, backup), old_oid, sub)
        if old and old.slot != slot:
            drop_slot_if_exists(local_url, old.slot, wait_seconds=5.0)
    except BaseException:
        # A disconnect at COMMIT can hide a successful rename. Never clean a
        # potentially promoted slot, or delete a database identified by name alone.
        if switched or (stage_oid and database_oid(cur, dbname) == stage_oid):
            LOGGER.error("切换后异常，检查新库、旧库 %s 及复制槽，禁止盲目重试", backup)
            raise
        if fenced and database_oid(cur, dbname) == old_oid:
            _allow_connections(cur, dbname, old_oid, True)
        if paused and database_oid(cur, dbname) == old_oid:
            set_subscription(nas_url, sub, True)
        if stage_oid:
            retire_database(cur, stage_url, stage_oid, sub)
        if owned_slot:
            drop_slot_if_exists(local_url, slot, wait_seconds=5)
        raise
    maybe_cleanup_dump(dump_dir, args.cleanup_dump)
    LOGGER.info("并行基线重建完成，当前复制槽 %s", slot)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="AlphaDB -> NAS 并行基线重建")
    parser.add_argument("--publisher-host", default="", help="显式指定 NAS 回连本机时使用的主机/IP")
    parser.add_argument("--slot-name", default=DEFAULT_SLOT)
    parser.add_argument("--subscription-name", default=DEFAULT_SUBSCRIPTION)
    parser.add_argument("--dump-dir", default=str(DEFAULT_DUMP_DIR))
    parser.add_argument("--dump-jobs", type=int, default=DEFAULT_DUMP_JOBS)
    parser.add_argument("--restore-jobs", type=int, default=DEFAULT_RESTORE_JOBS)
    parser.add_argument("--compress-level", type=int, default=DEFAULT_COMPRESS_LEVEL)
    parser.add_argument("--proxy-port", type=int, default=DEFAULT_PROXY_PORT)
    parser.add_argument("--reuse-dump", action="store_true", help="复用已有 directory dump，不重新 pg_dump")
    parser.add_argument(
        "--refresh-materialized-views",
        action="store_true",
        help="在最终 sync-now 后刷新 NAS 全部 materialized view",
    )
    parser.add_argument("--cleanup-dump", action="store_true", help="成功后删除 dump 目录")
    parser.add_argument(
        "--preserve-nas-extra-objects",
        action="store_true",
        help="用原库副本构建临时库，保留 NAS 独有对象。复制时需短暂停止连接",
    )
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    setup_logging(args.verbose)
    validate_names(args.slot_name, args.subscription_name)
    if args.publisher_host and not re.fullmatch(r"[a-zA-Z0-9_.:-]+", args.publisher_host):
        raise ValueError("无效的发布端主机")
    if min(args.dump_jobs, args.restore_jobs) < 1 or not 0 <= args.compress_level <= 9:
        raise ValueError("并行度或压缩级别无效")
    if not 0 <= args.proxy_port <= 65535:
        raise ValueError("无效的代理端口")
    local_url = local_database_url()
    sync.check_legacy_source(local_url)
    nas_url = nas_database_url()
    nas_admin_url = replace_database_in_url(nas_url, "postgres")
    source, target = pg_options(local_url), pg_options(nas_url)
    dbname = target["dbname"]
    if dbname.lower() in {"postgres", "template0", "template1"}:
        raise ValueError("拒绝重建系统数据库")
    if source["host"].lower() == target["host"].lower() and source["port"] == target["port"]:
        raise ValueError("源和目标不能指向同一实例")
    publisher_host = resolve_publisher_host(args.publisher_host, nas_url)

    if not can_reach(host_from_url(nas_url), port_from_url(nas_url)):
        raise RuntimeError("当前无法连接 NAS")

    dump_dir = Path(args.dump_dir)
    pg_dump_bin = find_pg_binary("pg_dump")
    pg_restore_bin = find_pg_binary("pg_restore")
    reuse_meta = None
    if args.reuse_dump:
        reuse_meta = verify_dump_matches_slot(local_url, dump_dir, args.slot_name)
    elif dump_dir.exists():
        raise RuntimeError("dump 目录已存在，请更换 --dump-dir")
    if cluster_id(local_url) == cluster_id(nas_admin_url):
        raise ValueError("源和目标集群相同，拒绝重建")
    with connection_scope(nas_admin_url) as admin, admin.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                    ("alphahome:nas-rebuild:" + dbname,))
        if not cur.fetchone()[0]:
            raise RuntimeError("该目标库已有重建任务")
        settings = get_database_settings(local_url)
        provider = probe_nas_database_creation(nas_admin_url, settings)
        return staged_rebuild(args, cur, local_url, nas_url, publisher_host, provider,
                              settings, pg_dump_bin, pg_restore_bin, dump_dir, reuse_meta)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        LOGGER.error("重建失败: %s", type(exc).__name__)
        raise SystemExit(1) from None
