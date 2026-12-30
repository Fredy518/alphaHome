"""Local governance I/O. No connections are opened at import time."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")


def canonical(obj):
    return json.dumps(
        obj,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
        allow_nan=False,
    )


def fingerprint(obj):
    return hashlib.sha256(canonical(obj).encode()).hexdigest()


def save(path, obj):
    path = Path(path)
    path.parent.mkdir(exist_ok=True, parents=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".pending-")
    try:
        with os.fdopen(fd, "w", encoding="utf8", newline="\n") as f:
            f.write(
                json.dumps(
                    obj, ensure_ascii=False, indent=2, default=str, allow_nan=False
                )
            )
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def read(path):
    return json.loads(Path(path).read_text("utf-8-sig"))


def records(path):
    with Path(path).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def now():
    return datetime.now(TZ)


def local_target():
    from alphahome.common.config_manager import get_database_url
    from psycopg2.extensions import parse_dsn

    args = parse_dsn(get_database_url())
    if (
        args.get("host") not in {"127.0.0.1", "::1", "localhost"}
        or args.get("dbname") != "alphadb"
        or args.get("port") != "5432"
        or any(k in args for k in ("service", "hostaddr", "options"))
        or any(os.environ.get(k) for k in ("PGSERVICE", "PGHOSTADDR", "PGOPTIONS"))
    ):
        raise RuntimeError("laptop_database_target_mismatch")
    return args


@contextmanager
def snapshot(*, timeout=30):
    import psycopg2

    args = local_target()
    db = psycopg2.connect(
        **args, application_name="alphahome_governance_readonly", connect_timeout=8
    )
    try:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with db.cursor() as q:
            q.execute("""select current_database(),inet_server_addr()=inet_client_addr(),
                         current_setting('transaction_read_only'),pg_is_in_recovery()""")
            if q.fetchone() != ("alphadb", True, "on", False):
                raise RuntimeError("unexpected_target")
            q.execute("set local statement_timeout=%s", (int(timeout * 1000),))
            q.execute("set local lock_timeout=1500")
            q.execute("set local timezone='Asia/Shanghai'")
            q.execute("set local max_parallel_workers_per_gather=0")
            yield q
    finally:
        db.close()
