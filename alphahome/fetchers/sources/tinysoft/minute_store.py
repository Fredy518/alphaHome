"""Isolated TinySoft 1-minute storage. Never migrate a daily database in place."""

from __future__ import annotations

from datetime import date
from urllib.parse import unquote, urlsplit

import pandas as pd

from ....common.config_manager import get_database_url
from ....common.db_manager import DBManager


TABLES = ("stock_minute", "fund_minute", "index_minute")
MARKER = "alphahome.tinysoft.minute.v1:1m:Asia/Shanghai:lots:thousand_cny"
LOCK = 6177302593110


def validate_url(url: str, reference_url: str | None = None) -> str:
    """A distinct database name is intentional even across different hosts."""
    if not url:
        raise ValueError("未配置独立分钟库 minute_database.url 或 ALPHAHOME_MINUTE_DATABASE_URL")
    try:
        parts = urlsplit(url)
        name = unquote(parts.path[1:])
        forbidden = {"postgres", "template0", "template1", "alphadb"}
        for value in (reference_url, get_database_url()):
            if isinstance(value, str) and value:
                forbidden.add(unquote(urlsplit(value).path[1:]).lower())
        valid = (
            parts.scheme in ("postgres", "postgresql")
            and parts.hostname
            and parts.path.startswith("/")
            and name
            and "/" not in name
            and name.lower() not in forbidden
            and not parts.query
            and not parts.fragment
            and (parts.port is None or parts.port > 0)
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("分钟库必须使用独立库名和明确的 PostgreSQL URL，不能指向日频库")
    return name


def columns(table):
    if table not in TABLES:
        raise ValueError("unknown minute table")
    codes = (
        (("index_code_raw", "character varying(30)"), ("index_ts_code", "character varying(20)"))
        if table == "index_minute"
        else (("ts_code", "character varying(15)"), ("tsl_code", "character varying(20)"))
    )
    return [
        *codes,
        ("trade_time", "timestamp without time zone"),
        ("trade_date", "date"),
        *((f, "numeric(15,4)") for f in ("open", "high", "low", "close")),
        ("volume", "numeric(20,4)"),
        ("amount", "numeric(24,6)"),
        ("update_time", "timestamp without time zone"),
    ]


async def _create_parents(conn):
    await conn.execute("CREATE SCHEMA IF NOT EXISTS tinysoft; CREATE SCHEMA IF NOT EXISTS rawdata")
    for table in TABLES:
        fields = columns(table)
        key = fields[0][0]
        definitions = ", ".join(f'"{k}" {t}' for k, t in fields)
        await conn.execute(
            f"""
            CREATE TABLE tinysoft.{table} (
              {definitions},
              PRIMARY KEY ({key},trade_time),
              CHECK (trade_date IS NOT NULL AND trade_date = trade_time::date),
              CHECK (trade_time=date_trunc('minute',trade_time))
            ) PARTITION BY RANGE (trade_time);
            ALTER TABLE tinysoft.{table} ALTER COLUMN trade_date SET NOT NULL,
                ALTER COLUMN update_time SET DEFAULT CURRENT_TIMESTAMP;
            COMMENT ON TABLE tinysoft.{table} IS '{MARKER}';
            CREATE INDEX ON tinysoft.{table} (trade_date);
            CREATE INDEX ON tinysoft.{table} (trade_time);
            CREATE VIEW rawdata.{table} AS SELECT * FROM tinysoft.{table};
            COMMENT ON VIEW rawdata.{table} IS 'AUTO_MANAGED: source=tinysoft.{table}';
        """
        )


async def _check_parent(conn, table):
    fields = columns(table)
    name = f"tinysoft.{table}"
    contract = await conn.fetchrow(
        """
        SELECT c.relkind::text,pg_get_partkeydef(c.oid),obj_description(c.oid,'pg_class'),
          (SELECT pg_get_constraintdef(oid) FROM pg_constraint
           WHERE conrelid=c.oid AND contype='p')
        FROM pg_class c WHERE c.oid=to_regclass($1)
        """,
        name,
    )
    if not contract or tuple(contract) != (
        "p",
        "RANGE (trade_time)",
        MARKER,
        f"PRIMARY KEY ({fields[0][0]}, trade_time)",
    ):
        raise RuntimeError(f"{name} 不是已初始化的一分钟分区表，拒绝自动迁移或写入")
    actual = await conn.fetch(
        """SELECT attname,format_type(atttypid,atttypmod) FROM pg_attribute
                         WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped ORDER BY attnum""",
        name,
    )
    if [tuple(r) for r in actual] != fields:
        raise RuntimeError(f"{name} 列定义不匹配")


def month_ranges(frame):
    stamps = pd.to_datetime(frame["trade_time"], errors="raise")
    if (
        stamps.isna().any()
        or stamps.dt.tz is not None
        or not stamps.dt.date.eq(pd.to_datetime(frame["trade_date"]).dt.date).all()
    ):
        raise ValueError("分钟时间必须为上海本地时间，且与交易日一致")
    return [
        (p.start_time.date(), (p + 1).start_time.date())
        for p in sorted(stamps.dt.to_period("M").unique())
    ]


async def _ensure_month(conn, table, start: date, end: date):
    # Names come exclusively from TABLES and parsed calendar months.
    child = f"tinysoft.{table}_{start:%Y%m}"
    parent = f"tinysoft.{table}"
    bounds = f"FOR VALUES FROM ('{start} 00:00:00') TO ('{end} 00:00:00')"
    existing = await conn.fetchval("SELECT to_regclass($1)::oid", child)
    if existing is None:
        await conn.execute(f"CREATE TABLE {child} PARTITION OF {parent} {bounds}")
    valid = await conn.fetchval(
        """
        SELECT c.relispartition AND c.relkind='r' AND pg_get_expr(c.relpartbound,c.oid)=$3
        FROM pg_class c JOIN pg_inherits i ON c.oid=i.inhrelid
        WHERE c.oid=to_regclass($1) AND i.inhparent=to_regclass($2)
    """,
        child,
        parent,
        bounds,
    )
    if not valid:
        raise RuntimeError(f"{child} 分区归属或月份边界异常")


class MinuteDB(DBManager):
    """Own a pool separate from the reference DB, including stream commit evidence."""

    def __init__(self, url, reference_url=None):
        self.expected_name = validate_url(url, reference_url)
        super().__init__(url, mode="async")

    async def _initialize_rawdata_schema(self):
        # DBManager normally does DDL on first connect. Even a wrong destination
        # must remain untouched until the explicit empty-database install.
        pass

    async def _check_database(self, conn):
        row = await conn.fetchrow(
            """SELECT current_database(),to_regnamespace('ah_mirror') IS NOT NULL,
                 current_setting('transaction_read_only')"""
        )
        if tuple(row) != (self.expected_name, False, "off"):
            raise RuntimeError("分钟库身份或写入模式不匹配，禁止写入镜像库")

    async def prepare(self, *, initialize=False):
        await self.connect()
        async with self.pool.acquire() as conn, conn.transaction():
            await self._check_database(conn)
            if initialize:
                await conn.execute("SELECT pg_advisory_xact_lock($1::bigint)", LOCK)
                occupied = await conn.fetchval(
                    """SELECT EXISTS(
                    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
                      AND c.relkind IN ('r','p','v','m','S','f'))"""
                )
                if not occupied:
                    await _create_parents(conn)
            for table in TABLES:
                await _check_parent(conn, table)
        for table in TABLES:
            await self.create_rawdata_view(table, "tinysoft", table, verify_only=True)

    async def ensure_months(self, table, frame):
        months = month_ranges(frame)
        await self.connect()
        # This separate DDL transaction must not be mistaken for the data
        # transaction when identifying a lost commit reply on a stream retry.
        async with self.pool.acquire() as conn, conn.transaction():
            await self._check_database(conn)
            await conn.execute("SET LOCAL DateStyle = 'ISO, MDY'; SET LOCAL lock_timeout = '10s'")
            if table not in TABLES:
                raise ValueError("unknown minute table")
            # The DDL lock is on the parent even for different months. Take one
            # lock per parent before creating any child in a multi-month batch.
            await conn.execute(
                "SELECT pg_advisory_xact_lock($1::bigint)", LOCK + 1 + TABLES.index(table)
            )
            await _check_parent(conn, table)
            for start, end in months:
                await _ensure_month(conn, table, start, end)
