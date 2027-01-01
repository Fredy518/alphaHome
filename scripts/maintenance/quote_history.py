"""Repair missing Tushare history only. The caller owns transactions and evidence."""

import csv
import gzip
import hashlib
from pathlib import Path

from psycopg2 import sql

TABLES = {"stock_daily", "index_factor_pro"}
KEYS = ("ts_code", "trade_date")
BASE = {"open", "high", "low", "close", "pre_close", "change", "volume", "amount"}


def columns_for(table, physical):
    if table not in TABLES:
        raise ValueError("Unsupported target")
    columns = [name for name in physical if name != "update_time"]
    required = (
        BASE | set(KEYS) | {"pct_chg" if table == "stock_daily" else "pct_change"}
    )
    if not required.issubset(columns) or columns[:2] != list(KEYS):
        raise ValueError("Unexpected quote table contract")
    return columns


def checked_file(root, part, columns):
    path = (Path(root) / part["file"]).resolve()
    if path.parent != Path(root).resolve() or path.suffixes[-2:] != [".csv", ".gz"]:
        raise ValueError("Invalid input path")
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != part["sha256"]:
            raise ValueError("Data digest mismatch")
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        if next(csv.reader(stream)) != columns:
            raise ValueError("Column order mismatch")
    return path


def stage(cursor, table, root, entry):
    """Validate before taking locks. PK, precision and NULL rules come from the target."""
    if table not in TABLES:
        raise ValueError("Unsupported target")
    relation = sql.Identifier("tushare", table)
    cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(relation))
    columns = columns_for(table, [col.name for col in cursor.description])
    fields = sql.SQL(",").join(map(sql.Identifier, columns))
    nonfinite = sql.SQL(" OR ").join(
        sql.SQL("{} IN ('NaN','Infinity','-Infinity')").format(sql.Identifier(name))
        for name in columns[2:]
    )
    tmp = sql.Identifier("repair_" + table)
    cursor.execute(
        sql.SQL(
            "CREATE TEMP TABLE {} (LIKE {} INCLUDING INDEXES) ON COMMIT DROP"
        ).format(tmp, relation)
    )
    statement = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER)").format(
        tmp, fields
    )
    for part in entry["parts"]:
        path = checked_file(root, part, columns)
        with gzip.open(path, "rb") as stream:
            cursor.copy_expert(statement.as_string(cursor), stream)
    cursor.execute(sql.SQL("ANALYZE {}").format(tmp))
    cursor.execute(
        sql.SQL(
            """SELECT count(*),count(distinct ts_code),min(trade_date),max(trade_date),
            count(*) FILTER (WHERE close IS NULL OR close<=0 OR volume<0 OR amount<0
              OR ts_code !~ %s OR num_nonnulls(open,low,high) NOT IN (0,3)
              OR low<=0 OR low>least(open,close) OR high<greatest(open,close)
              OR (%s AND (open IS NULL OR volume IS NULL OR amount IS NULL))
              OR ({}))
            FROM {} s"""
        ).format(nonfinite, tmp),
        (r"^[0-9]{6}\.(SH|SZ|BJ)$", table == "stock_daily"),
    )
    count, symbols, lo, hi, bad = cursor.fetchone()
    actual = dict(count=count, symbols=symbols, start=str(lo), end=str(hi))
    if bad or not count or actual != entry["scope"]:
        raise ValueError(f"Invalid history: {actual} invalid={bad}")
    return tmp, relation, columns, actual


def repair(cursor, staged):
    """Run in one transaction. A changed baseline aborts the entire repair."""
    for _, relation, _, _ in staged.values():
        cursor.execute(
            sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(relation)
        )
    for table, (tmp, relation, columns, expected) in staged.items():
        fields = sql.SQL(",").join(map(sql.Identifier, columns))
        cursor.execute(
            sql.SQL(
                "SELECT 1 FROM {} s JOIN {} d USING (ts_code,trade_date) LIMIT 1"
            ).format(tmp, relation)
        )
        if cursor.fetchone():
            raise ValueError(
                f"Existing key in {table}. Rebuild the missing-key manifest."
            )
        cursor.execute(
            sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {}").format(
                relation, fields, fields, tmp
            )
        )
        if cursor.rowcount != expected["count"]:
            raise ValueError("Row count mismatch")
    verify(cursor, staged)


def verify(cursor, staged):
    for table, (tmp, _, columns, expected) in staged.items():

        def project(alias):
            return sql.SQL(",").join(sql.Identifier(alias, col) for col in columns)

        # rawdata is the research read path. Compare every business column with
        # PostgreSQL NULL semantics after applying the declared numeric precision.
        cursor.execute(
            sql.SQL("""SELECT count(*),count(*) FILTER (WHERE d.ts_code IS NULL OR
                    ROW({}) IS DISTINCT FROM ROW({}))
                    FROM {} s LEFT JOIN {} d USING (ts_code,trade_date)""").format(
                project("d"), project("s"), tmp, sql.Identifier("rawdata", table)
            )
        )
        if cursor.fetchone() != (expected["count"], 0):
            raise ValueError(f"Readback mismatch in {table}")
