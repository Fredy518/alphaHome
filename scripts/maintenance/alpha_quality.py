"""Read-only quality monitor for AlphaDB daily bars, Tinysoft scope, PIT financials and FCF caliber.

Usage::

    python -m scripts.maintenance.alpha_quality --as-of YYYY-MM-DD --out DIR

``--as-of`` is a required Shanghai calendar date.  The expected latest trading day comes from
``rawdata.others_calendar`` (SSE), never from wall-clock time.  The monitor never writes to the
database, never schedules work, never reaches the network and never prints credentials: every
statement runs inside a read-only transaction and must start with SELECT or WITH.

Exit status: 0 clean, 2 when a hard anomaly is present, 1 for usage or connection errors.
"""

from __future__ import annotations

import argparse
from collections import Counter
import csv
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Sequence

import psycopg2

from alphahome.common.config_manager import get_database_url, redact_url

SHANGHAI = timezone(timedelta(hours=8))
SCHEMA_VERSION = "alpha_quality/1"

HARD, WARN, INFO = "hard", "warn", "info"
EXIT_OK, EXIT_ERROR, EXIT_HARD = 0, 1, 2

DEFAULT_WINDOW_DAYS = 5
DEFAULT_FINANCIAL_LOOKBACK_DAYS = 180
DEFAULT_SAMPLE_LIMIT = 20

# Scope statuses the daily contract is allowed to produce.
CLEAN_SCOPE_STATUSES = ("same", "after_close_implied", "block_matched", "block_in_tushare_only")
ANOMALOUS_SCOPE_STATUSES = ("unobserved", "review")

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_READ_ONLY_PREFIX = re.compile(r"^(select|with)\b", re.IGNORECASE)

# Historical vendor alias codes such as 833243!1.BJ collapse to the canonical security identity
# before PIT keys them, exactly as alphahome.pit.financial_code_utils does.
_NORMALIZED_CODE = (
    "CASE WHEN {alias}.ts_code ~* '^[0-9]{{6}}![0-9]+\\.(SH|SZ|BJ)$' "
    "THEN upper(regexp_replace({alias}.ts_code, '![0-9]+', '')) ELSE {alias}.ts_code END"
)
_PUBLIC_DATE = "GREATEST({alias}.ann_date, COALESCE({alias}.f_ann_date, {alias}.ann_date))"


def _code(alias: str) -> str:
    return _NORMALIZED_CODE.format(alias=alias)


def _public_date(alias: str) -> str:
    return _PUBLIC_DATE.format(alias=alias)


@dataclass(frozen=True)
class FinancialSpec:
    """One statement source and the PIT table that must mirror its public versions."""

    name: str
    source: str
    pit: str
    data_fields: tuple[str, ...] = ()
    quarterized: bool = False


# Caliber taken from the PIT managers: report_type 1 (or NULL) only, canonical ts_code, public
# date = GREATEST(ann_date, f_ann_date), winner = max(source_update_time, source_version_hash).
# pit_cashflow_quarterly additionally drops rows whose every data field is NULL.
FINANCIAL_SPECS: tuple[FinancialSpec, ...] = (
    FinancialSpec(
        name="cashflow",
        source="tushare.fina_cashflow",
        pit="pit.pit_cashflow_quarterly",
        data_fields=(
            "net_profit",
            "c_fr_sale_sg",
            "n_cashflow_act",
            "c_pay_acq_const_fiolta",
            "c_paid_invest",
            "n_cashflow_inv_act",
            "c_recp_borrow",
            "n_cash_flows_fnc_act",
            "n_incr_cash_cash_equ",
            "free_cashflow",
            "im_net_cashflow_oper_act",
        ),
    ),
    FinancialSpec(
        name="balancesheet",
        source="tushare.fina_balancesheet",
        pit="pit.pit_balance_quarterly",
    ),
    FinancialSpec(
        name="income",
        source="tushare.fina_income",
        pit="pit.pit_income_quarterly",
        quarterized=True,
    ),
)

# Hard checks on recent daily bars and full statement histories.
CONTRACT_NAN_TARGETS: tuple[dict[str, Any], ...] = (
    {"relation": "rawdata.stock_daily", "window": "daily"},
    {"relation": "features.stock_daily_scope", "window": "daily"},
    {"relation": "features.tinysoft_daily_scope_input", "window": "daily"},
    {"relation": "tushare.fina_cashflow", "window": "public_date"},
    {"relation": "tushare.fina_balancesheet", "window": "public_date"},
    {"relation": "tushare.fina_income", "window": "public_date"},
    {"relation": "pit.pit_cashflow_quarterly", "window": "ann_date"},
    {"relation": "pit.pit_balance_quarterly", "window": "ann_date"},
    {"relation": "pit.pit_income_quarterly", "window": "ann_date"},
    {"relation": "pit.pit_financial_indicators", "window": "ann_date"},
    {"relation": "features.stock_fcf_scope", "window": "valid_from"},
)

class UsageError(RuntimeError):
    """Invalid invocation; reported without touching the database."""


class ReadOnlyViolation(RuntimeError):
    """A statement that is not a plain read was rejected before execution."""


def parse_as_of(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise UsageError(f"--as-of must be YYYY-MM-DD, got {text!r}") from None


def shanghai_today() -> date:
    return datetime.now(SHANGHAI).date()


def json_safe(value: Any) -> Any:
    """Return a JSON-serialisable copy; NaN and Infinity become strings, never bare tokens."""
    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, Decimal):
        if value.is_nan():
            return "NaN"
        if value.is_infinite():
            return "Infinity" if value > 0 else "-Infinity"
        return str(value)
    if isinstance(value, float):
        if value != value:
            return "NaN"
        if value in (float("inf"), float("-inf")):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


@dataclass
class Finding:
    check_id: str
    severity: str
    status: str
    message: str
    metrics: dict[str, Any] = field(default_factory=dict)
    samples: list[Any] = field(default_factory=list)

    @property
    def is_anomaly(self) -> bool:
        return self.status == "anomaly"

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_id": self.check_id,
            "severity": self.severity,
            "status": self.status,
            "message": self.message,
            "metrics": json_safe(self.metrics),
            "sample_count": len(self.samples),
        }


def finding(
    check_id: str,
    severity: str,
    anomalies: int,
    ok_message: str,
    bad_message: str,
    metrics: dict[str, Any] | None = None,
    samples: Sequence[Any] = (),
) -> Finding:
    return Finding(
        check_id=check_id,
        severity=severity,
        status="anomaly" if anomalies else "ok",
        message=bad_message if anomalies else ok_message,
        metrics=dict(metrics or {}),
        samples=list(samples),
    )


def note(check_id: str, message: str, metrics: dict[str, Any] | None = None) -> Finding:
    return Finding(check_id=check_id, severity=INFO, status="info", message=message, metrics=dict(metrics or {}))


class ReadOnlyDatabase:
    """Every query runs in a read-only transaction; non-read statements are refused outright."""

    def __init__(self, dsn: str):
        self._conn = psycopg2.connect(dsn)
        self._conn.set_session(readonly=True, autocommit=False)

    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[tuple]:
        assert_read_only(sql)
        with self._conn.cursor() as cursor:
            cursor.execute(sql, params or {})
            return cursor.fetchall()

    def scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        rows = self.query(sql, params)
        return rows[0][0] if rows and rows[0] else None

    def close(self) -> None:
        try:
            self._conn.rollback()
        finally:
            self._conn.close()


def assert_read_only(sql: str) -> None:
    """Reject anything that is not a single SELECT/WITH statement."""
    stripped = sql.strip()
    while stripped.endswith(";"):
        stripped = stripped[:-1].rstrip()
    if not _READ_ONLY_PREFIX.match(stripped):
        raise ReadOnlyViolation("only SELECT/WITH statements are allowed")
    if ";" in stripped:
        raise ReadOnlyViolation("multiple statements are not allowed")


def _identifier(name: str) -> str:
    if not _IDENTIFIER.match(name):
        raise ValueError(f"unsafe identifier: {name!r}")
    return name


def _qualified(relation: str) -> str:
    schema, _, table = relation.partition(".")
    return f"{_identifier(schema)}.{_identifier(table)}"


def select_expected_days(rows: Iterable[Sequence[Any]], limit: int) -> list[date]:
    """Return the most recent ``limit`` SSE open days, newest first, from ordered calendar rows."""
    days: list[date] = []
    for row in rows:
        value = row[0]
        if isinstance(value, datetime):
            value = value.date()
        if isinstance(value, date) and value not in days:
            days.append(value)
        if len(days) >= limit:
            break
    return days


def check_calendar(db: ReadOnlyDatabase, as_of: date, window_days: int) -> tuple[list[date], list[Finding]]:
    rows = db.query(
        """
        SELECT cal_date FROM rawdata.others_calendar
        WHERE exchange = 'SSE' AND is_open = 1 AND cal_date <= %(as_of)s
        ORDER BY cal_date DESC LIMIT %(limit)s
        """,
        {"as_of": as_of, "limit": window_days},
    )
    days = select_expected_days(rows, window_days)
    coverage = db.query(
        "SELECT max(cal_date), max(update_time) FROM rawdata.others_calendar WHERE exchange = 'SSE'"
    )
    cal_max, cal_update = coverage[0] if coverage else (None, None)
    expected_label = days[0].isoformat() if days else "none"
    findings = [
        finding(
            "calendar.expected_trading_day",
            HARD,
            0 if days else 1,
            f"expected latest SSE trading day is {expected_label}",
            "no SSE open day on or before the as-of date",
            {"expected_trading_day": days[0] if days else None, "calendar_max_date": cal_max},
        )
    ]
    if cal_max is not None and cal_max < as_of:
        findings.append(
            finding(
                "calendar.coverage",
                WARN,
                1,
                "",
                f"SSE calendar ends {cal_max} before the as-of date",
                {"calendar_max_date": cal_max, "calendar_update_time": cal_update},
            )
        )
    else:
        findings.append(
            note(
                "calendar.coverage",
                "SSE calendar covers the as-of date",
                {"calendar_max_date": cal_max, "calendar_update_time": cal_update},
            )
        )
    return days, findings


def check_watermarks(db: ReadOnlyDatabase, as_of: date, expected: date | None) -> list[Finding]:
    findings: list[Finding] = []
    for check_id, relation, severity in (
        ("watermark.stock_daily", "rawdata.stock_daily", HARD),
        ("watermark.stock_blocktrade", "rawdata.stock_blocktrade", WARN),
        ("watermark.tinysoft_scope_input", "features.tinysoft_daily_scope_input", WARN),
    ):
        watermark = db.scalar(
            f"SELECT max(trade_date) FROM {_qualified(relation)} WHERE trade_date <= %(as_of)s",
            {"as_of": as_of},
        )
        missing = 1 if (expected is not None and (watermark is None or watermark < expected)) else 0
        findings.append(
            finding(
                check_id,
                severity,
                missing,
                f"watermark {watermark} reaches the expected trading day {expected}",
                f"watermark {watermark} is behind the expected trading day {expected}",
                {"watermark": watermark, "expected_trading_day": expected},
            )
        )
    return findings


def check_daily_scope(
    db: ReadOnlyDatabase, days: list[date], sample_limit: int
) -> list[Finding]:
    if not days:
        return []
    params = {"days": days, "limit": sample_limit}
    statuses = ", ".join(f"'{status}'" for status in CLEAN_SCOPE_STATUSES + ANOMALOUS_SCOPE_STATUSES)
    rows = db.query(
        f"""
        SELECT trade_date, count(*),
               count(*) FILTER (WHERE scope_status = 'unobserved'),
               count(*) FILTER (WHERE scope_status = 'review'),
               count(*) FILTER (WHERE scope_status = 'same'),
               count(*) FILTER (WHERE scope_status = 'after_close_implied'),
               count(*) FILTER (WHERE scope_status = 'block_matched'),
               count(*) FILTER (WHERE scope_status = 'block_in_tushare_only'),
               count(*) FILTER (WHERE scope_status NOT IN ({statuses})),
               count(*) FILTER (WHERE tiny_shares IS NOT NULL)
        FROM features.stock_daily_scope
        WHERE trade_date = ANY(%(days)s)
        GROUP BY trade_date ORDER BY trade_date
        """,
        params,
    )
    per_day = {
        row[0]: {
            "scope_rows": row[1],
            "unobserved": row[2],
            "review": row[3],
            "same": row[4],
            "after_close_implied": row[5],
            "block_matched": row[6],
            "block_in_tushare_only": row[7],
            "unknown_status": row[8],
            "observed": row[9],
        }
        for row in rows
    }
    base_rows = dict(
        db.query(
            "SELECT trade_date, count(*) FROM rawdata.stock_daily WHERE trade_date = ANY(%(days)s) GROUP BY trade_date",
            params,
        )
    )
    tiny_rows = dict(
        db.query(
            "SELECT trade_date, count(*) FROM features.tinysoft_daily_scope_input "
            "WHERE trade_date = ANY(%(days)s) GROUP BY trade_date",
            params,
        )
    )
    missing_days = [day for day in days if base_rows.get(day, 0) == 0]
    incomplete = [
        day for day in days if base_rows.get(day, 0) and per_day.get(day, {}).get("scope_rows", 0) != base_rows[day]
    ]
    unobserved = sum(per_day.get(day, {}).get("unobserved", 0) for day in days)
    review = sum(per_day.get(day, {}).get("review", 0) for day in days)
    unknown = sum(per_day.get(day, {}).get("unknown_status", 0) for day in days)

    bad_samples: list[Any] = []
    if unobserved or review or unknown:
        bad_samples = [
            row[0]
            for row in db.query(
                f"""
                SELECT to_jsonb(s) FROM features.stock_daily_scope s
                WHERE s.trade_date = ANY(%(days)s)
                  AND (s.scope_status IN ('unobserved', 'review')
                       OR s.scope_status NOT IN ({statuses}))
                ORDER BY s.trade_date DESC, s.ts_code LIMIT %(limit)s
                """,
                params,
            )
        ]

    orphan_samples: list[Any] = []
    orphans = db.scalar(
        """
        SELECT count(*) FROM features.tinysoft_daily_scope_input t
        WHERE t.trade_date = ANY(%(days)s)
          AND NOT EXISTS (
            SELECT 1 FROM rawdata.stock_daily d
            WHERE d.trade_date = t.trade_date AND d.ts_code = t.ts_code)
          AND NOT EXISTS (
            SELECT 1 FROM features.tinysoft_scope_alias a
            JOIN rawdata.stock_daily d2
              ON d2.trade_date = a.trade_date AND d2.ts_code = a.ts_code
            WHERE a.trade_date = t.trade_date AND a.vendor_code = t.ts_code)
        """,
        params,
    )
    if orphans:
        orphan_samples = [
            row[0]
            for row in db.query(
                """
                SELECT to_jsonb(t) FROM features.tinysoft_daily_scope_input t
                WHERE t.trade_date = ANY(%(days)s)
                  AND NOT EXISTS (
                    SELECT 1 FROM rawdata.stock_daily d
                    WHERE d.trade_date = t.trade_date AND d.ts_code = t.ts_code)
                ORDER BY t.trade_date DESC, t.ts_code LIMIT %(limit)s
                """,
                params,
            )
        ]

    counts = [base_rows[day] for day in days if base_rows.get(day)]
    median = sorted(counts)[len(counts) // 2] if counts else 0
    thin_days = [day for day in days if base_rows.get(day) and base_rows[day] < median * 0.9]

    return [
        finding(
            "scope.missing_days",
            HARD,
            len(missing_days),
            "every expected trading day in the window has daily bars",
            f"daily bars missing on {len(missing_days)} expected trading day(s)",
            {"missing_days": missing_days, "window": days},
        ),
        finding(
            "scope.row_coverage",
            HARD,
            len(incomplete),
            "scope rows match daily bars on every window day",
            f"scope rows differ from daily bars on {len(incomplete)} day(s)",
            {"days": incomplete, "per_day": per_day, "base_rows": base_rows},
        ),
        finding(
            "scope.unobserved",
            HARD,
            unobserved,
            "no unobserved comparison row in the window",
            f"{unobserved} unobserved comparison row(s) in the window",
            {"unobserved": unobserved, "tiny_input_rows": tiny_rows},
            bad_samples,
        ),
        finding(
            "scope.review",
            HARD,
            review,
            "no review row in the window",
            f"{review} review row(s) in the window",
            {"review": review},
            bad_samples,
        ),
        finding(
            "scope.unknown_status",
            HARD,
            unknown,
            "no unknown scope status in the window",
            f"{unknown} row(s) carry a scope status outside the contract",
            {"unknown_status": unknown},
            bad_samples,
        ),
        finding(
            "scope.orphan_tinysoft_input",
            WARN,
            orphans or 0,
            "every Tinysoft input row maps to a daily bar",
            f"{orphans} Tinysoft input row(s) have no daily bar",
            {"orphans": orphans},
            orphan_samples,
        ),
        finding(
            "scope.thin_day",
            WARN,
            len(thin_days),
            "window day row counts are stable",
            f"{len(thin_days)} day(s) fall below 90% of the window median",
            {"thin_days": thin_days, "median_rows": median},
        ),
    ]


def check_daily_values(db: ReadOnlyDatabase, days: list[date], sample_limit: int) -> list[Finding]:
    if not days:
        return []
    params = {"days": days, "limit": sample_limit}
    counts = db.query(
        """
        SELECT count(*),
               count(*) FILTER (WHERE volume < 0 OR amount < 0),
               count(*) FILTER (WHERE (volume = 0 AND amount > 0) OR (volume > 0 AND amount = 0)),
               count(*) FILTER (WHERE volume = 0 AND amount = 0),
               count(*) FILTER (WHERE close <= 0 OR open <= 0 OR high <= 0 OR low <= 0),
               count(*) FILTER (WHERE high < low OR close > high * 1.001 OR close < low * 0.999),
               count(*) FILTER (WHERE volume > 0 AND amount > 0
                                AND (amount * 1000) / (volume * 100) < low * 0.98),
               count(*) FILTER (WHERE volume > 0 AND amount > 0
                                AND (amount * 1000) / (volume * 100) > high * 1.02)
        FROM rawdata.stock_daily WHERE trade_date = ANY(%(days)s)
        """,
        params,
    )[0]
    duplicates = db.scalar(
        """
        SELECT count(*) FROM (
          SELECT trade_date, ts_code FROM rawdata.stock_daily
          WHERE trade_date = ANY(%(days)s) GROUP BY trade_date, ts_code HAVING count(*) > 1
        ) duplicated
        """,
        params,
    )
    jumps = db.query(
        """
        WITH recent AS (
          SELECT trade_date, ts_code, amount FROM rawdata.stock_daily
          WHERE trade_date = ANY(%(days)s)
        ), lagged AS (
          SELECT trade_date, ts_code, amount,
                 lag(amount) OVER (PARTITION BY ts_code ORDER BY trade_date) AS previous
          FROM recent
        )
        SELECT count(*) FILTER (WHERE previous > 0 AND amount > 0 AND amount / previous > 100),
               count(*) FILTER (WHERE previous > 0 AND amount > 0 AND amount / previous < 0.01)
        FROM lagged
        """,
        params,
    )[0]

    def samples(predicate: str) -> list[Any]:
        return [
            row[0]
            for row in db.query(
                f"SELECT to_jsonb(d) FROM rawdata.stock_daily d "
                f"WHERE d.trade_date = ANY(%(days)s) AND ({predicate}) "
                f"ORDER BY d.trade_date DESC, d.ts_code LIMIT %(limit)s",
                params,
            )
        ]

    duplicate_samples: list[Any] = []
    if duplicates:
        duplicate_samples = [
            row[0]
            for row in db.query(
                """
                SELECT to_jsonb(d) FROM rawdata.stock_daily d
                JOIN (
                  SELECT trade_date, ts_code FROM rawdata.stock_daily
                  WHERE trade_date = ANY(%(days)s)
                  GROUP BY trade_date, ts_code HAVING count(*) > 1
                ) duplicated USING (trade_date, ts_code)
                ORDER BY d.trade_date DESC, d.ts_code LIMIT %(limit)s
                """,
                params,
            )
        ]

    metrics = {
        "rows": counts[0],
        "negative": counts[1],
        "zero_inconsistent": counts[2],
        "suspended": counts[3],
        "nonpositive_price": counts[4],
        "ohlc_inconsistent": counts[5],
        "vwap_below_low": counts[6],
        "vwap_above_high": counts[7],
        "duplicate_keys": duplicates,
        "amount_jump_up": jumps[0],
        "amount_jump_down": jumps[1],
    }
    return [
        finding(
            "daily.duplicate_keys",
            HARD,
            duplicates or 0,
            "no duplicate (trade_date, ts_code) in the window",
            f"{duplicates} duplicated (trade_date, ts_code) key(s)",
            {"duplicate_keys": duplicates},
            duplicate_samples,
        ),
        finding(
            "daily.negative_volume_amount",
            HARD,
            counts[1],
            "no negative volume or amount",
            f"{counts[1]} row(s) with negative volume or amount",
            {"negative": counts[1]},
            samples("d.volume < 0 OR d.amount < 0") if counts[1] else [],
        ),
        finding(
            "daily.zero_inconsistent",
            HARD,
            counts[2],
            "volume and amount are zero together or both positive",
            f"{counts[2]} row(s) with a zero on only one side",
            {"zero_inconsistent": counts[2], "suspended": counts[3]},
            samples("(d.volume = 0 AND d.amount > 0) OR (d.volume > 0 AND d.amount = 0)") if counts[2] else [],
        ),
        finding(
            "daily.price_inconsistent",
            HARD,
            counts[4] + counts[5],
            "prices are positive and internally consistent",
            f"{counts[4] + counts[5]} row(s) with non-positive or inconsistent prices",
            {"nonpositive_price": counts[4], "ohlc_inconsistent": counts[5]},
            samples(
                "d.close <= 0 OR d.open <= 0 OR d.high <= 0 OR d.low <= 0 "
                "OR d.high < d.low OR d.close > d.high * 1.001 OR d.close < d.low * 0.999"
            )
            if counts[4] or counts[5]
            else [],
        ),
        finding(
            "daily.vwap_out_of_range",
            HARD,
            counts[6] + counts[7],
            "implied VWAP stays inside the day range",
            f"{counts[6] + counts[7]} row(s) with VWAP outside [low, high]",
            {"vwap_below_low": counts[6], "vwap_above_high": counts[7]},
            samples(
                "(d.volume > 0 AND d.amount > 0 AND (d.amount * 1000) / (d.volume * 100) < d.low * 0.98) "
                "OR (d.volume > 0 AND d.amount > 0 AND (d.amount * 1000) / (d.volume * 100) > d.high * 1.02)"
            )
            if counts[6] or counts[7]
            else [],
        ),
        finding(
            "daily.amount_jump",
            WARN,
            jumps[0] + jumps[1],
            "no extreme day-over-day amount jump",
            f"{jumps[0] + jumps[1]} row(s) with a 100x day-over-day amount jump",
            {"amount_jump_up": jumps[0], "amount_jump_down": jumps[1]},
        ),
        note("daily.window_metrics", "daily bar metrics for the window", metrics),
    ]


def check_blocktrade(db: ReadOnlyDatabase, days: list[date], sample_limit: int) -> list[Finding]:
    if not days:
        return []
    params = {"days": days, "limit": sample_limit}
    counts = db.query(
        """
        SELECT count(*),
               count(*) FILTER (WHERE volume <= 0 OR price <= 0),
               count(*) FILTER (WHERE volume < 0 OR price < 0 OR amount < 0)
        FROM rawdata.stock_blocktrade WHERE trade_date = ANY(%(days)s)
        """,
        params,
    )[0]
    duplicates = db.scalar(
        """
        SELECT count(*) FROM (
          SELECT trade_date, ts_code
          FROM rawdata.stock_blocktrade WHERE trade_date = ANY(%(days)s)
          GROUP BY trade_date, ts_code HAVING min(print_no)<>1 OR max(print_no)<>count(*) OR count(distinct print_no)<>count(*)
        ) duplicated
        """,
        params,
    )
    missing_days = [
        row[0]
        for row in db.query(
            """
            SELECT c.cal_date FROM rawdata.others_calendar c
            WHERE c.exchange = 'SSE' AND c.is_open = 1 AND c.cal_date = ANY(%(days)s)
              AND NOT EXISTS (
                SELECT 1 FROM rawdata.stock_blocktrade b WHERE b.trade_date = c.cal_date)
            ORDER BY c.cal_date
            """,
            params,
        )
    ]
    bad_samples: list[Any] = []
    if counts[1] or counts[2] or duplicates:
        bad_samples = [
            row[0]
            for row in db.query(
                """
                SELECT to_jsonb(b) FROM rawdata.stock_blocktrade b
                WHERE b.trade_date = ANY(%(days)s)
                  AND (b.volume <= 0 OR b.price <= 0 OR b.volume < 0 OR b.price < 0 OR b.amount < 0)
                ORDER BY b.trade_date DESC, b.ts_code LIMIT %(limit)s
                """,
                params,
            )
        ]
    return [
        finding(
            "blocktrade.values",
            HARD,
            counts[1] + counts[2],
            "block trade price and volume are positive",
            f"{counts[1] + counts[2]} block trade row(s) with non-positive or negative values",
            {"rows": counts[0], "nonpositive": counts[1], "negative": counts[2]},
            bad_samples,
        ),
        finding(
            "blocktrade.duplicate_rows",
            HARD,
            duplicates or 0,
            "block trade slots are contiguous and unique",
            f"{duplicates} invalid block trade slot group(s)",
            {"duplicate_rows": duplicates},
        ),
        finding(
            "blocktrade.missing_days",
            WARN,
            len(missing_days),
            "block trades present on every window day",
            f"block trades absent on {len(missing_days)} window day(s)",
            {"missing_days": missing_days},
        ),
    ]


def _winner_cte(spec: FinancialSpec) -> str:
    data_filter = ""
    if spec.data_fields:
        joined = " OR ".join(f"s.{_identifier(field)} IS NOT NULL" for field in spec.data_fields)
        data_filter = f"AND ({joined})"
    return f"""
    WITH src AS (
        SELECT {_code('s')} AS code, s.end_date, {_public_date('s')} AS pub,
               s.update_time AS ut, md5(row_to_json(s)::text) AS h
        FROM {_qualified(spec.source)} s
        WHERE (s.report_type = 1 OR s.report_type IS NULL)
          AND s.ts_code IS NOT NULL AND s.end_date IS NOT NULL
          AND COALESCE(s.f_ann_date, s.ann_date) IS NOT NULL
          AND {_public_date('s')} BETWEEN %(start)s AND %(end)s
          {data_filter}
    ), win AS (
        SELECT DISTINCT ON (code, end_date, pub) code, end_date, pub, ut, h
        FROM src
        ORDER BY code, end_date, pub, ut DESC NULLS LAST, h DESC
    )
    """


def _join_pit(spec: FinancialSpec) -> str:
    return f"""
        LEFT JOIN {_qualified(spec.pit)} p
          ON p.ts_code = win.code AND p.end_date = win.end_date
         AND p.ann_date = win.pub AND p.data_source = 'report'
    """


def check_financial_sync(
    db: ReadOnlyDatabase, as_of: date, lookback_days: int, sample_limit: int
) -> list[Finding]:
    start = as_of - timedelta(days=lookback_days)
    params = {"start": start, "end": as_of, "limit": sample_limit}
    findings: list[Finding] = []
    for spec in FINANCIAL_SPECS:
        cte = _winner_cte(spec)
        row = db.query(
            cte
            + f"""
            SELECT count(*), count(p.source_version_hash),
                   count(*) FILTER (WHERE p.source_version_hash = win.h),
                   count(*) FILTER (WHERE p.source_version_hash IS NULL),
                   count(*) FILTER (WHERE p.source_version_hash IS NOT NULL
                                    AND p.source_version_hash <> win.h),
                   count(*) FILTER (WHERE p.source_version_hash IS NOT NULL
                                    AND p.source_version_hash <> win.h
                                    AND (COALESCE(win.ut, '-infinity'::timestamp), win.h)
                                      > (COALESCE(p.source_update_time, '-infinity'::timestamp),
                                         COALESCE(p.source_version_hash, '')))
            FROM win {_join_pit(spec)}
            """,
            params,
        )[0]
        winners, present, equal, missing, hash_diff, source_newer = row
        metrics = {
            "source": spec.source,
            "pit": spec.pit,
            "window_start": start,
            "window_end": as_of,
            "source_versions": winners,
            "pit_present": present,
            "hash_equal": equal,
            "missing_in_pit": missing,
            "hash_diff": hash_diff,
            "source_newer_than_pit": source_newer,
        }
        # A newer source version on an existing key is always a correction that must land.
        corrections = finding(
            f"financial.sync_{spec.name}.corrections",
            HARD,
            source_newer,
            f"{spec.name}: no unsynced correction in the window",
            f"{spec.name}: {source_newer} source version(s) are newer than PIT",
            metrics,
        )
        findings.append(corrections)
        if not spec.quarterized:
            # These managers persist every eligible source version, so a gap is a real defect.
            missing_finding = finding(
                f"financial.sync_{spec.name}.missing",
                HARD,
                missing,
                f"{spec.name}: every source version reached PIT",
                f"{spec.name}: {missing} source version(s) missing from PIT",
                metrics,
            )
            findings.append(missing_finding)
        else:
            # pit_income_quarterly stores single-quarter values and deliberately drops rows it
            # cannot quarterize, so a gap is only a warning unless a prior quarter existed.
            classification = db.query(
                cte
                + f"""
                , miss AS (
                    SELECT win.* FROM win {_join_pit(spec)}
                    WHERE p.source_version_hash IS NULL
                )
                SELECT count(*),
                       count(*) FILTER (WHERE extract(month FROM miss.end_date)::int <> 3
                         AND NOT EXISTS (
                           SELECT 1 FROM {_qualified(spec.source)} q
                           WHERE {_code('q')} = miss.code
                             AND q.end_date = (date_trunc('quarter', miss.end_date)::date - 1)
                             AND (q.report_type = 1 OR q.report_type IS NULL)
                             AND {_public_date('q')} <= miss.pub))
                FROM miss
                """,
                params,
            )[0]
            by_design = classification[1]
            review = classification[0] - by_design
            missing_finding = finding(
                f"financial.sync_{spec.name}.missing",
                WARN,
                review,
                f"{spec.name}: no quarterizable source version is missing",
                f"{spec.name}: {review} quarterizable source version(s) missing from PIT",
                {**metrics, "missing_without_prior_quarter": by_design, "missing_review": review},
            )
            findings.append(missing_finding)
            findings.append(
                note(
                    f"financial.sync_{spec.name}.missing_by_design",
                    f"{spec.name}: {by_design} source version(s) lack the prior quarter PIT needs",
                    {"missing_without_prior_quarter": by_design},
                )
            )
        if missing or source_newer:
            sample_rows = [
                item[0]
                for item in db.query(
                    cte
                    + f"""
                    SELECT to_jsonb(win) || jsonb_build_object(
                             'pit_present', p.source_version_hash IS NOT NULL,
                             'pit_hash', p.source_version_hash,
                             'pit_update_time', p.source_update_time)
                    FROM win {_join_pit(spec)}
                    WHERE p.source_version_hash IS NULL
                       OR (p.source_version_hash <> win.h
                           AND (COALESCE(win.ut, '-infinity'::timestamp), win.h)
                             > (COALESCE(p.source_update_time, '-infinity'::timestamp),
                                COALESCE(p.source_version_hash, '')))
                    ORDER BY win.pub DESC, win.code LIMIT %(limit)s
                    """,
                    params,
                )
            ]
            corrections.samples = sample_rows
            missing_finding.samples = sample_rows
        orphans = db.scalar(
            cte
            + f"""
            SELECT count(*) FROM {_qualified(spec.pit)} p
            WHERE p.data_source = 'report' AND p.ann_date BETWEEN %(start)s AND %(end)s
              AND NOT EXISTS (
                SELECT 1 FROM win w
                WHERE w.code = p.ts_code AND w.end_date = p.end_date AND w.pub = p.ann_date)
            """,
            params,
        )
        multi_version = db.scalar(
            cte
            + """
            SELECT count(*) FROM (
              SELECT code, end_date, pub FROM src GROUP BY code, end_date, pub HAVING count(*) > 1
            ) duplicated
            """,
            params,
        )
        findings.append(
            note(
                f"financial.sync_{spec.name}.provenance",
                f"{spec.name}: PIT rows without a current source version and multi-version source keys",
                {"pit_orphans": orphans, "source_multi_version_keys": multi_version},
            )
        )
    return findings


def _numeric_columns(db: ReadOnlyDatabase, relation: str) -> list[str]:
    schema, _, table = relation.partition(".")
    rows = db.query(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = %(schema)s AND table_name = %(table)s
          AND data_type IN ('numeric', 'double precision', 'real')
        ORDER BY ordinal_position
        """,
        {"schema": schema, "table": table},
    )
    return [_identifier(row[0]) for row in rows]


def _nan_scan(
    db: ReadOnlyDatabase,
    relation: str,
    window_sql: str | None,
    params: dict[str, Any],
    sample_limit: int,
) -> dict[str, Any]:
    columns = _numeric_columns(db, relation)
    if not columns:
        return {"columns": [], "rows_scanned": 0, "counts": {}, "rows": []}
    sums = ", ".join(f"coalesce(sum(({column} = 'NaN')::int), 0)" for column in columns)
    where = f"WHERE {window_sql}" if window_sql else ""
    row = db.query(
        f"SELECT count(*), {sums} FROM {_qualified(relation)} t {where}",
        params,
    )[0]
    counts = {column: value for column, value in zip(columns, row[1:]) if value}
    samples: list[Any] = []
    if counts:
        predicate = " OR ".join(f"t.{column} = 'NaN'" for column in counts)
        clause = f"{where} AND ({predicate})" if where else f"WHERE ({predicate})"
        samples = [
            item[0]
            for item in db.query(
                f"SELECT to_jsonb(t) FROM {_qualified(relation)} t {clause} LIMIT %(limit)s",
                {**params, "limit": sample_limit},
            )
        ]
    return {"columns": columns, "rows_scanned": row[0], "counts": counts, "rows": samples}


def _window_sql(kind: str) -> str | None:
    if kind == "daily":
        return "t.trade_date = ANY(%(days)s)"
    if kind == "public_date":
        return "GREATEST(t.ann_date, COALESCE(t.f_ann_date, t.ann_date)) BETWEEN %(start)s AND %(end)s"
    if kind in {"ann_date", "valid_from"}:
        return f"t.{kind} BETWEEN %(start)s AND %(end)s"
    return None


def check_nan(
    db: ReadOnlyDatabase,
    as_of: date,
    days: list[date],
    lookback_days: int,
    sample_limit: int,
) -> list[Finding]:
    start = as_of - timedelta(days=lookback_days)
    params = {
        "days": days,
        "start": start,
        "end": as_of,
        "limit": sample_limit,
    }
    findings: list[Finding] = []
    for target in CONTRACT_NAN_TARGETS:
        relation = target["relation"]
        window_sql = _window_sql(target["window"])
        scanned = _nan_scan(db, relation, window_sql if target["window"] == "daily" else None, params, sample_limit)
        # Full financial histories are small enough for nightly checks. Daily market
        # panels run only for the selected open days, including TinySoft observations.
        if not scanned["columns"]:
            raise RuntimeError(f"No numeric columns found for {relation}")
        hits = sum(scanned["counts"].values())
        findings.append(finding(
            f"nan.{relation}", HARD, hits, f"{relation}: no numeric NaN",
            f"{relation}: {hits} numeric NaN cells",
            {"scope": "recent_days" if target["window"] == "daily" else "full_history",
             "columns": scanned["counts"], "rows_scanned": scanned["rows_scanned"]},
            scanned["rows"],
        ))
    return findings


def _capex_key(item: dict) -> tuple:
    return tuple(item.get(k) for k in ("ts_code", "report_period", "valid_from", "source_version_hash")) + (
        Decimal(str(item["capex_cash_ytd"])) if item.get("capex_cash_ytd") is not None else None,
    )


def _reviewed_capex() -> dict[tuple, str]:
    # Rows independently reviewed against the exact dated source report.
    # The secondary provider may only have a later restatement.
    path = Path(__file__).with_name("fcf_capex_review.csv")
    if not path.is_file():
        return {}
    with path.open(encoding="utf-8", newline="") as stream:
        return {_capex_key(r): r["tinysoft_48"] for r in csv.DictReader(stream)}


def check_fcf(db: ReadOnlyDatabase, as_of: date, sample_limit: int) -> list[Finding]:
    params = {"as_of": as_of, "limit": sample_limit}
    row = db.query(
        """
        SELECT count(*),
               count(*) FILTER (WHERE valid_until_exclusive IS NOT NULL
                                AND valid_until_exclusive <= valid_from),
               count(*) FILTER (WHERE operating_cash_ytd IS NOT NULL AND capex_cash_ytd IS NOT NULL
                                AND operating_less_capex_ytd IS DISTINCT FROM
                                    operating_cash_ytd - capex_cash_ytd),
               count(*) FILTER (WHERE capex_cash_ytd < 0),
               count(*) FILTER (WHERE tushare_free_cashflow IS NULL),
               count(*) FILTER (WHERE operating_less_capex_ytd IS NULL),
               count(*) FILTER (WHERE tushare_free_cashflow IS NOT NULL
                                AND operating_less_capex_ytd IS NOT NULL
                                AND abs(tushare_free_cashflow - operating_less_capex_ytd) > 1),
               count(*) FILTER (WHERE valid_from > %(as_of)s)
        FROM features.stock_fcf_scope
        """,
        params,
    )[0]
    broken_partitions = db.scalar(
        """
        SELECT count(*) FROM (
          SELECT ts_code, report_period FROM features.stock_fcf_scope
          GROUP BY ts_code, report_period
          HAVING count(*) FILTER (WHERE valid_until_exclusive IS NULL) <> 1
        ) broken
        """,
        params,
    )
    metrics = {
        "rows": row[0],
        "bad_window": row[1],
        "proxy_mismatch": row[2],
        "capex_negative": row[3],
        "vendor_free_cashflow_null": row[4],
        "proxy_null": row[5],
        "vendor_vs_proxy_divergent": row[6],
        "versions_after_as_of": row[7],
        "partitions_without_single_open_version": broken_partitions,
    }
    capex_samples: list[Any] = []
    reviewed = Counter()
    if row[3]:
        versions = _reviewed_capex()
        negatives = db.query(
            """
            SELECT to_jsonb(f) || jsonb_build_object(
                   'capex_cash_ytd', f.capex_cash_ytd::text,
                   'raw_match', EXISTS (
                      SELECT 1 FROM rawdata.fina_cashflow r
                      WHERE r.ts_code = f.ts_code AND r.end_date = f.report_period
                        AND r.ann_date = f.source_ann_date AND r.report_type = 1
                        AND r.f_ann_date IS NOT DISTINCT FROM f.source_f_ann_date
                        AND r.n_cashflow_act IS NOT DISTINCT FROM f.operating_cash_ytd
                        AND r.free_cashflow IS NOT DISTINCT FROM f.tushare_free_cashflow
                        AND r.c_pay_acq_const_fiolta = f.capex_cash_ytd))
            FROM features.stock_fcf_scope f
            WHERE f.capex_cash_ytd < 0
            ORDER BY f.valid_from DESC, f.ts_code
            """,
            params,
        )
        for (item,) in negatives:
            key = _capex_key(item)
            if item.get("raw_match") is True and key in versions:
                reviewed[versions.pop(key)] += 1
            elif len(capex_samples) < sample_limit:
                capex_samples.append(item)
    unknown = row[3] - sum(reviewed.values())
    sign_metrics = {
        "capex_negative": row[3], "reviewed_source_matches": sum(reviewed.values()),
        "unreviewed_or_changed": unknown, "tinysoft_48_comparison": dict(reviewed),
    }
    return [
        finding(
            "fcf.version_window",
            HARD,
            row[1] + (broken_partitions or 0),
            "every FCF version window is ordered and closed exactly once",
            f"{row[1]} inverted window(s) and {broken_partitions} partition(s) without one open version",
            metrics,
        ),
        finding(
            "fcf.proxy_identity",
            HARD,
            row[2],
            "operating_less_capex_ytd equals operating cash minus capex",
            f"{row[2]} row(s) break the operating-less-capex identity",
            {"proxy_mismatch": row[2]},
        ),
        finding(
            "fcf.capex_sign",
            WARN,
            unknown,
            f"{row[3]} signed negative outflow(s) agree with reviewed source versions",
            f"{unknown} new, changed or unmatched negative capex outflow(s)",
            sign_metrics,
            capex_samples,
        ),
        note(
            "fcf.caliber",
            "vendor free cash flow and the YTD operating-less-capex proxy are separate calibers",
            metrics,
        ),
    ]


def build_report(
    db: ReadOnlyDatabase,
    as_of: date,
    *,
    window_days: int = DEFAULT_WINDOW_DAYS,
    lookback_days: int = DEFAULT_FINANCIAL_LOOKBACK_DAYS,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
    database_label: str = "",
) -> dict[str, Any]:
    days, findings = check_calendar(db, as_of, window_days)
    window = days[:window_days]
    expected = days[0] if days else None
    findings.extend(check_watermarks(db, as_of, expected))
    findings.extend(check_daily_scope(db, window, sample_limit))
    findings.extend(check_daily_values(db, window, sample_limit))
    findings.extend(check_blocktrade(db, window, sample_limit))
    findings.extend(check_financial_sync(db, as_of, lookback_days, sample_limit))
    findings.extend(check_fcf(db, as_of, sample_limit))
    findings.extend(check_nan(db, as_of, window, lookback_days, sample_limit))

    hard = [item for item in findings if item.is_anomaly and item.severity == HARD]
    warn = [item for item in findings if item.is_anomaly and item.severity == WARN]
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
        "as_of": as_of.isoformat(),
        "expected_trading_day": expected.isoformat() if expected else None,
        "window": [day.isoformat() for day in window],
        "database": database_label,
        "options": {
            "window_days": window_days,
            "financial_lookback_days": lookback_days,
            "sample_limit": sample_limit,
        },
        "summary": {
            "status": "failed" if hard else "ok",
            "hard_anomalies": len(hard),
            "warnings": len(warn),
            "checks": len(findings),
            "hard_check_ids": [item.check_id for item in hard],
            "warning_check_ids": [item.check_id for item in warn],
        },
        "findings": [item.to_dict() for item in findings],
        "_samples": {item.check_id: json_safe(item.samples) for item in findings if item.samples},
    }


def write_outputs(report: dict[str, Any], out_dir: Path) -> dict[str, str]:
    samples = report.pop("_samples", {})
    out_dir.mkdir(parents=True, exist_ok=True)
    archive_dir = out_dir / "archive"
    samples_dir = out_dir / "samples"
    archive_dir.mkdir(exist_ok=True)
    samples_dir.mkdir(exist_ok=True)

    as_of = report["as_of"]
    archive_path = archive_dir / f"alpha_quality_{as_of}.json"
    samples_path = samples_dir / f"alpha_quality_{as_of}_samples.json"
    latest_path = out_dir / "latest.json"

    report["archive_file"] = str(archive_path)
    report["samples_file"] = str(samples_path)
    payload = json.dumps(report, ensure_ascii=False, indent=2, default=str)
    archive_path.write_text(payload, encoding="utf-8")
    latest_path.write_text(payload, encoding="utf-8")
    samples_path.write_text(
        json.dumps({"as_of": as_of, "samples": samples}, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    return {
        "latest": str(latest_path),
        "archive": str(archive_path),
        "samples": str(samples_path),
    }


def exit_code(report: dict[str, Any]) -> int:
    return EXIT_HARD if report["summary"]["hard_anomalies"] else EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", required=True, help="Shanghai calendar date, YYYY-MM-DD")
    parser.add_argument("--out", required=True, help="output directory for latest.json and archives")
    parser.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    parser.add_argument("--financial-lookback-days", type=int, default=DEFAULT_FINANCIAL_LOOKBACK_DAYS)
    parser.add_argument("--sample-limit", type=int, default=DEFAULT_SAMPLE_LIMIT)
    args = parser.parse_args(argv)

    try:
        as_of = parse_as_of(args.as_of)
        if as_of > shanghai_today():
            raise UsageError("--as-of is later than the current Shanghai date")
        if args.window_days < 1 or args.financial_lookback_days < 1 or args.sample_limit < 1:
            raise UsageError("window, lookback and sample limits must be positive")
    except UsageError as exc:
        print(f"alpha_quality: {exc}", file=sys.stderr)
        return EXIT_ERROR

    dsn = get_database_url()
    if not dsn:
        print("alpha_quality: database url is not configured", file=sys.stderr)
        return EXIT_ERROR

    db = ReadOnlyDatabase(dsn)
    try:
        report = build_report(
            db,
            as_of,
            window_days=args.window_days,
            lookback_days=args.financial_lookback_days,
            sample_limit=args.sample_limit,
            database_label=redact_url(dsn),
        )
    finally:
        db.close()

    paths = write_outputs(report, Path(args.out))
    summary = report["summary"]
    print(
        f"alpha_quality as_of={report['as_of']} expected={report['expected_trading_day']} "
        f"status={summary['status']} hard={summary['hard_anomalies']} warn={summary['warnings']}"
    )
    for check_id in summary["hard_check_ids"]:
        print(f"  hard: {check_id}")
    for check_id in summary["warning_check_ids"]:
        print(f"  warn: {check_id}")
    print(f"  report: {paths['latest']}")
    return exit_code(report)


if __name__ == "__main__":
    sys.exit(main())
