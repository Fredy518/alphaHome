"""Unit tests for the read-only AlphaDB quality monitor.

No test touches a database: every check runs against a fake that answers the exact
statements the monitor issues and refuses anything it does not expect.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.maintenance import alpha_quality as aq

AS_OF = date(2026, 12, 16)
WINDOW = [date(2026, 12, 16), date(2026, 12, 15), date(2026, 12, 14), date(2026, 12, 11), date(2026, 12, 10)]


class FakeDatabase:
    """Answer only the statements a test declares; anything else is a test failure."""

    def __init__(self, responses):
        self.responses = list(responses.items()) if isinstance(responses, dict) else list(responses)
        self.calls: list[tuple[str, dict]] = []

    def query(self, sql, params=None):
        normalized = " ".join(sql.split())
        self.calls.append((normalized, params or {}))
        for needle, response in self.responses:
            if needle in normalized:
                if callable(response):
                    return list(response(normalized, params or {}))
                return list(response)
        raise AssertionError(f"unexpected query: {normalized[:240]}")

    def scalar(self, sql, params=None):
        rows = self.query(sql, params)
        return rows[0][0] if rows and rows[0] else None

    def close(self):
        pass


def by_id(findings):
    return {item.check_id: item for item in findings}


# --------------------------------------------------------------------------- pure helpers


def test_parse_as_of_accepts_iso_and_rejects_anything_else():
    assert aq.parse_as_of("2026-12-16") == date(2026, 12, 16)
    with pytest.raises(aq.UsageError):
        aq.parse_as_of("2026/12/16")


def test_select_expected_days_keeps_calendar_order_and_deduplicates():
    rows = [(date(2026, 12, 16),), (date(2026, 12, 16),), (date(2026, 12, 15),), (date(2026, 12, 14),)]
    assert aq.select_expected_days(rows, 2) == [date(2026, 12, 16), date(2026, 12, 15)]
    assert aq.select_expected_days([], 5) == []


def test_select_expected_days_normalises_timestamps():
    rows = [(datetime(2026, 12, 16, 0, 0),)]
    assert aq.select_expected_days(rows, 1) == [date(2026, 12, 16)]


@pytest.mark.parametrize(
    "sql",
    [
        "delete from rawdata.stock_daily",
        "update pit.pit_cashflow_quarterly set net_profit = 1",
        "insert into features.tinysoft_daily_scope_input values (1)",
        "select 1; drop table rawdata.stock_daily",
        "create table x as select 1",
        "copy rawdata.stock_daily to stdout",
    ],
)
def test_assert_read_only_rejects_everything_but_a_single_read(sql):
    with pytest.raises(aq.ReadOnlyViolation):
        aq.assert_read_only(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "select 1",
        "  WITH x AS (SELECT 1) SELECT * FROM x  ",
        "select 1;",
    ],
)
def test_assert_read_only_allows_reads(sql):
    aq.assert_read_only(sql)


def test_json_safe_never_emits_bare_nan_or_infinity():
    payload = aq.json_safe(
        {
            "nan": Decimal("NaN"),
            "inf": Decimal("Infinity"),
            "float_nan": float("nan"),
            "when": date(2026, 12, 16),
            "nested": [Decimal("1.5"), {"deep": Decimal("-Infinity")}],
        }
    )
    assert payload["nan"] == "NaN"
    assert payload["inf"] == "Infinity"
    assert payload["float_nan"] == "NaN"
    assert payload["when"] == "2026-12-16"
    assert payload["nested"][1]["deep"] == "-Infinity"
    json.dumps(payload, allow_nan=False)


def test_finding_marks_anomaly_only_when_counted():
    clean = aq.finding("x", aq.HARD, 0, "ok", "bad")
    broken = aq.finding("x", aq.HARD, 2, "ok", "bad")
    assert clean.status == "ok" and not clean.is_anomaly
    assert broken.status == "anomaly" and broken.is_anomaly
    assert aq.note("y", "informational").severity == aq.INFO


def test_exit_code_is_two_only_for_hard_anomalies():
    assert aq.exit_code({"summary": {"hard_anomalies": 0}}) == aq.EXIT_OK
    assert aq.exit_code({"summary": {"hard_anomalies": 1}}) == aq.EXIT_HARD


# --------------------------------------------------------------------------- read-only session


def test_read_only_database_opens_a_read_only_session_and_refuses_writes():
    sessions = []

    class Cursor:
        def __init__(self):
            self.executed = []

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params):
            self.executed.append(sql)

        def fetchall(self):
            return [(1,)]

    class Connection:
        def set_session(self, **kwargs):
            sessions.append(kwargs)

        def cursor(self):
            return Cursor()

        def rollback(self):
            pass

        def close(self):
            pass

    connections = []

    def connect(dsn):
        connections.append(dsn)
        return Connection()

    original = aq.psycopg2
    aq.psycopg2 = SimpleNamespace(connect=connect)
    try:
        db = aq.ReadOnlyDatabase("postgresql://localhost:5432/alphadb")
        assert db.query("select 1") == [(1,)]
        with pytest.raises(aq.ReadOnlyViolation):
            db.query("delete from rawdata.stock_daily")
        db.close()
    finally:
        aq.psycopg2 = original

    assert connections == ["postgresql://localhost:5432/alphadb"]
    assert sessions == [{"readonly": True, "autocommit": False}]


# --------------------------------------------------------------------------- calendar


def test_check_calendar_reports_expected_day_and_coverage():
    db = FakeDatabase(
        {
            "is_open = 1 AND cal_date <= %(as_of)s": [(day,) for day in WINDOW],
            "max(cal_date), max(update_time)": [(date(2027, 12, 31), datetime(2026, 11, 5, 22, 21))],
        }
    )
    days, findings = aq.check_calendar(db, AS_OF, 5)
    assert days == WINDOW
    result = by_id(findings)
    assert result["calendar.expected_trading_day"].status == "ok"
    assert result["calendar.expected_trading_day"].metrics["expected_trading_day"] == date(2026, 12, 16)
    assert result["calendar.coverage"].status == "info"


def test_check_calendar_flags_missing_open_day_as_hard():
    db = FakeDatabase(
        {
            "is_open = 1 AND cal_date <= %(as_of)s": [],
            "max(cal_date), max(update_time)": [(date(2027, 12, 31), None)],
        }
    )
    days, findings = aq.check_calendar(db, AS_OF, 5)
    assert days == []
    assert by_id(findings)["calendar.expected_trading_day"].is_anomaly


def test_check_calendar_warns_when_calendar_ends_before_as_of():
    db = FakeDatabase(
        {
            "is_open = 1 AND cal_date <= %(as_of)s": [(day,) for day in WINDOW],
            "max(cal_date), max(update_time)": [(date(2026, 12, 1), None)],
        }
    )
    _, findings = aq.check_calendar(db, AS_OF, 5)
    assert by_id(findings)["calendar.coverage"].is_anomaly
    assert by_id(findings)["calendar.coverage"].severity == aq.WARN


# --------------------------------------------------------------------------- watermarks


def test_check_watermarks_flags_daily_bars_behind_expected_day():
    db = FakeDatabase(
        {
            "max(trade_date) FROM rawdata.stock_daily": [(date(2026, 12, 15),)],
            "max(trade_date) FROM rawdata.stock_blocktrade": [(date(2026, 12, 16),)],
            "max(trade_date) FROM features.tinysoft_daily_scope_input": [(date(2026, 12, 16),)],
        }
    )
    result = by_id(aq.check_watermarks(db, AS_OF, date(2026, 12, 16)))
    assert result["watermark.stock_daily"].is_anomaly
    assert result["watermark.stock_daily"].severity == aq.HARD
    assert result["watermark.stock_blocktrade"].status == "ok"


def test_check_watermarks_treats_blocktrade_and_tinysoft_lag_as_warnings():
    db = FakeDatabase(
        {
            "max(trade_date) FROM rawdata.stock_daily": [(date(2026, 12, 16),)],
            "max(trade_date) FROM rawdata.stock_blocktrade": [(None,)],
            "max(trade_date) FROM features.tinysoft_daily_scope_input": [(None,)],
        }
    )
    result = by_id(aq.check_watermarks(db, AS_OF, date(2026, 12, 16)))
    assert result["watermark.stock_daily"].status == "ok"
    assert result["watermark.stock_blocktrade"].severity == aq.WARN
    assert result["watermark.tinysoft_scope_input"].severity == aq.WARN
    assert result["watermark.tinysoft_scope_input"].is_anomaly


# --------------------------------------------------------------------------- daily scope


def _scope_db(per_day, base_rows, tiny_rows, bad_samples=(), orphans=0, orphan_samples=()):
    return FakeDatabase(
        {
            "count(*) FILTER (WHERE scope_status = 'unobserved')": per_day,
            "SELECT to_jsonb(s) FROM features.stock_daily_scope s": [(item,) for item in bad_samples],
            "SELECT count(*) FROM features.tinysoft_daily_scope_input t": [(orphans,)],
            "SELECT to_jsonb(t) FROM features.tinysoft_daily_scope_input t": [
                (item,) for item in orphan_samples
            ],
            "FROM rawdata.stock_daily WHERE trade_date = ANY(%(days)s) GROUP BY trade_date": list(base_rows),
            "FROM features.tinysoft_daily_scope_input WHERE trade_date = ANY(%(days)s) GROUP BY trade_date": list(
                tiny_rows
            ),
        }
    )


def _scope_row(day, rows=10, unobserved=0, review=0, same=6, after=3, block=1, block_only=0, unknown=0, observed=10):
    return (day, rows, unobserved, review, same, after, block, block_only, unknown, observed)


def test_check_daily_scope_clean_window_has_no_anomaly():
    per_day = [_scope_row(day) for day in sorted(WINDOW)]
    base_rows = [(day, 10) for day in WINDOW]
    tiny_rows = [(day, 10) for day in WINDOW]
    result = by_id(aq.check_daily_scope(_scope_db(per_day, base_rows, tiny_rows), WINDOW, 5))
    assert result["scope.missing_days"].status == "ok"
    assert result["scope.row_coverage"].status == "ok"
    assert result["scope.unobserved"].status == "ok"
    assert result["scope.review"].status == "ok"
    assert result["scope.unknown_status"].status == "ok"


def test_check_daily_scope_flags_unobserved_and_review_with_samples():
    per_day = [_scope_row(day) for day in sorted(WINDOW)]
    per_day[-1] = _scope_row(date(2026, 12, 16), unobserved=2, review=1, observed=7)
    base_rows = [(day, 10) for day in WINDOW]
    tiny_rows = [(day, 10) for day in WINDOW]
    sample = {"trade_date": "2026-12-16", "ts_code": "000001.SZ", "scope_status": "review"}
    result = by_id(
        aq.check_daily_scope(
            _scope_db(per_day, base_rows, tiny_rows, bad_samples=[sample]), WINDOW, 5
        )
    )
    assert result["scope.unobserved"].is_anomaly
    assert result["scope.unobserved"].severity == aq.HARD
    assert result["scope.unobserved"].metrics["unobserved"] == 2
    assert result["scope.review"].is_anomaly
    assert result["scope.review"].samples == [sample]


def test_check_daily_scope_flags_unknown_status_as_hard():
    per_day = [_scope_row(day) for day in sorted(WINDOW)]
    per_day[0] = _scope_row(date(2026, 12, 10), unknown=4)
    base_rows = [(day, 10) for day in WINDOW]
    result = by_id(aq.check_daily_scope(_scope_db(per_day, base_rows, []), WINDOW, 5))
    assert result["scope.unknown_status"].is_anomaly
    assert result["scope.unknown_status"].metrics["unknown_status"] == 4


def test_check_daily_scope_flags_missing_day_and_row_gap():
    per_day = [_scope_row(day) for day in sorted(WINDOW) if day != date(2026, 12, 16)]
    base_rows = [(day, 10) for day in WINDOW if day != date(2026, 12, 16)]
    result = by_id(aq.check_daily_scope(_scope_db(per_day, base_rows, []), WINDOW, 5))
    assert result["scope.missing_days"].is_anomaly
    assert result["scope.missing_days"].metrics["missing_days"] == [date(2026, 12, 16)]

    per_day = [_scope_row(day, rows=9 if day == date(2026, 12, 16) else 10) for day in sorted(WINDOW)]
    base_rows = [(day, 10) for day in WINDOW]
    result = by_id(aq.check_daily_scope(_scope_db(per_day, base_rows, []), WINDOW, 5))
    assert result["scope.row_coverage"].is_anomaly


def test_check_daily_scope_reports_orphan_tinysoft_rows_as_warning():
    per_day = [_scope_row(day) for day in sorted(WINDOW)]
    base_rows = [(day, 10) for day in WINDOW]
    result = by_id(
        aq.check_daily_scope(
            _scope_db(per_day, base_rows, [], orphans=3, orphan_samples=[{"ts_code": "999999.SZ"}]),
            WINDOW,
            5,
        )
    )
    orphan = result["scope.orphan_tinysoft_input"]
    assert orphan.is_anomaly and orphan.severity == aq.WARN
    assert orphan.samples == [{"ts_code": "999999.SZ"}]


def test_check_daily_scope_skips_everything_without_a_window():
    assert aq.check_daily_scope(FakeDatabase({}), [], 5) == []


# --------------------------------------------------------------------------- daily values


def _daily_db(counts, duplicates=0, jumps=(0, 0), duplicate_samples=(), value_samples=()):
    return FakeDatabase(
        {
            "count(*) FILTER (WHERE volume < 0 OR amount < 0)": [counts],
            "SELECT to_jsonb(d) FROM rawdata.stock_daily d JOIN": [(item,) for item in duplicate_samples],
            "GROUP BY trade_date, ts_code HAVING count(*) > 1": [(duplicates,)],
            "lag(amount) OVER": [jumps],
            "SELECT to_jsonb(d) FROM rawdata.stock_daily d WHERE": [(item,) for item in value_samples],
        }
    )


CLEAN_COUNTS = (100, 0, 0, 0, 0, 0, 0, 0)


def test_check_daily_values_clean_window():
    result = by_id(aq.check_daily_values(_daily_db(CLEAN_COUNTS), WINDOW, 5))
    for check_id in (
        "daily.duplicate_keys",
        "daily.negative_volume_amount",
        "daily.zero_inconsistent",
        "daily.price_inconsistent",
        "daily.vwap_out_of_range",
        "daily.amount_jump",
    ):
        assert result[check_id].status == "ok", check_id
    assert result["daily.window_metrics"].metrics["rows"] == 100


def test_check_daily_values_flags_negative_and_vwap_breaches_as_hard():
    counts = (100, 2, 1, 0, 0, 0, 3, 4)
    sample = {"ts_code": "000001.SZ", "amount": "-1"}
    result = by_id(aq.check_daily_values(_daily_db(counts, value_samples=[sample]), WINDOW, 5))
    assert result["daily.negative_volume_amount"].is_anomaly
    assert result["daily.negative_volume_amount"].samples == [sample]
    assert result["daily.zero_inconsistent"].is_anomaly
    assert result["daily.vwap_out_of_range"].metrics["vwap_below_low"] == 3
    assert result["daily.vwap_out_of_range"].metrics["vwap_above_high"] == 4


def test_check_daily_values_flags_duplicates_and_price_inconsistency():
    counts = (100, 0, 0, 0, 1, 2, 0, 0)
    result = by_id(
        aq.check_daily_values(_daily_db(counts, duplicates=2, duplicate_samples=[{"ts_code": "x"}]), WINDOW, 5)
    )
    assert result["daily.duplicate_keys"].is_anomaly
    assert result["daily.duplicate_keys"].samples == [{"ts_code": "x"}]
    assert result["daily.price_inconsistent"].metrics["ohlc_inconsistent"] == 2


def test_check_daily_values_amount_jump_is_a_warning():
    result = by_id(aq.check_daily_values(_daily_db(CLEAN_COUNTS, jumps=(1, 2)), WINDOW, 5))
    assert result["daily.amount_jump"].severity == aq.WARN
    assert result["daily.amount_jump"].is_anomaly


# --------------------------------------------------------------------------- block trade


def _block_db(counts=(10, 0, 0), duplicates=0, missing_days=(), samples=()):
    return FakeDatabase(
        {
            "count(*) FILTER (WHERE volume <= 0 OR price <= 0)": [counts],
            "GROUP BY trade_date, ts_code HAVING min(print_no)<>1": [(duplicates,)],
            "NOT EXISTS ( SELECT 1 FROM rawdata.stock_blocktrade": [(day,) for day in missing_days],
            "SELECT to_jsonb(b) FROM rawdata.stock_blocktrade b": [(item,) for item in samples],
        }
    )


def test_check_blocktrade_clean():
    result = by_id(aq.check_blocktrade(_block_db(), WINDOW, 5))
    assert result["blocktrade.values"].status == "ok"
    assert result["blocktrade.duplicate_rows"].status == "ok"
    assert result["blocktrade.missing_days"].status == "ok"


def test_check_blocktrade_flags_bad_values_and_duplicates():
    result = by_id(
        aq.check_blocktrade(
            _block_db(counts=(10, 2, 1), duplicates=1, samples=[{"ts_code": "x"}]), WINDOW, 5
        )
    )
    assert result["blocktrade.values"].is_anomaly
    assert result["blocktrade.values"].severity == aq.HARD
    assert result["blocktrade.values"].samples == [{"ts_code": "x"}]
    assert result["blocktrade.duplicate_rows"].is_anomaly


def test_check_blocktrade_missing_day_is_a_warning():
    result = by_id(aq.check_blocktrade(_block_db(missing_days=[date(2026, 12, 16)]), WINDOW, 5))
    missing = result["blocktrade.missing_days"]
    assert missing.is_anomaly and missing.severity == aq.WARN
    assert missing.metrics["missing_days"] == [date(2026, 12, 16)]


# --------------------------------------------------------------------------- financial sync


def _financial_db(sync, classification=(0, 0), samples=(), orphans=0, multi_version=0):
    responses = {
        "count(p.source_version_hash)": [sync],
        ", miss AS (": [classification],
        "SELECT to_jsonb(win) || jsonb_build_object(": [(item,) for item in samples],
        "p.data_source = 'report' AND p.ann_date BETWEEN": [(orphans,)],
        "SELECT code, end_date, pub FROM src GROUP BY code, end_date, pub HAVING count(*) > 1": [(multi_version,)],
    }
    return FakeDatabase(responses)


CLEAN_SYNC = (100, 100, 100, 0, 0, 0)


def _spec(name):
    return next(spec for spec in aq.FINANCIAL_SPECS if spec.name == name)


def test_financial_specs_cover_the_three_statements():
    assert {spec.name for spec in aq.FINANCIAL_SPECS} == {"cashflow", "balancesheet", "income"}
    assert _spec("cashflow").data_fields  # all-null rows are dropped by the cashflow manager
    assert _spec("income").quarterized is True
    assert _spec("balancesheet").quarterized is False


def test_winner_cte_applies_report_filter_alias_normalisation_and_max_version():
    sql = aq._winner_cte(_spec("cashflow"))
    assert "report_type = 1 OR s.report_type IS NULL" in sql
    assert "GREATEST(s.ann_date, COALESCE(s.f_ann_date, s.ann_date))" in sql
    assert "regexp_replace(s.ts_code, '![0-9]+', '')" in sql
    assert "ut DESC NULLS LAST, h DESC" in sql
    assert "n_cashflow_act IS NOT NULL" in sql
    assert "md5(row_to_json(s)::text)" in sql


def test_check_financial_sync_clean_cashflow_and_balance():
    db = _financial_db(CLEAN_SYNC)
    findings = aq.check_financial_sync(db, AS_OF, 180, 5)
    result = by_id(findings)
    assert result["financial.sync_cashflow.corrections"].status == "ok"
    assert result["financial.sync_cashflow.missing"].severity == aq.HARD
    assert result["financial.sync_cashflow.missing"].status == "ok"
    assert result["financial.sync_balancesheet.missing"].status == "ok"
    assert result["financial.sync_cashflow.provenance"].metrics["pit_orphans"] == 0


def test_check_financial_sync_flags_missing_cashflow_version_as_hard():
    db = _financial_db((100, 99, 99, 1, 0, 0), samples=[{"code": "000001.SZ"}])
    result = by_id(aq.check_financial_sync(db, AS_OF, 180, 5))
    missing = result["financial.sync_cashflow.missing"]
    assert missing.is_anomaly and missing.severity == aq.HARD
    assert missing.samples == [{"code": "000001.SZ"}]
    assert result["financial.sync_cashflow.corrections"].status == "ok"


def test_check_financial_sync_flags_newer_source_version_as_hard_correction():
    db = _financial_db((100, 100, 98, 0, 2, 2), samples=[{"code": "000001.SZ"}])
    result = by_id(aq.check_financial_sync(db, AS_OF, 180, 5))
    corrections = result["financial.sync_cashflow.corrections"]
    assert corrections.is_anomaly and corrections.severity == aq.HARD
    assert corrections.metrics["source_newer_than_pit"] == 2
    assert corrections.samples == [{"code": "000001.SZ"}]


def test_check_financial_sync_income_gap_is_a_warning_not_a_hard_anomaly():
    db = _financial_db((100, 90, 90, 10, 0, 0), classification=(10, 8))
    result = by_id(aq.check_financial_sync(db, AS_OF, 180, 5))
    missing = result["financial.sync_income.missing"]
    assert missing.severity == aq.WARN
    assert missing.is_anomaly
    assert missing.metrics["missing_review"] == 2
    assert missing.metrics["missing_without_prior_quarter"] == 8
    assert result["financial.sync_income.missing_by_design"].severity == aq.INFO


def test_check_financial_sync_income_gap_without_prior_quarter_stays_clean():
    db = _financial_db((100, 90, 90, 10, 0, 0), classification=(10, 10))
    result = by_id(aq.check_financial_sync(db, AS_OF, 180, 5))
    assert result["financial.sync_income.missing"].status == "ok"
    assert result["financial.sync_income.missing_by_design"].metrics["missing_without_prior_quarter"] == 10


# --------------------------------------------------------------------------- NaN scan


def _nan_db(window_counts, full_counts, columns=("amount", "volume")):
    def column_rows(sql, params):
        return [(column,) for column in columns]

    def scan_rows(sql, params):
        counts = window_counts if "WHERE" in sql else full_counts
        return [tuple([sum(counts.values())] + [counts.get(column, 0) for column in columns])]

    return FakeDatabase(
        {
            "FROM information_schema.columns WHERE table_schema = %(schema)s": column_rows,
            " = 'NaN')::int), 0)": scan_rows,
            "SELECT to_jsonb(t) FROM": [({"ts_code": "000536.SZ", "amount": "NaN"},)],
            "FROM information_schema.tables WHERE table_schema = %(schema)s": [],
        }
    )


def test_daily_nan_in_window_is_hard_with_samples():
    result = by_id(aq.check_nan(_nan_db({"amount": 2}, {"amount": 232}), AS_OF, WINDOW, 180, 5))
    window = result["nan.rawdata.stock_daily"]
    assert window.is_anomaly and window.severity == aq.HARD
    assert window.metrics["columns"] == {"amount": 2}
    assert window.samples == [{"ts_code": "000536.SZ", "amount": "NaN"}]


def test_historical_financial_nan_is_hard_without_daily_full_scan():
    result = by_id(aq.check_nan(_nan_db({}, {"amount": 232}), AS_OF, WINDOW, 180, 5))
    assert result["nan.rawdata.stock_daily"].status == "ok"
    history = result["nan.tushare.fina_income"]
    assert history.metrics["columns"] == {"amount": 232}
    assert history.is_anomaly and history.severity == aq.HARD


def test_nan_window_sql_matches_the_monitored_window():
    assert aq._window_sql("daily") == "t.trade_date = ANY(%(days)s)"
    assert "BETWEEN %(start)s AND %(end)s" in aq._window_sql("ann_date")
    assert "GREATEST(t.ann_date" in aq._window_sql("public_date")
    assert aq._window_sql("unknown") is None


def test_missing_monitored_relation_fails_closed():
    with pytest.raises(RuntimeError, match="No numeric columns"):
        aq.check_nan(_nan_db({}, {}, columns=()), AS_OF, WINDOW, 180, 5)


# --------------------------------------------------------------------------- FCF caliber


def _fcf_db(row, broken_partitions=0, samples=()):
    return FakeDatabase(
        {
            "count(*) FILTER (WHERE valid_until_exclusive IS NOT NULL": [row],
            "HAVING count(*) FILTER (WHERE valid_until_exclusive IS NULL) <> 1": [(broken_partitions,)],
            "WHERE f.capex_cash_ytd < 0": [(item,) for item in samples],
        }
    )


CLEAN_FCF = (1000, 0, 0, 0, 10, 5, 800, 0)


def test_check_fcf_clean():
    result = by_id(aq.check_fcf(_fcf_db(CLEAN_FCF), AS_OF, 5))
    assert result["fcf.version_window"].status == "ok"
    assert result["fcf.proxy_identity"].status == "ok"
    assert result["fcf.capex_sign"].status == "ok"
    assert result["fcf.caliber"].metrics["vendor_vs_proxy_divergent"] == 800


def test_check_fcf_flags_broken_window_and_proxy_identity_as_hard():
    result = by_id(aq.check_fcf(_fcf_db((1000, 2, 3, 0, 10, 5, 800, 0), broken_partitions=1), AS_OF, 5))
    assert result["fcf.version_window"].is_anomaly
    assert result["fcf.version_window"].severity == aq.HARD
    assert result["fcf.proxy_identity"].is_anomaly
    assert result["fcf.proxy_identity"].severity == aq.HARD


def test_check_fcf_negative_capex_is_a_warning_with_samples():
    result = by_id(
        aq.check_fcf(_fcf_db((1000, 0, 0, 4, 10, 5, 800, 0), samples=[{"ts_code": "x"}]), AS_OF, 5)
    )
    capex = result["fcf.capex_sign"]
    assert capex.is_anomaly and capex.severity == aq.WARN
    assert capex.samples == [{"ts_code": "x"}]


def test_check_fcf_vendor_divergence_is_reported_but_never_an_anomaly():
    result = by_id(aq.check_fcf(_fcf_db(CLEAN_FCF), AS_OF, 5))
    assert result["fcf.caliber"].status == "info"
    assert result["fcf.caliber"].severity == aq.INFO


def test_fcf_reviews_require_exact_version_amount_and_primary_report(monkeypatch):
    reviewed = dict(ts_code="600000.SH", report_period="2026-06-30", valid_from="2026-08-26",
                    source_version_hash="reviewed", capex_cash_ytd="-12.3400", raw_match=True)
    monkeypatch.setattr(aq, "_reviewed_capex", lambda: {aq._capex_key(reviewed): "same_amount"})
    for changes in ({}, {"source_version_hash": "revised"}, {"raw_match": False},
                    {"capex_cash_ytd": "-12.33"}, {"valid_from": "2026-08-27"}):
        report = _fcf_db((1000, 0, 0, 1, 10, 5, 800, 0), samples=[dict(reviewed, **changes)])
        sign = by_id(aq.check_fcf(report, AS_OF, 1))["fcf.capex_sign"]
        assert sign.is_anomaly == bool(changes)
        assert sign.metrics["capex_negative"] == 1
        assert sign.metrics["reviewed_source_matches"] == int(not changes)


def test_fcf_sample_limit_does_not_limit_detection(monkeypatch):
    reviewed = dict(ts_code="foo", report_period="2026-03-31", valid_from="2026-04-28",
                    source_version_hash="a", capex_cash_ytd="-100", raw_match=True)
    monkeypatch.setattr(aq, "_reviewed_capex", lambda: {aq._capex_key(reviewed): "not_available"})
    report = _fcf_db((1000, 0, 0, 3, 10, 5, 800, 0), samples=[reviewed, {"ts_code":"b"}, {"ts_code":"c"}])
    sign = by_id(aq.check_fcf(report, AS_OF, 1))["fcf.capex_sign"]
    assert sign.metrics["unreviewed_or_changed"] == 2
    assert sign.samples == [{"ts_code":"b"}]


# --------------------------------------------------------------------------- report and CLI


def test_write_outputs_creates_latest_archive_and_samples(tmp_path: Path):
    report = {
        "schema_version": aq.SCHEMA_VERSION,
        "as_of": "2026-12-16",
        "summary": {"status": "ok", "hard_anomalies": 0, "warnings": 0, "checks": 1,
                    "hard_check_ids": [], "warning_check_ids": []},
        "findings": [],
        "_samples": {"scope.review": [{"ts_code": "000001.SZ"}]},
    }
    paths = aq.write_outputs(report, tmp_path)
    latest = json.loads(Path(paths["latest"]).read_text(encoding="utf-8"))
    archive = json.loads(Path(paths["archive"]).read_text(encoding="utf-8"))
    samples = json.loads(Path(paths["samples"]).read_text(encoding="utf-8"))
    assert latest == archive
    assert latest["archive_file"] == paths["archive"]
    assert latest["samples_file"] == paths["samples"]
    assert samples == {"as_of": "2026-12-16", "samples": {"scope.review": [{"ts_code": "000001.SZ"}]}}
    assert Path(paths["archive"]).parent.name == "archive"
    assert "_samples" not in latest


def test_write_outputs_is_idempotent_for_the_same_as_of(tmp_path: Path):
    report = {"as_of": "2026-12-16", "summary": {}, "findings": [], "_samples": {}}
    first = aq.write_outputs(dict(report), tmp_path)
    second = aq.write_outputs(dict(report), tmp_path)
    assert first == second
    assert sorted(path.name for path in (tmp_path / "archive").iterdir()) == [
        "alpha_quality_2026-12-16.json"
    ]


def test_main_rejects_future_as_of(monkeypatch, capsys):
    monkeypatch.setattr(aq, "shanghai_today", lambda: date(2026, 12, 17))
    assert aq.main(["--as-of", "2026-12-18", "--out", "unused"]) == aq.EXIT_ERROR
    assert "later than the current Shanghai date" in capsys.readouterr().err


def test_main_rejects_malformed_as_of(capsys):
    assert aq.main(["--as-of", "16-12-2026", "--out", "unused"]) == aq.EXIT_ERROR
    assert "YYYY-MM-DD" in capsys.readouterr().err


def test_main_requires_a_database_url(monkeypatch, capsys):
    monkeypatch.setattr(aq, "shanghai_today", lambda: AS_OF)
    monkeypatch.setattr(aq, "get_database_url", lambda: None)
    assert aq.main(["--as-of", "2026-12-16", "--out", "unused"]) == aq.EXIT_ERROR
    assert "not configured" in capsys.readouterr().err


def test_main_writes_report_and_returns_hard_exit(monkeypatch, tmp_path: Path, capsys):
    monkeypatch.setattr(aq, "shanghai_today", lambda: AS_OF)
    monkeypatch.setattr(aq, "get_database_url", lambda: "postgresql://user:secret@localhost:5432/alphadb")
    monkeypatch.setattr(aq, "ReadOnlyDatabase", lambda dsn: FakeDatabase({}))

    def fake_build(db, as_of, **kwargs):
        assert kwargs["database_label"] == "postgresql://localhost:5432/alphadb"
        return {
            "as_of": as_of.isoformat(),
            "expected_trading_day": "2026-12-16",
            "summary": {
                "status": "failed",
                "hard_anomalies": 1,
                "warnings": 0,
                "checks": 1,
                "hard_check_ids": ["scope.review"],
                "warning_check_ids": [],
            },
            "findings": [],
            "_samples": {},
        }

    monkeypatch.setattr(aq, "build_report", fake_build)
    assert aq.main(["--as-of", "2026-12-16", "--out", str(tmp_path)]) == aq.EXIT_HARD
    out = capsys.readouterr().out
    assert "hard=1" in out and "scope.review" in out
    assert "secret" not in out
    assert (tmp_path / "latest.json").exists()
