"""Date-aware readers for the Excel add-in's other output layouts."""

import math
from datetime import date as Date, datetime, time as Time
from numbers import Real

import pandas as pd
from openpyxl.utils.datetime import from_excel

from ._bridge import WindExcelError, response
from ._inputs import checked, day, formula, identifiers, window
from ._quotes import _observation_date

_COUNTS = {
    "000016.SH": 50,
    "000300.SH": 300,
    "000905.SH": 500,
    "000852.SH": 1000,
    "000688.SH": 50,
    "399006.SZ": 100,
    "399001.SZ": 500,
    "000903.SH": 100,
}


def _table(fx, timeout):
    with response({"kind": "table", "formulas": [fx]}, timeout) as sheet:
        epoch = sheet.parent.epoch
        rows = []
        for cells in sheet.rows:
            row = [checked(c, fx.split("(")[0]) for c in cells]
            while row and row[-1] in (None, ""):
                row.pop()
            if row:
                rows.append(row)
        if not rows:
            raise WindExcelError(f"No rows for {fx}")
        return rows, epoch


def _num(value):
    return (
        isinstance(value, Real) and not isinstance(value, bool) and math.isfinite(value)
    )


def wset(
    dataset, windcode, date, *, expected_count=None, allow_partial=False, timeout=180
):
    """Index members or published weights. Never backdate a weight to the request date."""
    dataset = dataset.lower()
    if dataset not in ("indexconstituent", "sectorconstituent"):
        raise ValueError("Only indexconstituent and sectorconstituent are supported")
    (code,) = identifiers(windcode, "index code")
    code = code.upper()
    count = _COUNTS.get(code)
    if count is None:
        raise ValueError(
            "Index not in the controlled size list. Unrecognized WSET codes may silently default to CSI 300."
        )
    if type(allow_partial) is not bool:
        raise ValueError("allow_partial must be True or False")
    if expected_count is not None and expected_count != count:
        raise ValueError("expected_count conflicts with the index size")
    stamp = day(date)
    weighted = dataset == "indexconstituent"
    fx = formula("WSET", dataset, "date=" + stamp, "windcode=" + code)
    rows, epoch = _table(fx, timeout)
    if len(rows) != count:
        raise WindExcelError(f"WSET {code}: expected {count} members, got {len(rows)}")
    records = []
    for row in rows:
        if (weighted and len(row) not in (3, 4, 5)) or (
            not weighted and len(row) not in (3, 4)
        ):
            raise WindExcelError("Unexpected WSET layout")
        observed = _observation_date(row[0], epoch)
        if observed.isoformat() > stamp or (
            not weighted and observed.isoformat() != stamp
        ):
            raise WindExcelError("WSET date does not match the requested window")
        if (
            not isinstance(row[1], str)
            or not row[1].endswith((".SH", ".SZ", ".BJ"))
            or not row[2]
        ):
            raise WindExcelError("Invalid WSET member")
        item = dict(
            index_code=code,
            request_date=Date.fromisoformat(stamp),
            date=observed,
            code=row[1],
            name=row[2],
        )
        if weighted:
            weight = row[4] if len(row) == 5 else None
            if weight is not None and (not _num(weight) or not 0 <= weight <= 100):
                raise WindExcelError("Invalid WSET weight")
            item.update(
                industry=row[3] if len(row) >= 4 else None,
                weight_pct=weight,
                weight_date=observed if weight is not None else None,
            )
        records.append(item)
    frame = pd.DataFrame(records)
    if frame.code.duplicated().any():
        raise WindExcelError("WSET returned duplicate members")
    if weighted:
        missing = int(frame.weight_pct.isna().sum())
        total = frame.weight_pct.sum()
        complete = (
            missing == 0
            and frame.date.nunique() == 1
            and abs(total - 100) <= max(0.1, 0.0005 * count + 0.01)
        )
        if not complete and not allow_partial:
            raise WindExcelError(
                f"Incomplete WSET weights: missing={missing}, dates={frame.date.nunique()}, total={total:.4f}%. Use allow_partial=True to inspect."
            )
        frame["weight_complete"] = bool(complete)
    return frame


def tdays(start, end, calendar="SSE", *, timeout=180):
    """Return trading sessions within the requested inclusive interval."""
    start, end = window(start, end)
    (calendar,) = identifiers(calendar, "calendar")
    rows, epoch = _table(
        formula("TDAYS", start, end, "TradingCalendar=" + calendar), timeout
    )
    if any(len(row) != 1 for row in rows):
        raise WindExcelError("Unexpected TDAYS layout")
    dates = [_observation_date(r[0], epoch) for r in rows]
    if (
        dates != sorted(set(dates))
        or not start <= dates[0].isoformat() <= dates[-1].isoformat() <= end
    ):
        raise WindExcelError("Invalid trading dates")
    return pd.DataFrame({"date": dates})


def tdays_count(start, end, calendar="SSE", *, timeout=180):
    start, end = window(start, end)
    (calendar,) = identifiers(calendar, "calendar")
    rows, _ = _table(
        formula("TDAYSCOUNT", start, end, "TradingCalendar=" + calendar), timeout
    )
    n = rows[0][0]
    if (
        len(rows) != 1
        or len(rows[0]) != 1
        or not _num(n)
        or n != int(n)
        or not 0 <= n <= (Date.fromisoformat(end) - Date.fromisoformat(start)).days + 1
    ):
        raise WindExcelError("Invalid TDAYSCOUNT response")
    return int(n)


def _stamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("/", "-"))
    if not isinstance(value, datetime) or value.tzinfo is not None or value.microsecond:
        raise ValueError(
            "Use local market timestamps without UTC offsets or fractional seconds"
        )
    return value


def wsi(code, field, start, end, *, minutes=5, timeout=180):
    """Request a single minute-bar field. Timestamps retain their local time."""
    (code,) = identifiers(code, "code")
    (field,) = identifiers(field, "field")
    start, end = _stamp(start), _stamp(end)
    if start >= end or type(minutes) is not int or minutes not in (1, 5, 15, 30, 60):
        raise ValueError("Invalid WSI interval or bar size")
    fx = formula("WSI", code, field, str(start), str(end), f"BarSize={minutes}")
    rows, epoch = _table(fx, timeout)
    records = []
    for row in rows:
        if len(row) != 2 or not _num(row[1]):
            raise WindExcelError("Expected a WSI timestamp and numeric value")
        try:
            stamp = _stamp(from_excel(row[0], epoch) if _num(row[0]) else row[0])
        except (ValueError, OverflowError) as e:
            raise WindExcelError("Invalid WSI timestamp") from e
        if not start <= stamp <= end or (
            records and (stamp - records[-1][2]).total_seconds() < minutes * 60
        ):
            raise WindExcelError(
                "WSI timestamp out of range or not strictly increasing"
            )
        records.append((code, field, stamp, row[1]))
    return pd.DataFrame(records, columns=["code", "field", "timestamp", "value"])


def rtd_snapshot(codes, *, timeout=90):
    """One price and update clock per instrument. A clock alone does not prove freshness."""
    codes = identifiers(codes, "codes")
    fx = [
        f'=RTD("wdf.rtq",,"{code}","{item}","RT_Price")'
        for code in codes
        for item in ("Rt_Price", "Update_Time")
    ]
    request = dict(kind="wss", rows=len(codes), cols=2, formulas=fx)
    records = []
    with response(request, timeout) as sheet:
        if (sheet.max_row, sheet.max_column) != (len(codes), 2):
            raise WindExcelError("Invalid RTD shape")
        for code, row in zip(codes, sheet.rows, strict=True):
            value, clock = (checked(c, "RTD") for c in row)
            if _num(clock):
                clock = from_excel(clock, sheet.parent.epoch)
            if isinstance(clock, str):
                try:
                    clock = Time.fromisoformat(clock)
                except ValueError as exc:
                    raise WindExcelError("Invalid RTD update time") from exc
            if not _num(value) or not isinstance(clock, Time):
                raise WindExcelError("Invalid RTD price or clock")
            records.append((code, value, clock, datetime.now().astimezone()))
    return pd.DataFrame(records, columns=["code", "price", "update_time", "read_at"])
