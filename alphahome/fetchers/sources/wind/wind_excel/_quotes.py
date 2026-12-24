"""WSS snapshots and WSD date/value pairs."""

import math
from datetime import date, datetime
from itertools import product

import pandas as pd
from openpyxl.utils.datetime import from_excel

from ._bridge import WindExcelError, response
from ._inputs import batches, checked, day, formula, identifiers, options_text, window


def wss(codes, fields, trade_date, options="", *, batch_size=100, timeout=180):
    """Return one row per code, with code, date and the requested scalar fields."""
    codes = identifiers(codes, "codes")
    fields = identifiers(fields, "fields")
    if len(fields) > 256 or {"date", "code"}.intersection(s.lower() for s in fields):
        raise ValueError(
            "Use up to 256 fields other than the reserved columns code and date"
        )
    stamp = day(trade_date)
    opts = f"tradeDate={stamp}"
    extra = options_text(options, dated=True)
    if extra:
        opts += ";" + extra
    records = []
    for group in batches(codes, batch_size, 1000):
        request = {
            "kind": "wss",
            "rows": len(group),
            "cols": len(fields),
            "formulas": [
                formula("WSS", code, field, options=opts)
                for code, field in product(group, fields)
            ],
        }
        with response(request, timeout) as sheet:
            if (sheet.max_row, sheet.max_column) != (len(group), len(fields)):
                raise WindExcelError(
                    "WSS result size does not match the requested snapshot"
                )
            for code, row in zip(group, sheet.rows, strict=True):
                values = []
                for field, cell in zip(fields, row, strict=True):
                    value = checked(cell, f"WSS {code} {field}")
                    if value == 0 and field.lower().startswith("prt_"):
                        raise WindExcelError(
                            f"Ambiguous WSS portfolio zero for {code} {field}. Inspect with wss_jobs."
                        )
                    if value in (None, ""):
                        raise WindExcelError(
                            f"Empty WSS result for {code} {field} on {stamp}"
                        )
                    values.append(value)
                records.append((code, date.fromisoformat(stamp), *values))
    return pd.DataFrame(records, columns=["code", "date", *fields])


def wss_jobs(jobs, *, batch_size=100, timeout=180):
    """Evaluate heterogeneous WSS cells, reporting blank/error cells individually.

    Pass trade_date for trading-day data or supply only options for report periods.
    A returned value is not a guarantee that the vendor honored every parameter.
    """
    tasks = []
    for job in jobs:
        (code,) = identifiers(job["code"], "code")
        (field,) = identifiers(job["field"], "field")
        stamp = day(job["trade_date"]) if job.get("trade_date") is not None else None
        opts = options_text(job.get("options", ""), dated=True)
        if stamp:
            opts = ";".join(filter(None, (f"tradeDate={stamp}", opts)))
        if not opts:
            raise ValueError("Supply trade_date or explicit WSS options")
        tasks.append((code, field, opts, formula("WSS", code, field, options=opts)))
    if not tasks:
        raise ValueError("No WSS jobs supplied")
    records = []
    for group in batches(tasks, batch_size, 1000):
        request = dict(
            kind="wss",
            rows=len(group),
            cols=1,
            allow_blank=True,
            formulas=[x[3] for x in group],
        )
        with response(request, timeout) as sheet:
            if (sheet.max_row, sheet.max_column) != (len(group), 1):
                raise WindExcelError("Unexpected WSS output shape")
            for task, (cell,) in zip(group, sheet.rows, strict=True):
                try:
                    value = checked(cell, "WSS")
                    status = "blank" if value in (None, "") else "value"
                    if value == 0 and task[1].lower().startswith("prt_"):
                        status = "ambiguous_zero"
                    error = ""
                except WindExcelError as exc:
                    value, status, error = None, "error", str(exc)
                records.append((*task, status, value, error))
    return pd.DataFrame(
        records,
        columns=["code", "field", "options", "formula", "status", "value", "error"],
        dtype=object,
    )


def _observation_date(value, epoch):
    try:
        if type(value) in (int, float):
            value = from_excel(value, epoch)
        if isinstance(value, str):
            value = datetime.strptime(value.replace("/", "-"), "%Y-%m-%d")
    except (ValueError, OverflowError) as exc:
        raise WindExcelError(f"Invalid WSD observation date: {value!r}") from exc
    if isinstance(value, datetime):
        value = value.date()
    if not isinstance(value, date):
        raise WindExcelError(f"Invalid WSD observation date: {value!r}")
    return value


def _series(group, timeout):
    formulas = [
        formula("WSD", code, field, start, end, options=options)
        for code, field, start, end, options in group
    ]
    records = [[] for _ in group]
    with response({"kind": "wsd", "formulas": formulas}, timeout) as sheet:
        if sheet.max_column not in (3 * len(group) - 1, 3 * len(group)):
            raise WindExcelError("WSD expects one date/value pair per series")
        for row in sheet.rows:
            for i, (code, field, start, end, _) in enumerate(group):
                label = f"WSD {code} {field}"
                raw_date = checked(row[3 * i], label)
                value = checked(row[3 * i + 1], label)
                if 3 * i + 2 < len(row) and row[3 * i + 2].value is not None:
                    raise WindExcelError(
                        f"{label}: unexpected spill into separator column"
                    )
                if raw_date is None and value is None:
                    continue
                stamp = _observation_date(raw_date, sheet.parent.epoch)
                if not start <= stamp.isoformat() <= end:
                    raise WindExcelError(
                        f"{label}: date {stamp} outside requested range"
                    )
                if value in (None, ""):
                    continue
                if isinstance(value, float) and not math.isfinite(value):
                    raise WindExcelError(f"{label}: invalid value at {stamp}")
                records[i].append((code, field, stamp, value))
    frames = []
    for job, rows in zip(group, records, strict=True):
        if not rows:
            raise WindExcelError(f"No WSD observations for {job[0]} {job[1]}")
        frame = pd.DataFrame(rows, columns=["code", "field", "date", "value"])
        if frame.date.duplicated().any():
            raise WindExcelError(f"Duplicate WSD dates for {job[0]} {job[1]}")
        frames.append(frame)
    return frames


def wsd_jobs(jobs, *, batch_size=5, timeout=180):
    """Return a frame per request. Jobs can have different windows and calendars."""
    group = []
    for job in jobs:
        (code,) = identifiers(job["code"], "code")
        (field,) = identifiers(job["field"], "field")
        start, end = window(job["start"], job["end"])
        group.append((code, field, start, end, options_text(job.get("options", ""))))
    if not group:
        raise ValueError("No WSD jobs supplied")
    return [
        frame
        for part in batches(group, batch_size, 100)
        for frame in _series(part, timeout)
    ]


def wsd(codes, fields, start, end, options="", *, batch_size=None, timeout=180):
    """Return code, field, date, value for each code/field pair, without forward filling."""
    codes = identifiers(codes, "codes")
    fields = identifiers(fields, "fields")
    start, end = window(start, end)
    if batch_size is None:
        batch_size = (
            12
            if (date.fromisoformat(end) - date.fromisoformat(start)).days <= 90
            else 5
        )
    jobs = [
        dict(code=code, field=field, start=start, end=end, options=options)
        for code, field in product(codes, fields)
    ]
    return pd.concat(
        wsd_jobs(jobs, batch_size=batch_size, timeout=timeout), ignore_index=True
    )
