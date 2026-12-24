"""Small point-in-time requests, with explicit budgets and per-directory receipts."""

import calendar
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime
from math import isfinite
from pathlib import Path

import pandas as pd

from ._bridge import WindExcelError, response
from ._edb import _request_book, read_edb_sheet
from ._inputs import day
from ._quotes import wss_jobs

_VALUATION = ("pe_ttm", "pb_lf", "dividendyield2")
_QUOTES = {
    "bond_risk": (("CBA00101.CS", "CBA00601.CS"), ("duration", "convexity")),
    "global_value": (("SPX.GI", "HSI.HI"), _VALUATION),
    "global_value_ext": (("NDX.GI", "HSTECH.HI", "HSCEI.HI"), _VALUATION),
    "global_value_jp": (("N225.GI",), _VALUATION),
}
_EDB = {
    "credit_curve": {
        "M1004263": ("中债国开债到期收益率:1年", "%"),
        "M1004271": ("中债国开债到期收益率:10年", "%"),
        "S0059771": ("中债企业债到期收益率(AAA):1年", "%"),
        "S0059773": ("中债企业债到期收益率(AAA):3年", "%"),
        "S0059774": ("中债企业债到期收益率(AAA):5年", "%"),
        "S0059776": ("中债企业债到期收益率(AAA):10年", "%"),
    },
    "macro_month": {
        "G0002323": ("美国:ISM:制造业PMI", None),
        "G0002324": ("美国:ISM:服务业PMI", None),
        "M0001622": (
            "中国:金融机构资金来源:各项存款:境内存款:政府存款:财政性存款:人民币",
            "亿元",
        ),
        "M6179492": ("中国:社会融资规模:政府债券:当月值", "亿元"),
        "M6179495": ("中国:社会融资规模:政府债券:当月值:初值", "亿元"),
    },
}
UNITS = {
    "duration": "年",
    "convexity": "原值",
    "pe_ttm": "倍",
    "pb_lf": "倍",
    "dividendyield2": "%",
}
GROUPS = tuple(_QUOTES) + tuple(_EDB)


def snapshot_plan(group, stamp):
    """Offline exact list of requested values. Dates are observation dates."""
    if group not in GROUPS:
        raise ValueError(f"Choose a snapshot group from {GROUPS}")
    d = date.fromisoformat(day(stamp))
    if group == "macro_month" and d.day != calendar.monthrange(d.year, d.month)[1]:
        raise ValueError("macro_month requires a calendar month-end")
    if group in _QUOTES:
        codes, fields = _QUOTES[group]
        cells = [dict(code=c, field=f, unit=UNITS[f]) for c in codes for f in fields]
    else:
        cells = [
            dict(code=c, field=c, unit=u, title=t) for c, (t, u) in _EDB[group].items()
        ]
    return dict(
        group=group,
        stamp=d.isoformat(),
        api="WSS" if group in _QUOTES else "EDB",
        frequency="M" if group == "macro_month" else "D",
        values=len(cells),
        cells=cells,
    )


def _request(plan):
    cells = plan["cells"]
    stamp = plan["stamp"]
    if plan["api"] == "WSS":
        jobs = [dict(code=v["code"], field=v["field"], trade_date=stamp) for v in cells]
        result = wss_jobs(jobs).to_dict("records")
        if any(
            r["status"] != "value" or (r["code"], r["field"]) != (v["code"], v["field"])
            for r, v in zip(result, cells, strict=True)
        ):
            raise WindExcelError("Incomplete WSS snapshot")
        return [dict(**v, value=r["value"]) for v, r in zip(cells, result, strict=True)]
    codes = [v["code"] for v in cells]
    freq = plan["frequency"]
    end = stamp.replace("-", "")
    start = end if freq == "D" else end[:6] + "01"
    with response(
        {"kind": "edb", "codes": codes},
        95,
        lambda p: _request_book(p, codes, start, end, freq),
    ) as sheet:
        data = read_edb_sheet(sheet, codes, start, end, freq)
        info = {
            r[0]: r[1:] for r in sheet.iter_rows(min_row=2, max_row=9, values_only=True)
        }
        values = []
        for j, v in enumerate(cells):
            if (info["指标名称"][j], info["单位"][j]) != (v["title"], v["unit"]):
                raise WindExcelError(f"Unexpected EDB name/unit for {codes[j]}")
            rows = data[data.series_id == codes[j]]
            if len(rows) != 1 or str(rows.date.iloc[0]) != stamp:
                raise WindExcelError("Unexpected EDB observation date or missing value")
            values.append(
                dict(
                    **v,
                    value=float(rows.value.iloc[0]),
                    provider_updated=str(info["更新时间"][j]),
                )
            )
        return values


def _checked(plan, rows):
    if len(rows) != len(plan["cells"]):
        raise WindExcelError("Incomplete snapshot")
    for v, row in zip(plan["cells"], rows, strict=True):
        if any(row.get(k) != u for k, u in v.items()):
            raise WindExcelError("Snapshot code, field, title or unit mismatch")
        x = row["value"]
        if type(x) not in (float, int) or not isfinite(x) or x == 0:
            raise WindExcelError("Missing, non-finite or ambiguous zero in snapshot")
        if x < 0 and row["code"] not in ("M6179492", "M6179495"):
            raise WindExcelError("Unexpected negative value for this profile")
        if datetime.fromisoformat(row["observed_at"]).tzinfo is None:
            raise WindExcelError("Missing observation time zone")
    return pd.DataFrame(rows).assign(
        date=plan["stamp"], group=plan["group"], api=plan["api"]
    )


def read_archive(path, group, *, start=None, end=None):
    """Read the portable Wind history only. Partial dates are retained explicitly."""
    if group not in GROUPS:
        raise ValueError(f"Choose a snapshot group from {GROUPS}")
    first = day(start) if start is not None else "0001-01-01"
    last = day(end) if end is not None else "9999-12-31"
    if first > last:
        raise ValueError("start must not be later than end")
    with closing(
        sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        frame = pd.read_sql_query(
            """SELECT o.obs_date AS date, o.profile AS "group",
          o.code,o.field,o.value,o.unit,d.title,d.api,o.source,o.observed_at
          FROM observation o JOIN definition d USING(profile,code,field)
          WHERE o.profile=? AND o.obs_date BETWEEN ? AND ?
          ORDER BY 1,3,4""",
            db,
            params=(group, first, last),
        )
    if frame.duplicated(["date", "code", "field"]).any():
        raise WindExcelError("Duplicate archived observations")
    if group in _QUOTES:
        allowed = {(c, f) for c in _QUOTES[group][0] for f in _QUOTES[group][1]}
    else:
        allowed = {(code, code) for code in _EDB[group]}
    if not set(zip(frame.code, frame.field)).issubset(allowed):
        raise WindExcelError("Unknown series in archived observations")
    frame["complete"] = frame.groupby("date").field.transform("size") == len(allowed)
    return frame


def snapshot(group, stamp, *, cache_dir, max_values=0, archive=None):
    """Read cache first. Each uncached live call requires a sufficient positive budget.

    A failed or interrupted call leaves a .sent receipt so retries never request
    the same snapshot automatically. All callers must share one cache directory.
    """
    plan = snapshot_plan(group, stamp)
    key = Path(cache_dir) / f"{group}_{plan['stamp']}"
    file = key.with_suffix(".json")
    if file.exists():
        data = json.loads(file.read_text(encoding="utf8"))
        if data["plan"] != plan:
            raise WindExcelError("Cached plan mismatch")
        return _checked(plan, data["rows"])
    if archive is not None:
        saved = read_archive(archive, group, start=stamp, end=stamp)
        if not saved.empty:
            expected = {(r["code"], r["field"]) for r in plan["cells"]}
            if set(zip(saved.code, saved.field)) != expected:
                raise WindExcelError(
                    "Partial archived date. Use read_archive and request only missing fields."
                )
            return saved
    if type(max_values) is not int or max_values < plan["values"]:
        raise ValueError(f"Cache miss. Budget must cover {plan['values']} values")
    if date.fromisoformat(plan["stamp"]) > date.today():
        raise ValueError("Cannot request future observations")
    file.parent.mkdir(parents=True, exist_ok=True)
    try:
        with key.with_suffix(".sent").open("x", encoding="utf8") as f:
            json.dump(
                dict(requested_at=datetime.now().astimezone().isoformat(), plan=plan),
                f,
                ensure_ascii=False,
            )
    except FileExistsError as exc:
        raise WindExcelError(
            "Already requested. Inspect the receipt before retrying."
        ) from exc
    records = _request(plan)
    observed = datetime.now().astimezone().isoformat()
    rows = [dict(**r, observed_at=observed) for r in records]
    frame = _checked(plan, rows)
    tmp = key.with_suffix(".pending")
    with tmp.open("x", encoding="utf8") as f:
        json.dump(
            dict(plan=plan, rows=rows), f, ensure_ascii=False, allow_nan=False, indent=1
        )
    tmp.replace(file)
    return frame
