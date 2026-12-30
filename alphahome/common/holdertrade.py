"""Lossless disclosure identity and validation for stk_holdertrade."""

from datetime import date, datetime
from decimal import Decimal

import pandas as pd

from .data_cleaning import normalize_database_string

FIELDS = [
    "ts_code", "ann_date", "holder_name", "holder_type", "in_de", "change_vol",
    "change_ratio", "after_share", "after_ratio", "avg_price", "total_share",
    "begin_date", "close_date",
]
KEYS = FIELDS[:3] + ["event_key"]
SCALES = (2, 6, 2, 6, 4, 2)
EVENT_SQL = """holder_type || '|' || in_de || '|' ||
    coalesce(to_char(begin_date::timestamp,'YYYYMMDD'),'-') || '|' ||
    to_char(close_date::timestamp,'YYYYMMDD')"""
CHECK_SQL = f"""CHECK (holder_type IS NOT NULL AND holder_type IN ('C','G','P')
  AND in_de IS NOT NULL AND in_de IN ('IN','DE') AND close_date IS NOT NULL
  AND event_key = ({EVENT_SQL}))"""


def day(value):
    if pd.isna(value):
        raise ValueError("missing holdertrade date")
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    s = str(value)
    if len(s) == 10 and s[4] == s[7] == "-":
        return date.fromisoformat(s)
    if len(s) != 8 or not s.isdigit():
        raise ValueError("invalid holdertrade date")
    return date(int(s[:4]), int(s[4:6]), int(s[6:]))


def event(row):
    code, ann, name, kind, side, *values, begin, end = row
    name = normalize_database_string(name)
    if not isinstance(code, str) or not code.strip() or not isinstance(name, str) or not name.strip():
        raise ValueError("missing holdertrade identity")
    if kind not in ("G", "P", "C") or side not in ("IN", "DE"):
        raise ValueError("unknown holdertrade type")
    ann, end = day(ann), day(end)
    begin = None if pd.isna(begin) else day(begin)
    start = begin.strftime("%Y%m%d") if begin else "-"
    suffix = f"{kind}|{side}|{start}|{end:%Y%m%d}"
    amounts = []
    for val, scale in zip(values, SCALES, strict=True):
        amount = None if pd.isna(val) else Decimal(str(val))
        if amount is not None and (not amount.is_finite() or amount != round(amount, scale)):
            raise ValueError("holdertrade numeric precision loss")
        amounts.append(amount)
    return (code, ann, name, kind, side, *amounts, begin, end, suffix)


def canonical(frame):
    """Reject collisions before the generic last-row-wins path, including exact duplicates."""
    if not set(FIELDS).issubset(frame.columns) or not frame.columns.is_unique:
        raise ValueError("incomplete holdertrade fields")
    rows = [event(r) for r in frame[FIELDS].itertuples(index=False, name=None)]
    result = pd.DataFrame(rows, columns=FIELDS + ["event_key"], dtype=object)
    if result.duplicated(KEYS).any():
        raise ValueError("ambiguous holdertrade event key")
    if "event_key" in frame and result.event_key.tolist() != frame.event_key.tolist():
        raise ValueError("inconsistent holdertrade event key")
    return result
