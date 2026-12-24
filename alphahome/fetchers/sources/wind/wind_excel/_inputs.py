"""Validate arguments before generating any Excel formula."""

import re
from datetime import date, datetime

from ._bridge import WindExcelError


def identifiers(values, name):
    if isinstance(values, str):
        values = values.split(",")
    try:
        items = [token.strip() if isinstance(token, str) else "" for token in values]
    except TypeError as exc:
        raise ValueError(f"Expected {name} as a string or list of strings") from exc
    if not items or any(
        not re.fullmatch(r"[a-zA-Z0-9._^:+-]{1,128}", s) for s in items
    ):
        raise ValueError(f"Invalid or empty {name}")
    if len(set(s.casefold() for s in items)) != len(items):
        raise ValueError(f"Duplicate {name}")
    return items


def day(value):
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str) and re.fullmatch(r"\d{8}|\d{4}-\d{2}-\d{2}", value):
        return datetime.strptime(value.replace("-", ""), "%Y%m%d").date().isoformat()
    raise ValueError(f"Expected YYYY-MM-DD, YYYYMMDD or a date, got {value!r}")


def window(start, end):
    start, end = day(start), day(end)
    if start > end:
        raise ValueError("start must not be later than end")
    return start, end


def options_text(options, *, dated=False):
    if (
        not isinstance(options, str)
        or len(options) > 2000
        or re.search(r'["\x00-\x1f]', options)
    ):
        raise ValueError(
            "Expected semicolon-separated key=value options without quotes or control characters"
        )
    pairs = []
    keys = {"tradedate"} if dated else set()
    for item in options.split(";"):
        if not item.strip():
            continue
        key, _, value = item.partition("=")
        key, value = key.strip(), value.strip()
        if (
            not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", key)
            or not value
            or "=" in value
            or key.lower() in keys
        ):
            raise ValueError(f"Invalid, duplicate or reserved option {key!r}")
        keys.add(key.lower())
        pairs.append(f"{key}={value}")
    return ";".join(pairs)


def formula(function, *args, options=""):
    """Arguments are validated by each public entry point before interpolation."""
    params = [*args, *options.split(";")] if options else list(args)
    if not options and function == "WSD":
        params.append("")
    return "=" + function + "(" + ",".join('"' + arg + '"' for arg in params) + ")"


def batches(items, size, limit):
    if type(size) is not int or not 1 <= size <= limit:
        raise ValueError(f"batch_size must be an integer in [1, {limit}]")
    for offset in range(0, len(items), size):
        yield items[offset : offset + size]


def checked(cell, label):
    value = cell.value
    if cell.data_type == "e" or (
        isinstance(value, str)
        and re.search(
            r"^(?:#|Fetching|Error:|Wind error|正在提取|正在获取|无权限|没有权限|未登录|请先登录|"
            r"指标错误|非法指标|无法读取数据|取数失败|数据提取失败|请求超时|无效代码|无效指标|"
            r"抱歉[，,]|无数据[！!]?|提取数据失败|参数错误|权限不足|数据权限不足|该指标暂不支持)",
            value.strip(),
            re.I,
        )
    ):
        raise WindExcelError(f"{label}: Excel or Wind returned {value!r}")
    return value
