"""Refresh a blank native EDB request in an isolated Excel instance."""

import base64
import io
import json
import math
import zipfile
from datetime import datetime
from functools import partial
from uuid import uuid4

import pandas as pd
from openpyxl import Workbook
from openpyxl.comments import Comment

from ._bridge import WindExcelError, response
from ._inputs import batches, checked, identifiers, window


_FREQUENCIES = {"D": (1, "日"), "M": (4, "月")}


def _request_book(path, codes, start, end, frequency="D"):
    config = {
        "exportConfig": {
            "blankTo": 2,
            "blankValue": "-999999",
            "defaultLanguage": "cn",
            "displayMode": "dmIndication",
            "infoKeepUpdate": 1,
            "isAsc": True,
            "isHideBlank": False,
            "useLunar": False,
        },
        "exportTitleOption": {
            "allTitleElements": False,
            "country": True,
            "description": True,
            "frequency": True,
            "identifier": True,
            "sample": True,
            "source": True,
            "tableName": False,
            "units": True,
            "updateDate": True,
            "selectedTitleKeyList": [
                "country",
                "restoreName",
                "freq",
                "unit",
                "code",
                "date",
                "source",
                "updateDate",
            ],
        },
        "metric": [
            {
                "code": code,
                "freq": _FREQUENCIES[frequency][0],
                "name": "",
                "enName": "",
                "unit": "",
                "enUnit": "",
                "key": str(uuid4()),
                "extractTag": True,
                "groupTag": False,
                "parentId": 0,
                "restore": False,
                "rtName": False,
                "expanded": False,
            }
            for code in codes
        ],
        "refreshType": 0,
        "timeFrameSetting": {
            "checkValid": False,
            "periodType": "ptObsBetween",
            "obsFrom": start,
            "obsTo": end,
        },
    }
    payload = (
        b"EDB\x00\n\x00\x00\x00" + json.dumps(config, separators=(",", ":")).encode()
    )
    packed = io.BytesIO()
    with zipfile.ZipFile(packed, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("0", payload)
    workbook = Workbook()
    cell = workbook.active["A1"]
    cell.value = "=edb()"
    cell.comment = Comment(base64.b64encode(packed.getvalue()).decode(), "Wind EDB")
    workbook.save(path)
    workbook.close()


def read_edb_sheet(sheet, codes, start, end, frequency="D"):
    rows = iter(sheet.rows)
    metadata = {}
    for _ in range(9):
        row = next(rows, None)
        if not row:
            raise WindExcelError("Incomplete EDB headers")
        metadata[row[0].value] = [cell.value for cell in row[1:]]
    expected = [_FREQUENCIES[frequency][1]] * len(codes)
    if metadata.get("指标ID") != list(codes) or metadata.get("频率") != expected:
        raise WindExcelError(
            f"Unexpected Wind EDB series or frequency. Expected {codes}, {frequency} with Chinese headers."
        )
    records = []
    seen = set()
    for row in rows:
        stamp = checked(row[0], "EDB date")
        if (
            not isinstance(stamp, datetime)
            or not start <= stamp.strftime("%Y%m%d") <= end
        ):
            raise WindExcelError(f"Invalid Wind EDB date: {stamp!r}")
        if stamp.date() in seen:
            raise WindExcelError(f"Duplicate Wind EDB date: {stamp.date()}")
        seen.add(stamp.date())
        for code, cell in zip(codes, row[1:], strict=True):
            value = checked(cell, f"EDB {code}")
            if value in (None, "", -999999):
                continue
            if type(value) not in (float, int) or not math.isfinite(value):
                raise WindExcelError(
                    f"Invalid Wind EDB value for {code} on {stamp.date()}"
                )
            records.append((stamp.date(), code, value))
    if not seen:
        raise WindExcelError("Wind EDB returned headers without any dates")
    return pd.DataFrame(records, columns=["date", "series_id", "value"])


def edb(
    indicators,
    start,
    end,
    *,
    frequency="D",
    zero_policy="keep",
    batch_size=10,
    timeout=180,
):
    """Read daily (D) or monthly (M) EDB data. Wind may use zero as a placeholder."""
    codes = identifiers(indicators, "EDB indicators")
    start, end = (s.replace("-", "") for s in window(start, end))
    if frequency not in _FREQUENCIES:
        raise ValueError("frequency must be D or M")
    if zero_policy not in ("keep", "drop", "raise"):
        raise ValueError("zero_policy must be keep, drop or raise")
    frames = []
    for group in batches(codes, batch_size, 100):
        prepare = partial(
            _request_book, codes=group, start=start, end=end, frequency=frequency
        )
        with response({"kind": "edb", "codes": group}, timeout, prepare) as sheet:
            frame = read_edb_sheet(sheet, group, start, end, frequency)
        if zero_policy == "raise" and (frame.value == 0).any():
            raise WindExcelError(
                "Wind EDB returned ambiguous zeros. Check the indicator's missing-value policy."
            )
        if zero_policy == "drop":
            frame = frame[frame.value != 0]
        frames.append(frame)
    return pd.concat(frames, ignore_index=True)
