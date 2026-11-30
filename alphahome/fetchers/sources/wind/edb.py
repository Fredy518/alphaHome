"""Refresh a blank native EDB request in an isolated Excel instance."""

import base64
import io
import json
import os
import subprocess
import tempfile
import zipfile
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd
from openpyxl import Workbook, load_workbook
from openpyxl.comments import Comment


def _request_book(path, codes, start, end):
    config = {
        "exportConfig": {"blankTo": 2, "blankValue": "-999999", "defaultLanguage": "cn",
                         "displayMode": "dmIndication", "infoKeepUpdate": 1, "isAsc": True,
                         "isHideBlank": False, "useLunar": False},
        "exportTitleOption": {"allTitleElements": False, "country": True, "description": True,
                              "frequency": True, "identifier": True, "sample": True, "source": True,
                              "tableName": False, "units": True, "updateDate": True,
                              "selectedTitleKeyList": ["country", "restoreName", "freq", "unit",
                                                       "code", "date", "source", "updateDate"]},
        "metric": [{"code": code, "freq": 1, "name": "", "enName": "", "unit": "", "enUnit": "",
                    "key": str(uuid4()), "extractTag": True, "groupTag": False, "parentId": 0,
                    "restore": False, "rtName": False, "expanded": False} for code in codes],
        "refreshType": 0,
        "timeFrameSetting": {"checkValid": False, "periodType": "ptObsBetween",
                             "obsFrom": start, "obsTo": end},
    }
    payload = b"EDB\x00\n\x00\x00\x00" + json.dumps(config, separators=(",", ":")).encode()
    packed = io.BytesIO()
    with zipfile.ZipFile(packed, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("0", payload)
    workbook = Workbook()
    cell = workbook.active["A1"]
    cell.value = "=edb()"
    cell.comment = Comment(base64.b64encode(packed.getvalue()).decode(), "Wind EDB")
    workbook.save(path)
    workbook.close()


def _read_book(path, codes, start, end):
    book = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = iter(book.active.values)
        metadata = {row[0]: row[1:] for row in (next(rows) for _ in range(9))}
        columns = metadata.get("指标ID", ())
        if list(columns) != list(codes) or any(freq != "日" for freq in metadata["频率"]):
            raise ValueError(f"Unexpected Wind EDB series or frequency: {columns}")
        records = []
        for row in rows:
            day = row[0]
            if not isinstance(day, datetime):
                raise ValueError(f"Invalid Wind observation date: {day!r}")
            if not start <= day.strftime("%Y%m%d") <= end:
                raise ValueError("Wind returned observations outside the requested interval")
            for code, value in zip(columns, row[1:], strict=True):
                # Excel can emit zero even with an explicit missing-value setting.
                # For TIPS only nonzero Wind prints supplement the complete FRED series.
                if value in (None, "", 0, -999999):
                    continue
                if not isinstance(value, (float, int)) or not np.isfinite(value):
                    raise ValueError(f"Invalid Wind value for {code} on {day.date()}")
                if code in ("M0067855", "G8322317") and value <= 0:
                    raise ValueError(f"Invalid USD spot quote on {day.date()}")
                records.append((day.date(), code, value))
        frame = pd.DataFrame(records, columns=["date", "series_id", "value"])
        if frame.duplicated(["date", "series_id"]).any():
            raise ValueError("Duplicate Wind observations")
        return frame
    finally:
        book.close()


def fetch_edb(codes, start, end):
    if os.name != "nt":
        raise RuntimeError("Wind EDB requires Windows, desktop Excel and the signed-in Wind Excel add-in")
    with tempfile.TemporaryDirectory(prefix="alphahome-edb-") as directory:
        path = Path(directory, "request.xlsx")
        _request_book(path, codes, start, end)
        script = Path(__file__).with_name("refresh_edb.ps1")
        subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-File", str(script),
                        "-WorkbookPath", str(path), "-FirstCode", codes[0]], check=True,
                       creationflags=subprocess.CREATE_NO_WINDOW, timeout=180)
        return _read_book(path, codes, start, end)
