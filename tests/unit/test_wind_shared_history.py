"""Offline tests. No provider access, Excel application or database writes."""

from datetime import date
from unittest.mock import AsyncMock
import json

import pytest
from openpyxl import Workbook

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.sources.wind import shared_archive as a
from alphahome.fetchers.tasks.macro.wind_p1_observation import WindP1Observation


@pytest.fixture()
def monthly(tmp_path):
    stamp = "monthly_20261031_20261120T100000000000"
    xlsx = tmp_path / "WindEDB_月_example.xlsx"
    registry = {**a.P1, **{c: (c, "月", "亿元") for c in a.MONTH}}
    series = {}
    receipt = {}
    wb = Workbook()
    for j, code in enumerate(sorted(a.MONTHLY), 2):
        title, freq, unit = registry[code]
        value = -14 if code == "M6179492" else (0 if code == "M0000561" else 10)
        ws = wb.active
        for n, item in enumerate([title, freq, unit, code], 3):
            ws.cell(n, j, item)
        ws.cell(10, 1, date(2026, 10, 31))
        ws.cell(10, j, value)
        series[code] = dict(
            source_file=xlsx.name,
            name=title,
            frequency=freq,
            unit=unit,
            count=1,
            observations=[dict(period_end="2026-10-31", value=value)],
        )
        receipt[code] = dict(source=xlsx.name, count=1, latest="2026-10-31", issue="")
    wb.save(xlsx)
    r = tmp_path / f"刷新核对_{stamp}.json"
    r.write_text(json.dumps(receipt), encoding="utf8")
    doc = dict(
        requested_end="2026-10-31",
        extracted_at="2026-11-20T10:00:00+08:00",
        source_file=r.name,
        source_sha256=a.sha(r.read_bytes()),
        series=series,
        workbook_sha256={xlsx.name: a.sha(xlsx.read_bytes())},
    )
    p = tmp_path / f"Wind统一刷新_{stamp}_原频率.json"
    p.write_text(json.dumps(doc), encoding="utf8")
    return p, registry, doc


def test_read_verified_only(monthly):
    p, defs, doc = monthly
    archive = a.read_archive(p, defs)
    assert len(archive.rows) == 7 and min(r[2] for r in archive.rows) == -14
    assert (
        "M0000561",
        date(2026, 10, 31),
        0,
        doc["series"]["M0000561"]["source_file"],
    ) in archive.rows
    assert a.pending_files(p.parent, {}) == [p]
    assert not a.pending_files(p.parent, {p.name: archive.fingerprint})
    other = p.with_name(p.name.replace("100000000000", "090000000000"))
    other.write_bytes(p.read_bytes())
    assert a.pending_files(p.parent, {}) == [other, p]
    with pytest.raises(ValueError, match="changed"):
        a.pending_files(p.parent, {p.name: "unverified"})


@pytest.mark.parametrize(
    "fault",
    [
        "count",
        "date",
        "name",
        "duplicate",
        "nan",
        "receipt",
        "tamper",
        "conflict",
        "missing",
        "traversal",
    ],
)
def test_reject_dirty_file(monthly, fault):
    p, defs, doc = monthly
    s = doc["series"]["G0002323"]
    row = s["observations"][0]
    if fault == "count":
        s["count"] = 2
    if fault == "date":
        row["period_end"] = "2026-10-30"
    if fault == "name":
        s["name"] = "drift"
    if fault == "duplicate":
        s["observations"].append(row.copy())
    if fault == "nan":
        row["value"] = float("nan")
    if fault == "receipt":
        doc["source_sha256"] = "0" * 64
    if fault == "tamper":
        doc["workbook_sha256"][s["source_file"]] = "0" * 64
    if fault == "conflict":
        row["value"] = 11
    if fault == "missing":
        doc["series"].pop("M0000557")
    if fault == "traversal":
        doc["source_file"] = "../outside.json"
    p.write_text(json.dumps(doc), encoding="utf8")
    with pytest.raises(ValueError):
        a.read_archive(p, defs)


@pytest.mark.asyncio
async def test_no_refresh_fallback(monkeypatch, tmp_path):
    monkeypatch.setenv("ALPHAHOME_WIND_SHARED_DIR", str(tmp_path))
    db = AsyncMock()
    db.fetch.return_value = []
    db.fetch_one.return_value = dict(n=16, cutoff=date(2025, 1, 31))
    task = WindP1Observation(db_connection=db)
    monkeypatch.setattr(task, "_ensure_table_exists", AsyncMock())
    assert (await task.execute(update_type=UpdateTypes.FULL))[
        "status"
    ] == "expected_skip"
    result = await task.execute()
    assert result["status"] == "expected_no_data" and "超过35天" in result["reason"]
    monkeypatch.setenv("ALPHAHOME_WIND_SHARED_DIR", str(tmp_path / "missing"))
    assert (await task.execute())["status"] == "error"
    db.transaction.assert_not_called()
