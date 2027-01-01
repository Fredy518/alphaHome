"""Fabricated delivery, no licensed data, API or database calls."""

import hashlib
import json
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from openpyxl import Workbook

from alphahome.common.constants import UpdateTypes
from alphahome.fetchers.sources.msci_delivery import NAMES, load_delivery
from alphahome.fetchers.tasks.macro.allocation_markets import MSCIGlobalEquity

END = date(2026, 12, 29)


def fixture(tmp, *, level="Net", currency="USD", omit=False, permit=True):
    data = {
        "permission_reference": "synthetic-test",
        "internal_storage_and_validation": permit,
        "through": str(END),
        "files": {},
    }
    old = []
    for i, key in enumerate(NAMES):
        path = tmp / (key + " - Example - Daily.xlsx")
        book = Workbook()
        sheet = book.active
        sheet.title = "Performance Data"
        for row in [
            [],
            [],
            ["Index Level:", level],
            ["Currency:", currency],
            [],
            ["Date", min(NAMES[key])],
        ]:
            sheet.append(row)
        for n, day in enumerate([21, 22, 23, 24, 25, 28, 29]):
            d = date(2026, 12, day)
            if not (omit and day == 28):
                sheet.append([str(d), float(100 + i + n)])
            if n < 5:
                old.append(
                    {"series_id": key, "date": d, "value": 100 + i + n + 0.00000048}
                )
        book.save(path)
        data["files"][key] = {
            "file": path.name,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
    manifest = tmp / "delivery.json"
    manifest.write_text(json.dumps(data), encoding="utf8")
    t = MSCIGlobalEquity(
        SimpleNamespace(fetch=AsyncMock(return_value=old)),
        update_type=UpdateTypes.SMART,
        task_config={"msci_delivery": str(manifest)},
    )
    return t, manifest, old


async def test_one_batch_no_rounding_overwrite(tmp_path):
    task, _manifest, old = fixture(tmp_path)
    batches = await task.get_batch_list(end_date="20261229")
    assert len(batches) == 1
    df = await task.fetch_batch(batches[0])
    assert len(df) == 12 and df.date.min() == date(2026, 12, 28)
    old.extend(df.to_dict("records"))
    assert not await task.get_batch_list(end_date="20261229")
    assert task._smart_skip_reason == "msci_verified_unchanged"
    old[0]["value"] += 0.01
    with pytest.raises(ValueError, match="overlap_changed"):
        await task.get_batch_list(end_date="20261229")


async def test_paused_for_unattended_collection(tmp_path):
    task, _, _ = fixture(tmp_path)
    assert task.daily_update_cadence == "manual_only"
    assert (await task.execute())["status"] == "expected_skip"
    task.task_specific_config.clear()
    assert (await task.execute(explicit_delivery=True))["reason"] == "msci_daily_paused"
    assert not await task.get_batch_list(end_date="20261229")
    task.db.fetch.assert_not_awaited()


@pytest.mark.parametrize(
    "options",
    [{"level": "Price"}, {"currency": "EUR"}, {"permit": False}, {"omit": True}],
)
async def test_unusable_never_falls_back(tmp_path, options):
    task, _, _ = fixture(tmp_path, **options)
    with pytest.raises(ValueError):
        await task.get_batch_list(end_date="20261229")


def test_tamper_and_future(tmp_path):
    _, manifest, _ = fixture(tmp_path)
    with pytest.raises(ValueError, match="future"):
        load_delivery(manifest, date(2026, 12, 28))
    next(tmp_path.glob("*.xlsx")).write_bytes(b"changed")
    with pytest.raises(ValueError, match="file_changed"):
        load_delivery(manifest, END)
