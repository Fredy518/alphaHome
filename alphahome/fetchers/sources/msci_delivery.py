"""Read an explicitly authorized, local, six-index USD net-level delivery.

No HTTP calls and no inferred licensing. Only missing dates go to the saver.
A rounded workbook can validate an overlap but never replaces higher precision.
"""

import hashlib
import json
import math
from datetime import date
from io import BytesIO
from pathlib import Path

import pandas as pd
from openpyxl import load_workbook

NAMES = {
    "892400": {"MSCI ACWI Index"},
    "991000": {"MSCI World ex USA Index"},
    "891800": {
        "MSCI Emerging Markets Index",
        "MSCI EM (Emerging Markets) Index",
        "MSCI EM Index",
    },
    "984000": {"MSCI USA Index"},
    "990100": {"MSCI World Index"},
    "990300": {"MSCI EAFE Index"},
}


def parse_sheet(content, symbol):
    book = load_workbook(
        BytesIO(content), read_only=True, data_only=False, keep_links=False
    )
    try:
        rows = list(book["Performance Data"].iter_rows(max_col=2, values_only=True))
        if (
            len(rows) < 7
            or rows[2] != ("Index Level:", "Net")
            or rows[3] != ("Currency:", "USD")
            or rows[5][0] != "Date"
            or rows[5][1] not in NAMES[symbol]
        ):
            raise ValueError("msci_identity_or_basis")
        result = {}
        for label, value in rows[6:]:
            if label is None and value is None:
                continue
            day = date.fromisoformat(str(label))
            if (
                day in result
                or type(value) not in (float, int)
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError("msci_duplicate_or_invalid_level")
            result[day] = value
        return result
    finally:
        book.close()


def load_delivery(manifest, through):
    path = Path(manifest)
    if not path.is_absolute():
        raise ValueError("absolute_manifest_required")
    payload = path.read_bytes()
    config = json.loads(payload.decode("utf-8-sig"))
    if (
        not config.get("permission_reference")
        or config.get("internal_storage_and_validation") is not True
        or set(config["files"]) != NAMES.keys()
    ):
        raise ValueError("msci_permission_or_coverage")
    end = date.fromisoformat(config["through"])
    if end > through:
        raise ValueError("msci_future_period")
    values = {}
    for symbol, entry in config["files"].items():
        source = (path.parent / entry["file"]).resolve(strict=True)
        if (
            source.parent != path.parent.resolve()
            or not source.name.startswith(symbol + " - ")
            or not source.name.endswith("Daily.xlsx")
        ):
            raise ValueError("msci_file_binding")
        content = source.read_bytes()
        if hashlib.sha256(content).hexdigest() != entry["sha256"]:
            raise ValueError("msci_file_changed")
        values[symbol] = parse_sheet(content, symbol)
    dates = set(values["892400"])
    if not dates or max(dates) != end or any(set(v) != dates for v in values.values()):
        raise ValueError("msci_inconsistent_delivery")
    return values, hashlib.sha256(payload).hexdigest()


async def prepare_delivery(task, manifest, through):
    data, digest = load_delivery(manifest, through)
    if set(data) != set(task.symbols):
        raise ValueError("msci_registry_drift")
    first = min(data["892400"])
    end = max(data["892400"])
    rows = await task.db.fetch(
        """SELECT series_id,date,value FROM msci.global_equity_net_return
                                 WHERE date >= $1 AND date <= $2""",
        first,
        end,
    )
    prior = {key: {} for key in data}
    for row in rows:
        prior[row["series_id"]][row["date"]] = row["value"]
    changes = []
    for key, levels in data.items():
        previous = prior[key]
        if len(previous) < 5 or previous.keys() - levels.keys():
            raise ValueError("msci_unproven_overlap")
        if any(
            not math.isclose(float(v), levels[d], rel_tol=0, abs_tol=0.00000051)
            for d, v in previous.items()
        ):
            raise ValueError("msci_overlap_changed")
        # An export can span a non-trading holiday. Require every intervening
        # weekday or stop for an explicit source-calendar review.
        expected = {d.date() for d in pd.bdate_range(min(previous), end)}
        if expected - levels.keys():
            raise ValueError("msci_date_gap")
        changes.extend(
            (key, d, levels[d])
            for d in sorted(levels.keys() - previous.keys())
            if d >= min(previous)
        )
    return pd.DataFrame(changes, columns=["series_id", "date", "value"]), digest
