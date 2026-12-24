"""Run small, named Wind probes. No database or live trading operations."""

import json
import sys
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
OUT = ROOT / "artifacts" / "wind_excel_catalog_20261223"
sys.path.insert(0, str(ROOT / "alphahome/fetchers/sources/wind"))
import wind_excel as wind  # noqa: E402

DAY = "2026-12-18"


def candidates(name):
    for line in (HERE / f"{name}.txt").read_text(encoding="utf8").splitlines():
        if not line or line.startswith("#"):
            continue
        category, code, stamp, options, cells = line.split("|")
        for cell in cells.split():
            field, title = cell.split(":")
            yield {
                "category": category,
                "title": title,
                "code": code,
                "field": field,
                "trade_date": DAY if stamp == "D" else stamp or None,
                "options": options,
            }


def save(name, records):
    OUT.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    path = OUT / (name + ".json")
    for row in records:
        row.setdefault("tested_at", stamp)
    path.write_text(
        json.dumps(records, indent=1, ensure_ascii=False, default=str, allow_nan=False),
        encoding="utf8",
    )
    print(name, len(records), sum(x["status"] == "value" for x in records), flush=True)


def probe(name):
    jobs = list(candidates(name))
    results = []
    for offset in range(0, len(jobs), 80):
        group = jobs[offset : offset + 80]
        records = wind.wss_jobs(group, timeout=120).to_dict("records")
        for job, entry in zip(group, records, strict=True):
            results.append(
                {
                    **entry,
                    **job,
                    "api": "WSS",
                    "arguments": {
                        k: job[k] for k in ("code", "field", "trade_date", "options")
                    },
                }
            )
        save(name, results)


if __name__ == "__main__":
    for name in sys.argv[1:]:
        probe(name)
