"""Compare the Python 1.1.0 public samples with an offline, read-only AlphaDB export.
Use only in the isolated validation environment. No DB credentials needed here.
"""

import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from math import isclose

import polars as pl


SAMPLES = {
    "ff3.M.F": "ff3",
    "ff5.M.F": "ff5",
    "mom.M.F": "ff_mom",
    "ind49.M.VW": "industry49",
    "ind49.D.VW": "industry49d",
}


def compare(folder):
    labels = json.loads((folder / "codes.json").read_text(encoding="utf-8"))
    lookup = defaultdict(dict)
    with (folder / "alpha.csv").open(encoding="utf-8", newline="") as f:
        for x in csv.DictReader(f):
            panel = x["panel_id"]
            t = x["obs_date"]
            key = t[:7] if ".M." in panel else t
            if key in lookup[panel]:
                raise ValueError("duplicate key " + panel)
            lookup[panel][key] = x["vals"].split(",")
    summary = {}
    for panel, name in SAMPLES.items():
        df = pl.read_parquet(folder / "trial" / (name + ".parquet"))
        columns = [
            s.lower().replace("-rf", "_excess").replace("rf", "risk_free")
            for s in labels[panel]
        ]
        if df.columns != ["date", *columns]:
            raise ValueError("column order drift " + panel)
        stats = dict(
            rows=df.height,
            valid=0,
            disagree=0,
            missing_preserved=0,
            missing_as_return=0,
            other_missing_mismatch=0,
        )
        data = lookup[panel]
        for t, *values in df.iter_rows():
            key = str(t)[:7] if ".M." in panel else str(t)
            expected = data.pop(key)
            for raw, v in zip(expected, values, strict=True):
                if raw == "NULL":
                    if v is None:
                        stats["missing_preserved"] += 1
                    elif any(isclose(v, s, abs_tol=1e-12) for s in [-0.9999, -9.99]):
                        stats["missing_as_return"] += 1
                    else:
                        stats["other_missing_mismatch"] += 1
                else:
                    stats["valid"] += 1
                    if v is None or not isclose(
                        float(raw) / 100, v, abs_tol=1e-12, rel_tol=0
                    ):
                        stats["disagree"] += 1
        if data:
            raise ValueError("missing keys " + panel)
        summary[panel] = stats
    return summary


if __name__ == "__main__":
    result = compare(Path(sys.argv[1]))
    print(json.dumps(result, indent=2))
    if any(
        x["disagree"] or x["missing_as_return"] or x["other_missing_mismatch"]
        for x in result.values()
    ):
        raise SystemExit(2)  # the raw adapter output is not fit to publish
