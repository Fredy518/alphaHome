"""Validate 18 French panels and 2 FRED vintages against upstream originals.
Local feasibility run only. Never connects to AlphaDB. Arguments: trial parent, optional --fetch.
"""

import argparse
import calendar
import csv
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import io
import json
import math
from pathlib import Path
import re
import subprocess
import time
from zipfile import ZipFile

import polars as pl

US = {"st_rev", "lt_rev", "st_rev_d", "lt_rev_d"}
REGIONS = {
    "developed",
    "developed_ex_us",
    "european",
    "japanese",
    "asia_pacific_ex_japan",
    "north_american",
    "emerging",
}
FF = US | REGIONS | {r + "_mom" for r in REGIONS}
FRED = {"fred_md_202611": "monthly", "fred_qd_202611": "quarterly"}
BUNDLE = FF | set(FRED)


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def fetch(root):
    # Pin the link mapping to the probe environment. All variable path parts are allowlisted.
    from importlib.metadata import version
    from tidyfinance.supported_datasets import _FF_DATASETS

    check(version("tidyfinance") == "1.1.0", "review links on upgrade")
    links = {x["dataset_name"]: x["file_url"] for x in _FF_DATASETS}
    runs = {
        x["name"]: x
        for x in map(
            json.loads, (root / "trial/checks.jsonl").read_text("utf8").splitlines()
        )
    }
    raw = root / "raw"
    raw.mkdir(exist_ok=False)
    manifest = {}
    for name in sorted(BUNDLE):
        if name in FF:
            suffix = links[runs[name]["dataset"]]
            check(re.fullmatch(r"ftp/[\w ._-]+\.zip", suffix), "unexpected URL")
            url = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/" + suffix
        else:
            url = (
                "https://www.stlouisfed.org/-/media/project/frbstl/stlouisfed/research/fred-md/"
                + FRED[name]
                + "/2026-11-"
                + name.split("_")[1]
                + ".csv"
            )
        f = raw / (name + (".zip" if name in FF else ".csv"))
        subprocess.run(
            [
                "curl",
                "-fsSL",
                "--max-time",
                "60",
                "--proto",
                "=https",
                url,
                "-o",
                str(f),
            ],
            check=True,
        )
        data = f.read_bytes()
        manifest[name] = dict(
            endpoint=url,
            at=datetime.now(timezone.utc).isoformat(),
            sha256=hashlib.sha256(data).hexdigest(),
            bytes=len(data),
            path=f.relative_to(root).as_posix(),
        )
        time.sleep(0.5)
    (raw / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf8")


def french(name, blob):
    with ZipFile(io.BytesIO(blob)) as z:
        check(
            len(z.namelist()) == 1 and z.infolist()[0].file_size < 16000000,
            "unexpected ZIP",
        )
        rows = list(csv.reader(z.read(z.namelist()[0]).decode("latin1").splitlines()))
    daily = name.endswith("_d")
    width = 8 if daily else 6
    i = next(
        i
        for i, r in enumerate(rows)
        if r and r[0].strip().isdigit() and len(r[0].strip()) == width
    )
    cols = [
        s.strip()
        .lower()
        .replace("-rf", "_excess")
        .replace("rf", "risk_free")
        .replace(" ", "_")
        for s in rows[i - 1][1:]
    ]
    expected = {}
    for row in rows[i:]:
        if not row or not row[0].strip().isdigit() or len(row[0].strip()) != width:
            break
        key = row[0].strip()
        dt = datetime.strptime(key, "%Y%m%d" if daily else "%Y%m").date()
        check(dt not in expected, "duplicate French source period")
        expected[dt] = [Decimal(x.strip()) for x in row[1:]]
    return cols, expected


def macro(name, blob):
    rows = list(csv.reader(blob.decode("utf-8-sig").splitlines()))
    i = next(
        i for i, r in enumerate(rows) if r and r[0].lower().startswith("transform")
    )
    cols = rows[0][1:]
    expected = {}
    for row in rows[i + 1 :]:
        if not any(s.strip() for s in row):
            continue
        dt = datetime.strptime(row[0], "%m/%d/%Y").date()
        check(dt not in expected, "duplicate macro period")
        expected[dt] = [None if not s.strip() else float(s) for s in row[1:]]
    return cols, expected, dict(zip(cols, map(int, rows[i][1:]), strict=True))


def validate(root):
    manifest = json.loads((root / "raw/manifest.json").read_text("utf8"))
    check(set(manifest) == BUNDLE, "incomplete manifest")
    out = root / "screened"
    out.mkdir(exist_ok=True)
    report = {}
    for name in sorted(BUNDLE):
        meta = manifest[name]
        blob = (root / "raw" / (name + (".zip" if name in FF else ".csv"))).read_bytes()
        check(hashlib.sha256(blob).hexdigest() == meta["sha256"], "checksum " + name)
        df = pl.read_parquet(root / "trial" / (name + ".parquet"))
        if name in FF:
            cols, expected = french(name, blob)
            tcodes = {}
        else:
            cols, expected, tcodes = macro(name, blob)
            check(df["vintage"].unique().to_list() == ["2026-11"], "wrong vintage")
            df = df.drop("vintage")
        check(
            df.columns == ["date", *cols],
            f"field names {name} {cols[:3]} {df.columns[:4]}",
        )
        check(
            df["date"].is_sorted()
            and df["date"].n_unique() == df.height == len(expected),
            "coverage " + name,
        )
        rows = []
        masked = 0
        valid = 0
        for dt, *vector in df.iter_rows():
            values = []
            for source, v in zip(expected[dt], vector, strict=True):
                sentinel = name in FF and source in (Decimal("-99.99"), Decimal("-999"))
                if name in FF:
                    source = float(source / 100)
                if sentinel or source is None:
                    check(
                        v is None
                        or (sentinel and math.isclose(v, source, abs_tol=1e-12)),
                        name + " null drift",
                    )
                    values.append(None)
                    masked += 1
                else:
                    check(
                        v is not None
                        and math.isclose(v, source, rel_tol=1e-12, abs_tol=1e-12),
                        f"{name} {dt}",
                    )
                    valid += 1
                    values.append(v)
            # Period label only, never a publication timestamp.
            end = (
                dt
                if name.endswith("_d")
                else date(dt.year, dt.month, calendar.monthrange(dt.year, dt.month)[1])
            )
            rows.append([dt, end, *values])
        check(rows, "empty output")
        tmp = pl.DataFrame(
            rows,
            schema=["source_date", "period_end", *cols],
            orient="row",
            infer_schema_length=None,
        )
        tmp.write_parquet(out / (name + ".parquet"))
        report[name] = dict(
            rows=len(rows),
            series=len(cols),
            first=str(rows[0][1]),
            last=str(rows[-1][1]),
            valid=valid,
            nulls=masked,
            unit="decimal" if name in FF else "raw",
            transform_codes=tcodes,
            sha256=meta["sha256"],
        )
    (out / "quality.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(
        len(report),
        sum(x["valid"] for x in report.values()),
        sum(x["nulls"] for x in report.values()),
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("root", type=Path)
    ap.add_argument("--fetch", action="store_true")
    args = ap.parse_args()
    if args.fetch:
        fetch(args.root)
    validate(args.root)
