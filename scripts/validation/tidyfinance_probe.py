"""Read-only public data feasibility check, isolated from AlphaDB and production jobs.

Run in a separate venv with tidyfinance[excel,pandas,scraping]==1.1.0.
Writes a catalog, receipt and optional local samples. No WRDS, pseudo or orders.
"""

import argparse
import importlib.metadata
import json
import os
import re
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

GRID_REV = "5d54e19057c0f55015313d6c9894b2cf94712ef7"
PORT_REV = "853210d6eaca33fe3dc43719134579adec5aa077"
PROBES = {
    "ff3": ("Fama-French", "Fama/French 3 Factors", {}),
    "industry49": ("Fama-French", "49 Industry Portfolios", {}),
    "st_rev": ("Fama-French", "Short-Term Reversal Factor (ST Rev)", {}),
    "lt_rev": ("Fama-French", "Long-Term Reversal Factor (LT Rev)", {}),
    "developed_ex_us": ("Fama-French", "Fama/French Developed ex US 5 Factors", {}),
    "emerging": ("Fama-French", "Fama/French Emerging 5 Factors", {}),
    "fred_md": ("FRED", "FRED-MD", {}),
    "fred_qd": ("FRED", "FRED-QD", {}),
    "fred": ("FRED", None, {"series": ["DGS10", "T10Y2Y"]}),
    "ps": ("Pastor-Stambaugh", None, {}),
    "baker": ("Baker-Wurgler", "sentiment_monthly", {}),
    "epu": ("Economic Policy Uncertainty", "epu_monthly", {}),
    "epu3": ("Economic Policy Uncertainty", "epu_three_component_monthly", {}),
    "q5": ("Global Q", "q5_factors_monthly_2024", {}),
    "sy": ("Stambaugh-Yuan", "monthly", {}),
    "ludvigson": ("Ludvigson", "uncertainty_monthly", {}),
    "goyal": ("Goyal-Welch", "monthly", {}),
    "damodaran": ("Damodaran", "wacc", {"region": "us", "year": 2025}),
    "jkp": ("Global Factor Data", "factors", {"region": "usa", "factors": "mkt"}),
    "jkp_industry": (
        "Global Factor Data",
        "industry",
        {"region": "jpn", "classification": "gics"},
    ),
    "osap_doc": ("Open Source Asset Pricing", "signal_doc", {}),
    "tf_rf": ("Tidy Finance", "risk_free", {}),
    "stock": (
        "Stock Prices",
        None,
        {"symbols": ["MSFT"], "start_date": "2024-01-01", "end_date": "2024-02-01"},
    ),
    "members": ("Index Constituents", None, {"index": "S&P 500"}),
    "fred_md_202611": ("FRED", "FRED-MD", {"vintage": "2026-11"}),
    "fred_qd_202611": ("FRED", "FRED-QD", {"vintage": "2026-11"}),
    "fred_qd_transformed": (
        "FRED",
        "FRED-QD",
        {"vintage": "2026-11", "transform": True},
    ),
    "fred_md_202410": ("FRED", "FRED-MD", {"vintage": "2024-10"}),
    "china_gics": (
        "Global Factor Data",
        "industry",
        {"region": "chn", "classification": "gics"},
    ),
    "world_gics": (
        "Global Factor Data",
        "industry",
        {"region": "world", "classification": "gics"},
    ),
    "usa_ff49": (
        "Global Factor Data",
        "industry",
        {"region": "usa", "classification": "ff49"},
    ),
    "jkp_mom": (
        "Global Factor Data",
        "factors",
        {"region": "world", "factors": "ret_12_1"},
    ),
    "q5_latest_check": ("Global Q", "q5_factors_monthly_2025", {}),
    "me_cut": ("Fama-French", "ME Breakpoints", {}),
    "industry49d": ("Fama-French", "49 Industry Portfolios [Daily]", {}),
    "ff5": ("Fama-French", "Fama/French 5 Factors (2x3)", {}),
    "ff_mom": ("Fama-French", "Momentum Factor (Mom)", {}),
    "st_rev_d": ("Fama-French", "Short-Term Reversal Factor (ST Rev) [Daily]", {}),
    "lt_rev_d": ("Fama-French", "Long-Term Reversal Factor (LT Rev) [Daily]", {}),
    "osap_ls": ("Open Source Asset Pricing", "long_short_returns", {}),
    "jkp_ports": (
        "Global Factor Data",
        "portfolios",
        {"region": "usa", "factors": "be_me"},
    ),
    "hk_gics": (
        "Global Factor Data",
        "industry",
        {"region": "hkg", "classification": "gics"},
    ),
    "us_gics": (
        "Global Factor Data",
        "industry",
        {"region": "usa", "classification": "gics"},
    ),
    "tf_persistence": (
        "Tidy Finance",
        "factor_library_persistence",
        {"grid_revision": GRID_REV, "sorting_variable": "size"},
    ),
    "tf_grid": ("Tidy Finance", "factor_library_grid", {"grid_revision": GRID_REV}),
    "tf_return": (
        "Tidy Finance",
        "factor_library",
        {"grid_revision": GRID_REV, "revision": PORT_REV, "ids": [1]},
    ),
    "tf_cost": (
        "Tidy Finance",
        "factor_library_costs",
        {"grid_revision": GRID_REV, "revision": PORT_REV, "ids": [1]},
    ),
}
for region in [
    "Developed",
    "Developed ex US",
    "European",
    "Japanese",
    "Asia Pacific ex Japan",
    "North American",
    "Emerging",
]:
    slug = region.lower().replace(" ", "_")
    if slug not in PROBES:
        PROBES[slug] = ("Fama-French", f"Fama/French {region} 5 Factors", {})
    PROBES[slug + "_mom"] = ("Fama-French", f"{region} Momentum Factor (Mom)", {})


def inspect_frame(df):
    if df is None or not df.height:
        return {"state": "empty"}
    cols = df.columns
    result = dict(state="received", rows=df.height, fields=len(cols), columns=cols)
    if "date" in cols:
        col = df.get_column("date")
        result.update(
            first=str(col.min()), last=str(col.max()), unique_dates=col.n_unique()
        )
    result["nulls"] = sum(df.null_count().row(0))
    return result


def explain(exc):
    # Save sanitized diagnostics only. Do not retain presigned URLs.
    return re.sub(r"https?://\S+", "[url]", str(exc)).replace("\n", " ")[:210]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--probe", nargs="+", choices=list(PROBES) + ["all"], default=[])
    ap.add_argument("--samples", action="store_true")
    args = ap.parse_args()
    root = args.out.resolve()
    root.mkdir(parents=True, exist_ok=True)
    os.chdir(root)
    import tidyfinance as tf

    version = importlib.metadata.version("tidyfinance")
    if version != "1.1.0":
        raise RuntimeError("revalidate package version before using this catalog")
    tf.list_supported_datasets().write_csv(root / "catalog.csv")
    tf.list_supported_indexes().write_csv(root / "indexes.csv")
    failures = 0
    for name in PROBES if "all" in args.probe else args.probe:
        domain, dataset, kwargs = PROBES[name]
        row = dict(
            version=version,
            at=datetime.now(timezone.utc).isoformat(),
            name=name,
            domain=domain,
            dataset=dataset,
            args=kwargs,
        )
        start = time.monotonic()
        with warnings.catch_warnings(record=True) as captured:
            warnings.simplefilter("always")
            try:
                frame = tf.download_data(domain=domain, dataset=dataset, **kwargs)
                row.update(inspect_frame(frame))
                if args.samples and row["state"] == "received":
                    frame.write_parquet(root / (name + ".parquet"))
            except Exception as exc:
                row.update(
                    state="failed", error=type(exc).__name__, reason=explain(exc)
                )
            row["warnings"] = [explain(x.message) for x in captured][:3]
        row["elapsed_s"] = round(time.monotonic() - start, 2)
        failures += int(row["state"] != "received")
        with (root / "checks.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
        print(
            name,
            row["state"],
            row.get("rows"),
            row.get("last"),
            row["elapsed_s"],
            flush=True,
        )
        time.sleep(0.75)
    return 2 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
