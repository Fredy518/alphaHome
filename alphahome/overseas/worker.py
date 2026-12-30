"""Public tidyfinance reader in its own environment. No AlphaDB credentials."""

import io
import re
import sys
import time
import warnings
from pathlib import Path
from contextlib import redirect_stdout
from importlib.metadata import version

from .sources import now, save, asset

GRID = "5d54e19057c0f55015313d6c9894b2cf94712ef7"
PORT = "853210d6eaca33fe3dc43719134579adec5aa077"
IDS = [8584, 64744, 105064, 600244, 894004, 927616]
COUNTRIES = ("us", "europe", "japan", "emerging", "global", "china", "india", "rest")


def jobs(tf, group):
    if group == "jkp":
        for region in tf.list_supported_jkp_factors(dataset="industry")[
            "region"
        ].to_list():
            yield (
                f"gics_{region}",
                "Global Factor Data",
                "industry",
                dict(region=region, classification="gics"),
            )
        yield (
            "ff49_usa",
            "Global Factor Data",
            "industry",
            dict(region="usa", classification="ff49"),
        )
        for region in [
            "world",
            "world_ex_us",
            "emerging",
            "developed",
            "usa",
            "chn",
            "jpn",
            "hkg",
        ]:
            yield (
                "factors_" + region,
                "Global Factor Data",
                "factors",
                dict(region=region, factors="all_factors"),
            )
        for dataset in ("return_cutoffs", "nyse_cutoffs"):
            yield dataset, "Global Factor Data", dataset, {}
        yield (
            "portfolios_usa",
            "Global Factor Data",
            "portfolios",
            dict(region="usa", factors=["be_me", "ret_12_1"]),
        )
    if group == "macro":
        for key, domain, ds in [
            ("liquidity", "Pastor-Stambaugh", None),
            ("sentiment", "Baker-Wurgler", "sentiment_monthly"),
            ("epu_news", "Economic Policy Uncertainty", "epu_monthly"),
            (
                "epu_composite",
                "Economic Policy Uncertainty",
                "epu_three_component_monthly",
            ),
            ("uncertainty", "Ludvigson", "uncertainty_monthly"),
            ("mispricing", "Stambaugh-Yuan", "monthly"),
            ("signals", "Open Source Asset Pricing", "signal_doc"),
            ("long_short", "Open Source Asset Pricing", "long_short_returns"),
        ]:
            yield (
                key,
                domain,
                ds,
                dict(release="2026.10")
                if domain == "Open Source Asset Pricing"
                else {},
            )
        for f in ("monthly", "quarterly", "annual"):
            yield "predictors_" + f, "Goyal-Welch", f, {}
    if group == "members":
        for name in tf.list_supported_indexes()["index"].to_list():
            yield (
                re.sub("[^a-z0-9]+", "_", name.lower()),
                "Index Constituents",
                None,
                dict(index=name),
            )
    if group == "capital":
        for country in COUNTRIES:
            start = 1998 if country == "us" else 2015 if country == "rest" else 2013
            yield (
                country,
                "Damodaran",
                "wacc",
                dict(region=country, year=list(range(start, int(now()[:4]) + 1))),
            )
    if group == "library":
        yield "grid", "Tidy Finance", "factor_library_grid", dict(grid_revision=GRID)
        yield (
            "persistence",
            "Tidy Finance",
            "factor_library_persistence",
            dict(grid_revision=GRID),
        )
        for key, ds in [
            ("returns", "factor_library"),
            ("costs", "factor_library_costs"),
        ]:
            yield (
                key,
                "Tidy Finance",
                ds,
                dict(ids=IDS, grid_revision=GRID, revision=PORT),
            )


def clean(text):
    return re.sub(r"https?://\S+", "[url]", str(text)).replace("\n", " ")[:300]


def pull(root, run, group):
    import tidyfinance as tf

    if version("tidyfinance") != "1.1.0":
        raise RuntimeError("review tidyfinance release first")
    configs = list(jobs(tf, group))
    if len(configs) < dict(jkp=90, macro=11, members=20, capital=8, library=4)[group]:
        raise ValueError("source catalog shrank")
    failed = {}
    for key, domain, dataset, args in configs:
        out = run / group / (key + ".json")
        if out.exists():
            continue
        try:
            with (
                warnings.catch_warnings(record=True) as notes,
                redirect_stdout(io.StringIO()),
            ):
                warnings.simplefilter("always")
                frame = tf.download_data(domain, dataset, **args)
            if frame is None or frame.height == 0:
                raise ValueError(
                    "empty frame " + str([clean(n.message) for n in notes][-1:])
                )
            buf = io.BytesIO()
            frame.write_parquet(buf, compression="zstd")
            item = asset(root, buf.getvalue(), ".parquet")
            meta = dict(
                item,
                product=key,
                domain=domain,
                dataset=dataset,
                args=args,
                tier="P2"
                if group in ("members", "capital")
                or key.startswith(("mispricing", "predictors"))
                else "P1",
                observed=now(),
                adapter="tidyfinance 1.1.0",
                rows=frame.height,
                columns=frame.columns,
                warnings=[clean(n.message) for n in notes][-3:],
            )
            save(out, meta)
            print(key, frame.height, flush=True)
        except Exception as exc:
            failed[key] = [type(exc).__name__, clean(exc)]
            print("failed", key, failed[key], flush=True)
        time.sleep(0.6)
    save(
        run / ("check_" + group + ".json"),
        dict(expected=[x[0] for x in configs], failed=failed),
    )
    if failed:
        raise RuntimeError(f"{group} failed {list(failed)}")


def q5(root, run):
    """Use each official frequency's date fields; the 1.1.0 weekly parser expects year."""
    from curl_cffi import requests
    import tidyfinance as tf
    import csv
    import math

    base = "https://global-q.org/uploads/1/2/2/6/122679606/"
    year = None
    for candidate in range(int(now()[:4]) - 1, 2024, -1):
        r = requests.get(
            f"{base}q5_factors_monthly_{candidate}.csv",
            impersonate="chrome120",
            timeout=60,
        )
        if r.status_code == 200 and r.content.startswith(b"year,month,"):
            year = candidate
            break
    if not year:
        raise RuntimeError("Global Q unavailable")
    for key in ("annual", "daily", "monthly", "quarterly", "weekly", "weekly_w2w"):
        ds = f"q5_factors_{key}_{year}"
        url = base + ds + ".csv"
        response = requests.get(url, impersonate="chrome120", timeout=60)
        response.raise_for_status()
        data = response.content
        if key in ("annual", "daily", "monthly"):
            df = tf.download_data("Global Q", ds)
            rows = [
                row for row in csv.reader(data.decode("utf8").splitlines()[1:]) if row
            ]
            if len(rows) != df.height or any(
                not math.isclose(float(a) / 100, b, abs_tol=1e-12)
                for x, y in zip(rows, df.iter_rows(), strict=True)
                for a, b in zip(x[-6:], y[1:], strict=True)
            ):
                raise ValueError("Global Q adapter mismatch")
        name = "q5_" + key
        save(
            run / "q5" / (name + ".json"),
            dict(
                product=name,
                url=url,
                observed=now(),
                tier="P1",
                **asset(root, data, ".csv"),
            ),
        )


if __name__ == "__main__":
    if sys.argv[3] == "q5":
        q5(Path(sys.argv[1]), Path(sys.argv[2]))
    else:
        pull(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
