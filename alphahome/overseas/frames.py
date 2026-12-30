"""Isolated parquet -> validated COPY streams. Never imports production DB configuration."""

import json
import calendar
from datetime import date
from pathlib import Path
import sys

import polars as pl
from .sources import read, save
from .panels import part, check, numeric


def grid(root, df):
    check(df["id"].n_unique() == df.height and not df["id"].null_count(), "grid keys")
    spec = {}
    expr = []
    for c in df.columns[1:]:
        vals = df[c].drop_nulls().unique().sort().to_list()
        check(len(vals) < 32767, "dictionary overflow")
        spec[c] = [None] + vals
        expr.append(
            pl.col(c)
            .replace_strict(
                vals, list(range(1, len(vals) + 1)), return_dtype=pl.Int16, default=0
            )
            .cast(pl.String)
        )
    inner = pl.concat_str(expr, separator=",")
    compressed = df.select(
        pl.concat_str(
            [pl.col("id").cast(pl.String), pl.lit("\t{"), inner, pl.lit("}\n")]
        ).alias("line")
    )
    parts = []
    for chunk in compressed.iter_slices(150000):
        vals = "".join(chunk["line"]).encode("ascii")
        parts.append(part(root, vals, chunk.height, None, None, 0, len(df.columns)))
    return dict(
        name="specifications",
        freq="S",
        measure="grid",
        title="portfolio_id",
        fields=df.columns,
        encoding=spec,
        parts=parts,
    )


def time_panel(root, df, key, f):
    check(
        df["date"].n_unique() == df.height and not df["date"].null_count(),
        key + " dates",
    )
    cols = df.columns[1:]
    check(df.columns[0] == "date", key + " layout")

    def rows():
        for dt, *row in df.sort("date").iter_rows():
            month = dt.month
            if f == "Q":
                month = ((month - 1) // 3 + 1) * 3
            if f == "Y":
                month = 12
            day = (
                date(dt.year, month, calendar.monthrange(dt.year, month)[1])
                if f != "D"
                else dt
            )
            yield day.isoformat(), ["" if x is None else str(float(x)) for x in row]

    return dict(
        name="main",
        freq=f,
        measure="decimal" if key in ("long_short", "mispricing") else "source",
        title=key,
        fields=cols,
        parts=numeric(root, rows(), cols, fred=True),
    )


def documents(root, df, meta, group):
    key = meta["product"]
    keys = []
    if group == "jkp":
        if key.startswith("gics_"):
            keys = ["date", "gics"]
        elif key == "ff49_usa":
            keys = ["date", "ff49"]
        elif key.startswith("factors_"):
            keys = ["date", "name"]
        elif key == "portfolios_usa":
            keys = ["date", "name", "pf"]
        if "location" in df.columns:
            check(
                df["location"].unique().to_list() == [meta["args"]["region"]],
                key + " region",
            )
    if group == "library":
        keys = (
            ["id", "date"]
            if key != "persistence"
            else ["date", "sorting_variable", "sorting_variable_lag", "rebalancing"]
        )
    if group == "members":
        keys = df.columns
    if group == "teaching":
        keys = ["ts"]
        check(
            df["ts"].dt.date().n_unique() == 22 and df["ts"].null_count() == 0,
            "SPY sessions",
        )
    if key == "signals":
        keys = ["acronym"]
    if group == "capital":
        keys = ["region", "industry", "year"]
    if keys:
        check(
            df.n_unique(keys) == df.height,
            key + " duplicated " + str(df.height - df.n_unique(keys)),
        )
    if "date" in df.columns:
        check(df["date"].null_count() == 0, key + " missing date")
        df = df.sort("date", maintain_order=True)
    parts = []
    for chunk in df.iter_slices(75000):
        content = chunk.write_ndjson().replace("\\", "\\\\").encode("utf8")
        dates = chunk["date"] if "date" in chunk.columns else None
        first = str(dates.min()) if dates is not None else None
        last = str(dates.max()) if dates is not None else None
        parts.append(
            part(
                root,
                content,
                chunk.height,
                first,
                last,
                sum(chunk.null_count().row(0)),
                df.width,
            )
        )
    return dict(
        name="records",
        freq="M" if "date" in df.columns else "S",
        measure="records",
        title=key,
        fields=df.columns,
        business_key=keys,
        parts=parts,
    )


def frame(root, run, group, meta):
    key = meta["product"]
    df = pl.read_parquet(read(root, meta))
    check(
        df.height == meta["rows"] > 0 and df.columns == meta["columns"], key + " schema"
    )
    if group == "members":
        df = df.unique(maintain_order=True)
    if group == "capital":
        has_active = (
            (pl.col("number_of_firms") > 0).any().over(["region", "year", "industry"])
        )
        df = df.filter(
            ~((pl.col("number_of_firms") == 0) & has_active).fill_null(False)
        )
    if df.height != meta["rows"]:
        meta["excluded_from_serving"] = meta["rows"] - df.height
    floats = [n for n, dt in df.schema.items() if dt.is_float()]
    if floats:
        check(
            not any(df.select([pl.col(c).is_infinite().any() for c in floats]).row(0)),
            key + " infinity",
        )
        df = df.with_columns([pl.col(c).fill_nan(None) for c in floats])
    if key == "grid":
        block = grid(root, df)
    elif group == "macro" and key != "signals":
        if "rp_div" in df.columns:
            df = df.drop("rp_div")
        freq = (
            "Y" if key.endswith("annual") else "Q" if key.endswith("quarterly") else "M"
        )
        block = time_panel(root, df, key, freq)
    else:
        block = documents(root, df, meta, group)
    vintage = meta["observed"][:10]
    if group == "library":
        vintage = meta["args"]["grid_revision"]
    elif key in ("long_short", "signals"):
        vintage = meta["args"]["release"]
    elif "date" in df.columns:
        vintage = str(df["date"].max())
    elif "year" in df.columns:
        vintage = str(df["year"].max())
    return dict(group=group, version=vintage, source=meta, blocks=[block])


def build(root, run, group):
    errors = {}
    for f in sorted((run / group).glob("*.json")):
        obj = json.loads(f.read_text("utf8"))
        out = run / "plan" / group / f.name
        if (
            out.exists()
            and json.loads(out.read_text("utf8"))["source"]["sha"] == obj["sha"]
        ):
            continue
        if group == "macro" and f.stem.startswith("q5_"):
            continue
        try:
            save(out, frame(root, run, group, obj))
        except Exception as exc:
            errors[f.name] = repr(exc)[:200]
    save(run / (group + "_errors.json"), errors)
    print(group, len(errors), list(errors.items())[:5], flush=True)
    if errors:
        raise ValueError("input assertions failed")


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
