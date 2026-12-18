"""Counterfactuals from exported snapshots; no database writes."""

from pathlib import Path
import pandas as pd


def check():
    root = Path("artifacts/scope_early")
    panel = pd.read_csv(root / "chain/panel.csv")
    prior = pd.read_csv(root / "units/checked.csv")
    prices = prior[prior.rule.str.startswith("price_div")]
    for k, expected in [(10, 262), (100, 161)]:
        bounds = (
            prices[prices.rule.eq(f"price_div{k}")]
            .groupby("ts_code")
            .trade_date.agg(["min", "max"])
        )
        b = panel.merge(bounds, on="ts_code")
        b = b[b.trade_date.between(b["min"], b["max"])].merge(
            prices[["ts_code", "trade_date", "rule"]], how="left", validate="1:1"
        )
        if (
            b.rule.isna().sum() != expected
            or not b.divisor.eq(k).all()
            or b.unit_close.isna().any()
        ):
            raise ValueError(k)
    x = panel.merge(
        prices[["ts_code", "trade_date", "close"]], how="left", validate="1:1"
    ).sort_values(["ts_code", "trade_date"])
    for name, value in [
        ("partial", x.close.fillna(x.raw_close) * x.raw_factor),
        ("double", x.unit_close * x.raw_factor),
        ("paired", x.unit_close * x.unit_adj_factor),
    ]:
        x[name] = value / value.groupby(x.ts_code).shift() - 1
    changed = x.prev_divisor.notna() & x.divisor.ne(x.prev_divisor)
    x.loc[changed | x.partial.abs().gt(0.8) | x.paired.abs().gt(0.8)].to_csv(
        root / "chain/comparison.csv", index=False
    )
    print(x[["partial", "double", "paired"]].abs().gt(0.8).sum())
    if (
        changed.sum() != 28
        or not x.loc[changed, "double"].gt(5).all()
        or not x.loc[changed, "paired"].abs().lt(0.33).all()
    ):
        raise ValueError("switch failure")
    ok = x.link_status.eq("ok")
    if (
        not x.research_return.notna().equals(ok)
        or not (x.loc[ok, "paired"] - x.loc[ok, "research_return"])
        .abs()
        .lt(1e-10)
        .all()
    ):
        raise ValueError("return mismatch")
    print(
        "max difference in percentage points",
        (x.research_return * 100 - x.pct_chg).abs().max(),
    )


if __name__ == "__main__":
    check()
