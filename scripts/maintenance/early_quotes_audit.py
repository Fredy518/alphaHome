"""Export both vendors in native float-free SQL units and compare Hikyuu daily files separately."""

import argparse
from pathlib import Path


def export(root):
    import psycopg2
    from alphahome.common.config_manager import get_database_url

    with psycopg2.connect(get_database_url()) as db, db.cursor() as q:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        q.execute("set local work_mem='160MB'")
        with (root / "early.csv").open("w", newline="", encoding="utf8") as f:
            q.copy_expert(
                """copy (select d.ts_code,d.trade_date,d.open,d.high,d.low,d.close,
                d.volume*100 as shares,d.amount*1000 as yuan,t.tiny_close,t.tiny_shares,t.tiny_yuan
                from rawdata.stock_daily d left join features.tinysoft_daily_scope_input t using(trade_date,ts_code)
                where d.trade_date<'20110101' and right(d.ts_code,2) in ('SH','SZ')
                order by 1,2) to stdout csv header""",
                f,
            )


def compare(root):
    import h5py
    import pandas as pd

    data = pd.read_csv(root / "early.csv", dtype={"trade_date": str})
    data["date"] = data.trade_date.str.replace("-", "").astype("int64")
    result = []
    for market in ["SH", "SZ"]:
        with h5py.File(f"E:/stock/{market.lower()}_day.h5", "r") as f:
            for code in data.ts_code.unique():
                key = "data/" + market + code[:6]
                if not code.endswith(market) or key not in f:
                    continue
                a = f[key][:]
                days = a["datetime"] // 10000
                frame = pd.DataFrame(
                    dict(
                        date=days,
                        tdx_close=a["closePrice"] / 1000,
                        tdx_shares=a["transCount"].astype(float) * 100,
                        tdx_yuan=a["transAmount"].astype(float) * 1000,
                    )
                )
                frame = frame[frame.date < 20110101].copy()
                if frame.empty:
                    continue
                frame["ts_code"] = code
                result.append(frame)
    x = data.merge(
        pd.concat(result, ignore_index=True),
        on=["ts_code", "date"],
        how="left",
        validate="1:1",
    )
    x["year"] = x.date // 10000
    x["exchange"] = x.ts_code.str[-2:]
    x["observed"] = x.tiny_close.notna()
    x["price_gap"] = x.observed & x.close.ne(x.tiny_close)
    x["price_ratio"] = (x.close / x.tiny_close).round(4)
    x["h5"] = x.tdx_close.notna()
    x["h5_ts"] = x.price_gap & x.close.eq(x.tdx_close)
    x["h5_tiny"] = x.price_gap & x.tiny_close.eq(x.tdx_close)
    x["h5_other"] = x.price_gap & x.h5 & ~(x.h5_ts | x.h5_tiny)
    x["h5_missing"] = x.price_gap & ~x.h5
    x["vol_gap"] = x.observed & x.shares.ne(x.tiny_shares)
    x["near_lot"] = x.vol_gap & (x.shares - x.tiny_shares).abs().le(100)
    x["rounded_lot"] = (
        x.vol_gap & x.shares.mod(100).eq(0) & (x.shares - x.tiny_shares).abs().le(50)
    )
    x["amount_gap"] = (x.yuan - x.tiny_yuan).abs().gt(1)
    x["price10"] = x.price_gap & x.price_ratio.isin([0.1, 10])
    x["h5_ts_volume"] = x.vol_gap & x.tdx_shares.eq(x.shares)
    x["h5_tiny_volume"] = x.vol_gap & x.tdx_shares.eq(x.tiny_shares)
    x["h5_ts_amount"] = x.amount_gap & (x.tdx_yuan - x.yuan).abs().le(1000)
    x["h5_tiny_amount"] = x.amount_gap & (x.tdx_yuan - x.tiny_yuan).abs().le(1000)
    for name, vol, amt in [
        ("ts", x.shares, x.yuan),
        ("tiny", x.tiny_shares, x.tiny_yuan),
    ]:
        valid = (
            x.observed
            & x.low.gt(0)
            & x.high.ge(x.low)
            & vol.gt(0)
            & amt.gt(0)
            & ~x.price_gap
        )
        x[name + "_valid"] = valid
        # Allow 0.01 per share and half of one quoted unit of rounding.
        for scale in [1, 0.001, 0.01, 0.1, 10, 100, 1000]:
            ok = (amt * scale + 500 * scale >= (x.low - 0.01) * vol) & (
                amt * scale - 500 * scale <= (x.high + 0.01) * vol
            )
            if scale == 1:
                x[name + "_outside"] = valid & ~ok
            else:
                x[f"{name}_factor_{scale}"] = x[name + "_outside"] & ok
    x["rows"] = True
    flags = list(x.select_dtypes("bool").columns)
    sums = x.groupby(["year", "exchange"])[flags].sum()
    sums.to_csv(root / "annual.csv")
    x[x.price_gap].to_csv(root / "price_gaps.csv.gz", index=False)
    x.loc[x.price_gap].groupby(["ts_code", "year"]).agg(
        days=("date", "size"),
        first=("trade_date", "min"),
        last=("trade_date", "max"),
        ts=("h5_ts", "sum"),
        tiny=("h5_tiny", "sum"),
        other=("h5_other", "sum"),
        missing=("h5_missing", "sum"),
    ).sort_values("days", ascending=False).to_csv(root / "price_symbols.csv")
    x.loc[x.ts_outside | x.tiny_outside].to_csv(root / "unit_flags.csv.gz", index=False)
    print(sums.sum().to_string())
    print(x.loc[x.price_gap, "price_ratio"].value_counts().head(10))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase", choices=["export", "compare"])
    p.add_argument("root", type=Path)
    args = p.parse_args()
    args.root.mkdir(exist_ok=True, parents=True)
    (export if args.phase == "export" else compare)(args.root)
