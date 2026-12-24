"""Verify dataset shapes and retain compact summaries, not licensed tables."""

import json
import sys

from probe import DAY, OUT, save, wind
from wind_excel._inputs import formula


def checks():
    for code, stamp in [
        ("000016.SH", DAY),
        ("000016.SH", "2023-06-30"),
        ("000300.SH", DAY),
        ("399006.SZ", DAY),
    ]:
        for kind in ["sectorconstituent", "indexconstituent"]:
            yield (
                "WSET",
                "指数权重" if kind == "indexconstituent" else "指数成员",
                code,
                kind,
                {
                    "dataset": kind,
                    "windcode": code,
                    "date": stamp,
                    "allow_partial": kind == "indexconstituent",
                },
                formula("WSET", kind, "date=" + stamp, "windcode=" + code),
            )
    for cal in ("SSE", "HKEX", "NYSE"):
        for fn in ["TDAYS", "TDAYS_COUNT"]:
            yield (
                fn,
                "交易日序列" if fn == "TDAYS" else "交易日数量",
                cal,
                fn,
                {"start": "2026-12-21", "end": "2026-12-25", "calendar": cal},
                formula(
                    fn.replace("_", ""),
                    "2026-12-21",
                    "2026-12-25",
                    "TradingCalendar=" + cal,
                ),
            )
    for code, field, minutes in [
        ("159915.SZ", "close", 5),
        ("159915.SZ", "volume", 1),
        ("600519.SH", "amt", 5),
        ("IF.CFE", "close", 5),
    ]:
        start, end = "2026-12-18 09:30:00", "2026-12-18 10:00:00"
        yield (
            "WSI",
            f"{minutes}分钟"
            + {"close": "收盘价", "volume": "成交量", "amt": "成交额"}[field],
            code,
            field,
            {
                "code": code,
                "field": field,
                "start": start,
                "end": end,
                "minutes": minutes,
            },
            formula("WSI", code, field, start, end, "BarSize=" + str(minutes)),
        )
    yield (
        "RTD_SNAPSHOT",
        "行情快照与更新时间",
        "159915.SZ",
        "Rt_Price",
        {"codes": "159915.SZ"},
        '=RTD("wdf.rtq",,"159915.SZ","Rt_Price","RT_Price")',
    )
    for code in ["000016.SH", "000300.SH"]:
        yield (
            "WSET",
            "月末指数权重",
            code,
            "indexconstituent",
            {"dataset": "indexconstituent", "windcode": code, "date": "2026-11-30"},
            formula("WSET", "indexconstituent", "date=2026-11-30", "windcode=" + code),
        )


def main():
    path = OUT / "tables.json"
    records = json.loads(path.read_text(encoding="utf8")) if path.exists() else []
    for i, (fn, title, code, field, kwargs, fx) in enumerate(checks()):
        if len(sys.argv) > 1 and str(i) not in sys.argv[1:]:
            continue
        row = {
            "id": i,
            "api": fn,
            "title": title,
            "code": code,
            "field": field,
            "category": {
                "WSET": "指数成员和权重",
                "WSI": "分钟行情",
                "RTD_SNAPSHOT": "行情快照",
            }.get(fn, "交易日历"),
            "arguments": kwargs,
            "formula": fx,
            "error": "",
        }
        try:
            df = getattr(wind, fn.lower())(**kwargs, timeout=60)
            if fn == "WSET":
                value = f"{len(df)} 只，表内日期 {df.date.iloc[0]}"
                row.update(n=len(df), date=str(df.date.iloc[0]))
                if "weight_pct" in df:
                    dates = ", ".join(
                        f"{d} × {n}" for d, n in df.date.value_counts().items()
                    )
                    value = f"{len(df)} 只，表内日期 {dates}，缺 {df.weight_pct.isna().sum()} 只，权重合计 {df.weight_pct.sum():.3f}%"
                    row["complete"] = bool(df.weight_complete.all())
                    row["weight_sum"] = round(df.weight_pct.sum(), 6)
            elif fn == "TDAYS":
                value = ",".join(map(str, df.date))
                row["n"] = len(df)
            elif fn == "TDAYS_COUNT":
                value = df
            elif fn == "WSI":
                value = f"{len(df)} 根，{df.timestamp.min()} 至 {df.timestamp.max()}，末值 {df.value.iloc[-1]}"
                row.update(
                    n=len(df),
                    first=str(df.timestamp.min()),
                    last=str(df.timestamp.max()),
                )
                if (
                    len(df)
                    != 30 // kwargs["minutes"]
                    + int(str(df.timestamp.min()) == kwargs["start"])
                    or str(df.timestamp.max()) != kwargs["end"]
                    or not df.timestamp.diff()
                    .dropna()
                    .dt.total_seconds()
                    .eq(kwargs["minutes"] * 60)
                    .all()
                ):
                    raise ValueError("Inconsistent time grid: " + value)
            else:
                value = f"{df.price.iloc[0]} @ {df.update_time.iloc[0]}"
            row.update(status="value", value=value)
            print(i, value)
        except Exception as exc:
            row.update(status="error", value=None, error=str(exc)[:360])
            print(i, repr(exc)[:180])
        records = [r for r in records if r["id"] != i] + [row]
        save("tables", sorted(records, key=lambda x: x["id"]))


if __name__ == "__main__":
    main()
