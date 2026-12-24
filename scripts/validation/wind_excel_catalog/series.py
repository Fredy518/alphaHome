"""Short histories as a check on the snapshot probes. Run after probe.py."""

import json

from probe import OUT, save, wind
from wind_excel._inputs import formula


def histories(extended=False):
    labels = {}
    for name in ("funds", "bonds", "global", "equity", "extra"):
        src = OUT / (name + ".json")
        if src.exists():
            for r in json.loads(src.read_text(encoding="utf8")):
                labels.setdefault((r["code"], r["field"]), r["title"])
    groups = [
        (
            "基金与基准",
            [
                ("110011.OF", "nav nav_adj nav_acc"),
                ("110011BI.WI", "close"),
                ("159915.SZ", "close nav unit_total iopv discount_ratio"),
                ("000198.OF", "mmf_annualizedyield"),
            ],
        ),
        (
            "指数与盈利",
            [
                ("000300.SH", "pe_ttm pb_lf dividendyield2 west_netprofit_fy1"),
                (
                    "600519.SH",
                    "west_eps_fy1 west_netprofit_fy1 west_netprofit_fy2 west_netprofit_fy1_1m west_sales_fy1 wrating_targetprice",
                ),
            ],
        ),
        (
            "利率与转债",
            [
                (
                    "250210.IB",
                    "yield_cnbd modidura_cnbd net_cnbd dirty_cnbd yield_csi modidura_csi",
                    "credibility=1",
                ),
                ("113052.SH", "convvalue convpremiumratio"),
                ("CBA00101.CS", "duration close"),
            ],
        ),
        (
            "跨市场行情",
            [
                ("SPY.P", "nav close", "TradingCalendar=NYSE"),
                ("SPX.GI", "pe_ttm pb_lf"),
                ("HSI.HI", "pe_ttm"),
                ("VIX.GI", "close"),
                ("MOVE.GI", "close"),
                ("USDCNY.FX", "close"),
                ("USDCNH.FX", "close"),
            ],
        ),
        (
            "商品与期货",
            [
                ("AU9999.SGE", "close"),
                ("SPTAUUSDOZ.IDC", "close"),
                ("CU.SHF", "settle oi trade_hiscode"),
                ("IF.CFE", "settle oi"),
                ("T.CFE", "settle oi"),
                ("CL.NYM", "close"),
            ],
        ),
        (
            "日历与复权",
            [
                ("159915.SZ", "close volume", "TradingCalendar=SSE;PriceAdj=U"),
                ("600519.SH", "close", "TradingCalendar=SSE;PriceAdj=F"),
                ("0700.HK", "close", "TradingCalendar=HKEX"),
                ("AAPL.O", "close", "TradingCalendar=NYSE"),
            ],
        ),
    ]
    if extended:
        groups = [
            ("汇率复核", [("USDCNY.IB", "close"), ("USDCNY.EX", "close")]),
            (
                "债券与转债复核",
                [
                    ("CBA00101.CS", "convexity"),
                    ("113052.SH", "dirtyprice cleanprice doublelow accruedinterest"),
                ],
            ),
            (
                "盈利修正复核",
                [
                    ("000300.SH", "west_netprofit_fy2 west_netprofit_ftm"),
                    ("801120.SI", "west_netprofit_fy1 west_netprofit_fy2"),
                    (
                        "600519.SH",
                        "west_eps_ftm west_netprofit_fy1_3m west_sales_fy1_1m",
                    ),
                ],
            ),
        ]

    def run(jobs, category):
        try:
            frames = wind.wsd_jobs(jobs, batch_size=12, timeout=85)
        except (wind.WindExcelError, ValueError) as err:
            if len(jobs) > 1:
                size = len(jobs) // 2
                return run(jobs[:size], category) + run(jobs[size:], category)
            frames = [None]
            msg = str(err)[:350]
        items = []
        for job, frame in zip(jobs, frames, strict=True):
            code, field = job["code"], job["field"]
            ok = frame is not None
            items.append(
                {
                    "api": "WSD",
                    "category": category,
                    "code": code,
                    "field": field,
                    "title": labels.get(
                        (code, field), "基准点位" if code.endswith("BI.WI") else field
                    ),
                    "formula": formula(
                        "WSD",
                        code,
                        field,
                        job["start"],
                        job["end"],
                        options=job["options"],
                    ),
                    "status": "value" if ok else "error",
                    "value": frame.value.iloc[-1] if ok else None,
                    "error": "" if ok else msg,
                    "arguments": job,
                    "observations": frame[["date", "value"]].to_dict("records")
                    if ok
                    else [],
                }
            )
        return items

    records = []
    for category, group in groups:
        jobs = [
            {
                "code": x[0],
                "field": f,
                "start": "2026-12-16",
                "end": "2026-12-18",
                "options": x[2] if len(x) > 2 else "",
            }
            for x in group
            for f in x[1].split()
        ]
        records += run(jobs, category)
        save("extended" if extended else "series", records)


if __name__ == "__main__":
    import sys

    histories("--extended" in sys.argv)
