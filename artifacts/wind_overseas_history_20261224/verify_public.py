"""Compare issuer sheets with actual stored quotes. Do not write any provider rows to AlphaDB."""

import csv
import io
from collect import D, read, save, query, check


def emit(filename, rows):
    b = io.StringIO(newline="")
    w = csv.DictWriter(b, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
    data = b.getvalue().encode("utf-8-sig")
    p = D / filename
    if p.exists():
        check(p.read_bytes() == data, filename)
    else:
        p.write_bytes(data)


def run():
    root = D / "public"
    stoxx = sorted(
        (read(p) for p in root.glob("stoxx_*.json")), key=lambda r: r["as_of"]
    )
    msci = [
        read(root / (s + ".json"))
        for s in ("MSCI_ACWI", "MSCI_World_ex_USA", "MSCI_Emerging_Markets")
    ]
    check(len(stoxx) == 39 and len(set(s["url"] for s in stoxx)) == 39, "SXXP pages")
    check(set(stoxx[-1]["links"]) == set(r["url"] for r in stoxx[:-1]), "SXXP archive")
    check(
        all(
            r["as_of"][:7] == f"{2023 + (8 + i) // 12:04}-{(8 + i) % 12 + 1:02}"
            for i, r in enumerate(stoxx)
        ),
        "SXXP continuity",
    )
    check(all(s["as_of"] == "2026-11-30" for s in msci), "MSCI dates")
    for m in msci:
        for name, metrics in m["crosschecks"].items():
            (home,) = [s for s in msci if s["name"] == name]
            check(all(home[k] == v for k, v in metrics.items()), (name, metrics))
    check(
        msci[0]["crosschecks"] == msci[2]["crosschecks"]
        and len(msci[0]["crosschecks"]) == 2,
        "MSCI crosschecks",
    )
    fields = [
        "name",
        "as_of",
        "pe",
        "pe_fwd",
        "pb",
        "dividend_pct",
        "pe_ex_negative",
        "pe_fwd_ex_negative",
        "url",
        "observed_at",
        "last_modified",
        "sha256",
    ]
    official = [{k: r.get(k) for k in fields} for r in stoxx + msci]
    check(
        all(0 < x[k] < 150 for x in official for k in fields[2:6]),
        "official valuation values",
    )
    emit("指数公司估值样本.csv", official)
    hs = read(root / "HSTECH.json")
    stamp = hs["as_of"]
    quotes = query(
        """select code,field,value from wind.monthly_history where profile='global_value' and obs_date=%s and code=any(%s)
     order by 1,2""",
        (stamp, [s + ".HI" for s in hs["data"]]),
    )
    levels = dict(
        query(
            """select case ts_code when 'HKTECH' then 'HSTECH' else ts_code end,close::float8 from rawdata.index_global
      where trade_date=%s and ts_code in ('HKTECH','HSI') union all
      select 'HSCEI',value from rawdata.global_asset_history where series_id='HSCEI.HI' and date=%s""",
            (stamp, stamp),
        )
    )
    check(len(quotes) == 9 and len(levels) == 3 and stamp == "2026-11-30", "same date")
    comparison = []
    for name, data in hs["data"].items():
        check(abs(data["close"] - levels[name]) < 0.005, name)
        q = {f: v for c, f, v in quotes if c == name + ".HI"}
        comparison.append(
            dict(
                code=name + ".HI",
                date=stamp,
                close_db=levels[name],
                close_official=data["close"],
                wind_pe_ttm=q["pe_ttm"],
                official_pe=data["pe"],
                pe_gap_pct=round((q["pe_ttm"] / data["pe"] - 1) * 100, 3),
                wind_dividend_pct=q["dividendyield2"],
                official_dividend_pct=data["dividend_pct"],
                gap_percentage_points=round(
                    q["dividendyield2"] - data["dividend_pct"], 4
                ),
                url=hs["url"],
            )
        )
    emit("恒生系列同日对照.csv", comparison)
    result = dict(
        stoxx_months=len(stoxx),
        stoxx_mismatch=sum(x["as_of"][:7] not in x["url"] for x in stoxx[:-1]),
        stoxx_first=stoxx[0]["as_of"],
        stoxx_last=stoxx[-1]["as_of"],
        msci_sheets=len(msci),
        msci_months=1,
        hs_rows=len(comparison),
        wind_calls=0,
    )
    if not (D / "public_check.json").exists():
        save(D / "public_check.json", result)
    print(
        result,
        [(r["code"], r["pe_gap_pct"], r["gap_percentage_points"]) for r in comparison],
    )


if __name__ == "__main__":
    run()
