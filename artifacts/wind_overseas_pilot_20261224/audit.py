"""Reconcile saved receipts locally. No Excel, Wind calls, SQL or writes outside this directory."""

import csv
import hashlib
import io
import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path

D = Path(__file__).resolve().parent


def read(filename):
    return json.loads((D / filename).read_text(encoding="utf-8-sig"))


def sha(obj):
    return hashlib.sha256(
        json.dumps(obj, ensure_ascii=False, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def check(ok, message):
    if not ok:
        raise ValueError(message)


def emit(name, data):
    raw = (
        data
        if isinstance(data, bytes)
        else json.dumps(data, ensure_ascii=False, allow_nan=False, indent=1).encode()
    )
    p = D / name
    if p.exists():
        check(p.read_bytes() == raw, f"Changed export {name}")
    else:
        with p.open("xb") as out:
            out.write(raw)


def audit():
    source = read("sources.json")
    sel = read("selected.json")
    codes = sel["codes"]
    dates = source["dates"]
    fields = source["fields"]
    plan = read("forecast.plan")
    forecasts = [
        "estpe_fy1",
        "west_netprofit_fy1",
        "west_netprofit_ftm",
        "west_eps_ftm",
    ]
    check(len(set(codes)) == 8 and set(codes) == set(source["codes"]), "codes")
    check(len(set(map(tuple, source["sessions"]))) == 14, "sessions")
    check(dates == ["2026-11-30", "2021-01-29"], "dates")
    units = {"pe_ttm": "倍", "pb_lf": "倍", "dividendyield2": "%"}
    check(fields == list(units), "fields")
    for f in forecasts:
        check(
            plan["evidence"][f]
            == {
                "formula": f'=WSS("000300.SH","{f}","tradeDate=2026-12-18")',
                "status": "样本可取",
            },
            "field evidence",
        )
    batches = {
        "identify": [(c, dates[0], "sec_name") for c in codes[4:]],
        "valuation": [(c, d, f) for c in codes for d in dates for f in fields],
        "control": [(c, dates[0], "close") for c in codes[4:]]
        + [("SXXP.DF", dates[0], f) for f in ["close", "sec_name", *fields]],
        "forecast": [(c, dates[0], f) for c in codes for f in forecasts],
    }
    check(batches["forecast"] == list(map(tuple, plan["keys"])), "plan")
    check(set(batches) == {p.stem for p in D.glob("*.sent")}, "untracked requests")
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        [
            "批次",
            "Wind代码",
            "指数",
            "观察日",
            "字段",
            "状态",
            "原值",
            "单位",
            "采集时间",
        ]
    )
    seen, counts, hashes, cache = {}, {}, {}, []
    for batch, expected in batches.items():
        sent, receipt = read(batch + ".sent"), read(batch + ".json")
        check(list(map(tuple, sent["keys"])) == expected, batch + " keys")
        rows = receipt["rows"]
        hashes[batch] = sha(rows)
        check(receipt["sha256"] == hashes[batch], batch + " hash")
        counts[batch] = dict(Counter(r["status"] for r in rows))
        for k, formula, row in zip(expected, sent["formulas"], rows, strict=True):
            c, d, f = k
            check(
                k not in seen and (row["code"], row["trade_date"], row["field"]) == k, k
            )
            check(formula == row["formula"] == f'=WSS("{c}","{f}","tradeDate={d}")', k)
            check(
                row["api"] == "WSS"
                and row["options"] == "tradeDate=" + d
                and not row["error"],
                k,
            )
            check(
                datetime.fromisoformat(row["observed_at"])
                >= datetime.fromisoformat(sent["at"]),
                k,
            )
            v = row["value"]
            check(row["status"] == ("blank" if v is None else "value"), k)
            if f == "sec_name":
                check(sel["names"].get(c, "欧洲STOXX600") in v, k)
            elif v is not None:
                check(math.isfinite(v) and v > 0, k)
            if batch == "valuation":
                check((v is not None) == (c in codes[:4]), k)
                if v is not None:
                    cache.append(
                        dict(
                            trade_date=d,
                            ts_code=c,
                            field=f,
                            value=v,
                            unit=units[f],
                            api="WSS",
                            formula=formula,
                            observed_at=row["observed_at"],
                            receipt="valuation.json",
                        )
                    )
            seen[k] = v
            writer.writerow(
                [
                    batch,
                    c,
                    sel["names"].get(c, "欧洲STOXX600（备用代码）"),
                    d,
                    f,
                    row["status"],
                    v,
                    units.get(f, "点" if f == "close" else ""),
                    row["observed_at"],
                ]
            )
    check(hashes["identify"] == sel["identity"], "identity")
    check(len(seen) == 93 <= source["cap"] == 100, "budget")
    check(
        counts["forecast"] == {"blank": 32}
        and counts["control"] == {"blank": 3, "value": 6},
        "controls",
    )
    for k in batches["control"]:
        check((seen[k] is None) == (k[2] in fields), k)
    for f in ("sec_name", "close"):
        check(seen["SXXP.GI", dates[0], f] == seen["SXXP.DF", dates[0], f], f)
    cal = read("calendar.json")["rows"]
    check(len(set(r["month_end"][:7] for r in cal)) == len(cal) == 71, "months")
    check(
        all(r["existing_values"] == 6 and r["hk_us_dates"] == 1 for r in cal), "anchors"
    )
    for col in ["NDX_at_hk_us", "HKTECH_at_hk_us", "HSCEI_at_hk_us", "N225_at_tokyo"]:
        check(all(r[col] and r[col] > 0 for r in cal), col)
    check(
        {r["hk_us"] for r in cal if r["hk_us"] == r["tokyo"]} >= set(dates),
        "pilot dates",
    )
    gaps = [r["hk_us"] for r in cal if not r["N225_at_hk_us"]]
    changed = [r["month_end"] for r in cal if r["hk_us"] != r["tokyo"]]
    check(len(gaps) == 4 and len(changed) == 7, "Tokyo")
    check(len(cache) == 24, "reuse")
    monthly = len(set(r["ts_code"] for r in cache)) * len(fields)
    report = dict(
        cap=source["cap"],
        unique_requests=len(seen),
        by_batch=counts,
        sha256=hashes,
        returns=dict(
            nonblank=sum(v is not None for v in seen.values()),
            blank=sum(v is None for v in seen.values()),
            errors=0,
        ),
        price_check=dict(
            months=len(cal),
            different_tokyo_months=changed,
            missing_on_hk_us=gaps,
            calendar_sha256=sha(cal),
        ),
        reusable=len(cache),
        reusable_sha256=sha(cache),
        new_values_per_month=monthly,
        additional_if_71_months=monthly * len(cal) - len(cache),
        additional_if_trailing_12=monthly * 12
        - sum(r["trade_date"] >= "2025-12-01" for r in cache),
    )
    emit(
        "Wind_WSS_24.json",
        dict(plan=sha(batches["valuation"]), rows=cache, sha256=sha(cache)),
    )
    emit("八指数实测明细.csv", output.getvalue().encode("utf-8-sig"))
    emit("audit.json", report)
    print(
        report["returns"],
        counts,
        "Reusable",
        len(cache),
        "Further requests",
        report["additional_if_71_months"],
    )


if __name__ == "__main__":
    audit()
