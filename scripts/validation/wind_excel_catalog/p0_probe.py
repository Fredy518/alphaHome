"""One-off desktop bridge audit. Preview by default. No retries or historical loops."""

import argparse
import json
from datetime import datetime
from pathlib import Path
from openpyxl import load_workbook
from probe import ROOT, OUT, save, wind
from wind_excel._bridge import response
from wind_excel._edb import _request_book, read_edb_sheet
from wind_excel._inputs import formula

BASE = ROOT / "artifacts" / "wind_p0_20261224"
CACHED = ["global", "series", "extended", "p0_first", "macro"]
VAL = {"pe_ttm": "滚动市盈率", "pb_lf": "市净率", "dividendyield2": "近十二月股息率"}
EQ = ("SPX.GI", "HSI.HI")
YIELDS = ("M1004263", "M1004271", "S0059771", "S0059773", "S0059774", "S0059776")
MONTHLY = ("G0002323", "G0002324", "M0001622", "M6179492", "M6179495")
CAP = 23


def read_ids(folder):
    refs = {}
    for name in ("中债", "月"):
        (f,) = list(folder.glob(f"WindEDB_{name}_20261130_*.xlsx"))
        book = load_workbook(f, read_only=True, data_only=True)
        try:
            rows = list(book.active.iter_rows(max_row=9, values_only=True))
            assert rows[5][0] == "指标ID" and rows[2][0] == "指标名称"
            for j, code in enumerate(rows[5]):
                if code in YIELDS + MONTHLY:
                    refs[code] = dict(
                        title=rows[2][j],
                        unit=rows[4][j],
                        freq=rows[3][j],
                        source=rows[7][j],
                        file=f.name,
                    )
        finally:
            book.close()
    if set(refs) != set(YIELDS + MONTHLY):
        raise ValueError("Missing source IDs")
    return refs


def plan(refs):
    proof = {
        (r["code"], r["field"])
        for name in CACHED
        for r in json.loads((OUT / (name + ".json")).read_text(encoding="utf8"))
        if r["api"] == "WSS" and r["status"] == "value"
    }
    if any((c, f) not in proof for c in EQ for f in VAL):
        raise ValueError("Missing successful WSS sample")
    jobs = [
        dict(code=c, field=f, trade_date="2025-12-30", options="")
        for c in EQ
        for f in VAL
    ]
    series = [
        dict(code=c, field=f, start="2026-12-17", end="2026-12-18", options="")
        for c, f in [
            (EQ[0], "dividendyield2"),
            (EQ[1], "dividendyield2"),
            (EQ[1], "pb_lf"),
        ]
    ]
    daily = dict(codes=list(YIELDS), freq="D", start="2026-12-18", end="2026-12-18")
    monthly = dict(codes=list(MONTHLY), freq="M", start="2026-11-01", end="2026-11-30")
    if any(refs[c]["freq"] != "日" for c in YIELDS) or any(
        refs[c]["freq"] != "月" for c in MONTHLY
    ):
        raise ValueError("Frequency changed")
    return dict(p0_equity=jobs, p0_series=series, p0_yields=daily, p0_month=monthly)


def batch(name, spec, refs):
    if name == "p0_equity":
        actual = wind.wss_jobs(spec, timeout=90).to_dict("records")
        return [
            dict(
                **r,
                api="WSS",
                title=VAL[j["field"]],
                category="P0海外估值",
                arguments=j,
            )
            for j, r in zip(spec, actual, strict=True)
        ]
    if name == "p0_series":
        frames = wind.wsd_jobs(spec, timeout=90)
        return [
            dict(
                api="WSD",
                code=j["code"],
                field=j["field"],
                title=VAL[j["field"]],
                formula=formula(
                    "WSD", j["code"], j["field"], j["start"], j["end"], options=""
                ),
                arguments=j,
                category="P0海外估值",
                status="value",
                value=frame.value.iloc[-1],
                observations=frame[["date", "value"]].to_dict("records"),
                error="",
            )
            for j, frame in zip(spec, frames, strict=True)
        ]
    codes, freq = spec["codes"], spec["freq"]
    start, end = (spec[key].replace("-", "") for key in ("start", "end"))
    with response(
        {"kind": "edb", "codes": codes},
        95,
        lambda p: _request_book(p, codes, start, end, freq),
    ) as sheet:
        frame = read_edb_sheet(sheet, codes, start, end, freq)
        head = {
            row[0]: list(row[1:])
            for row in sheet.iter_rows(min_row=2, max_row=9, values_only=True)
        }
        result = []
        for i, c in enumerate(codes):
            info = {k: v[i] for k, v in head.items() if k}
            data = frame[frame.series_id == c]
            verified = (
                info["指标名称"] == refs[c]["title"]
                and info.get("单位") == refs[c]["unit"]
            )
            result.append(
                dict(
                    api="EDB",
                    code=c,
                    field=c,
                    title=info["指标名称"],
                    metadata=info,
                    category="P0中债曲线" if freq == "D" else "P0宏观金融",
                    formula="",
                    arguments=dict(
                        indicators=c,
                        start=spec["start"],
                        end=spec["end"],
                        frequency=freq,
                    ),
                    observations=data[["date", "value"]].to_dict("records"),
                    value=data.value.iloc[-1] if len(data) else None,
                    status="value" if len(data) else "blank",
                    error="",
                    identity_match=verified,
                )
            )
        return result


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--source", type=Path, required=True)
    a.add_argument("--execute", action="store_true")
    args = a.parse_args()
    BASE.mkdir(exist_ok=True, parents=True)
    refs = read_ids(args.source)
    jobs = plan(refs)
    count = (
        len(jobs["p0_equity"]) + len(jobs["p0_series"]) * 2 + len(YIELDS) + len(MONTHLY)
    )
    assert count == CAP
    manifest = dict(max_values=count, refs=refs, jobs=jobs)
    print("Estimated cells", count, "WSS 6 / WSD 6 / EDB 11", flush=True)
    if args.execute:
        with (BASE / "requests.json").open("x", encoding="utf8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=1)
        for k, spec in jobs.items():
            if (OUT / (k + ".json")).exists():
                raise FileExistsError(k)
            with (BASE / (k + ".sent")).open("x", encoding="utf8") as f:
                f.write(datetime.now().astimezone().isoformat())
            try:
                save(k, batch(k, spec, refs))
            except Exception as exc:
                print(k, str(exc)[:260], flush=True)
                (BASE / (k + ".failure")).write_text(str(exc)[:600], encoding="utf8")
                if not (OUT / "p0_equity.json").exists():
                    break
