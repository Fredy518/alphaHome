"""Read back EDB indicator identity, units, and reporting dates from Excel."""

import json
import sys

from probe import OUT, save
from wind_excel._bridge import response
from wind_excel._edb import _request_book, read_edb_sheet


def main():
    path = OUT / "macro.json"
    records = json.loads(path.read_text(encoding="utf8")) if path.exists() else []
    for k, (codes, freq) in enumerate(
        [
            ("M0067855 G8322317 G1147401", "D"),
            ("M0000271 S0031525 S0180945", "D"),
            ("M0001383 M0001385 M0001381", "M"),
            ("M0000612 M0001227 M0017126", "M"),
            ("M1001791 M1001792 M1001793", "D"),
            ("M0017142 M0017143", "D"),
        ]
    ):
        if len(sys.argv) > 1 and str(k) not in sys.argv[1:]:
            continue
        codes = codes.split()
        start, end = (
            ("2026-12-14", "2026-12-18")
            if freq == "D"
            else ("2026-08-01", "2026-10-31")
        )
        s, e = start.replace("-", ""), end.replace("-", "")
        result = []
        try:
            with response(
                {"kind": "edb", "codes": codes},
                80,
                lambda p: _request_book(p, codes, s, e, freq),
            ) as sheet:
                frame = read_edb_sheet(sheet, codes, s, e, freq)
                meta = {
                    row[0]: list(row[1:])
                    for row in sheet.iter_rows(min_row=1, max_row=9, values_only=True)
                }
                for i, code in enumerate(codes):
                    info = {key: vals[i] for key, vals in meta.items()}
                    data = frame[frame.series_id == code]
                    result.append(
                        {
                            "title": info.get("指标名称") or code,
                            "metadata": info,
                            "observations": data[["date", "value"]].to_dict("records"),
                            "status": "value" if len(data) else "blank",
                            "error": "",
                            "value": data.value.iloc[-1] if len(data) else None,
                        }
                    )
        except Exception as exc:
            print(str(exc)[:250])
            result = [
                {
                    "status": "error",
                    "error": "本批未完成，未单独判定。" + str(exc)[:200],
                    "title": code,
                    "value": None,
                }
                for code in codes
            ]
        for code, item in zip(codes, result, strict=True):
            records = [r for r in records if r["code"] != code]
            records.append(
                dict(
                    api="EDB",
                    field=code,
                    category="宏观日频" if freq == "D" else "宏观月频",
                    code=code,
                    arguments={
                        "indicators": code,
                        "start": start,
                        "end": end,
                        "frequency": freq,
                    },
                    formula="",
                    **item,
                )
            )
            print(code, item["title"], item["status"])
        save("macro", records)


if __name__ == "__main__":
    main()
