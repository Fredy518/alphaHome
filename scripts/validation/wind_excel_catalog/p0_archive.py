"""Normalize the already captured local Wind files, no provider requests."""

import argparse
from datetime import datetime
from contextlib import closing
import json
from pathlib import Path
import sys
from openpyxl import load_workbook
from psycopg2 import connect

from probe import OUT, ROOT
from p0_probe import BASE, YIELDS, MONTHLY, read_ids

sys.path.insert(0, str(ROOT))
from alphahome.common.config_manager import get_database_url  # noqa:E402


def build(source):
    refs = read_ids(source)
    records = []
    empty = []
    for name, fields in (("中债", YIELDS), ("月", MONTHLY)):
        book = load_workbook(
            source / refs[fields[0]]["file"], read_only=True, data_only=True
        )
        try:
            sheet = list(book.active.values)
        finally:
            book.close()
        cols = [sheet[5].index(code) for code in fields]
        for row in sheet[9:]:
            if not isinstance(row[0], datetime):
                raise ValueError("Unexpected date")
            d = row[0].date().isoformat()
            values = [row[j] for j in cols]
            if name == "中债" and all(x == 0 for x in values):
                empty.append(d)
                continue
            if None in values or (name == "中债" and min(values) <= 0):
                raise ValueError(f"Partial yield curve on {d}")
            records.append(
                dict(
                    date=d,
                    kind=name,
                    values=dict(zip(fields, values, strict=True)),
                    source="archive",
                )
            )
    for group, kind in (("p0_yields", "中债"), ("p0_month", "月")):
        rows = json.loads((OUT / (group + ".json")).read_text(encoding="utf8"))
        assert all(
            t["identity_match"]
            and t["status"] == "value"
            and len(t["observations"]) == 1
            for t in rows
        )
        ds = {t["observations"][0]["date"] for t in rows}
        assert len(ds) == 1
        records.append(
            dict(
                date=ds.pop(),
                kind=kind,
                values={t["code"]: t["value"] for t in rows},
                source=group,
            )
        )
    assert len(records) == len({(r["date"], r["kind"]) for r in records})
    with closing(connect(get_database_url())) as db:
        db.set_session(readonly=True)
        with db.cursor() as cur:
            cur.execute(
                "SELECT current_database(),current_setting('transaction_read_only')"
            )
            assert cur.fetchone() == ("alphadb", "on")
            cur.execute("""SELECT date::text,term,yield::float8 FROM rawdata.macro_bond_rate
                WHERE country='CN' AND term IN ('10y','5y') AND date BETWEEN '2024-01-01' AND '2026-12-18'""")
            gov = {(d, term): v for d, term, v in cur}
            cur.execute("""SELECT ts_code,close::float8 FROM rawdata.index_global
                WHERE trade_date='2026-12-18' AND ts_code IN ('SPX','HSI')""")
            index_close = dict(cur)
    for r in records:
        d = r["date"]
        x = r["values"]
        if r["kind"] == "月":
            r["vintage_difference_cny_100m"] = round(x["M6179492"] - x["M6179495"], 6)
            continue
        r["cn5"] = gov.get((d, "5y"))
        r["cn10"] = gov.get((d, "10y"))
        r["bp"] = {
            "aaa_minus_cdb_1y": round((x["S0059771"] - x["M1004263"]) * 100, 4),
            "aaa_minus_cdb_10y": round((x["S0059776"] - x["M1004271"]) * 100, 4),
            "aaa_minus_cgb_5y": round((x["S0059774"] - r["cn5"]) * 100, 4)
            if r["cn5"] is not None
            else None,
            "aaa_minus_cgb_10y": round((x["S0059776"] - r["cn10"]) * 100, 4)
            if r["cn10"] is not None
            else None,
        }
    records.sort(key=lambda t: (t["kind"], t["date"]))
    data = dict(
        definitions=refs,
        excluded_all_zero_curve_dates=empty,
        records=records,
        index_close_20261218=index_close,
        note="归档为 2026-12-01 导出的历史值。新增值见同名实测批次。国债基准取自 AlphaDB rawdata.macro_bond_rate，利差为同期限曲线计算值，单位 bp。",
    )
    path = BASE / "reuse.json"
    path.write_text(
        json.dumps(data, ensure_ascii=False, allow_nan=False, indent=1), encoding="utf8"
    )
    print(
        "Curves / all-zero dates / months / unmatched government",
        sum(r["kind"] == "中债" for r in records),
        len(empty),
        sum(r["kind"] == "月" for r in records),
        sum("cn10" in r and None in (r["cn10"], r["cn5"]) for r in records),
    )
    print([r for r in records if r["source"] != "archive"])


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--source", type=Path, required=True)
    build(a.parse_args().source)
