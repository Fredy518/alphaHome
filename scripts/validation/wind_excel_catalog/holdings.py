"""Small, explicit report requests. Never interpret a returned table as validated holdings."""

from probe import save
from wind_excel._bridge import response
from wind_excel._inputs import formula

queries = [
    (
        "fundportfolio",
        [
            "startdate=2026-07-01",
            "enddate=2026-09-30",
            "windcode=110011.OF",
            "portfoliotype=stock",
        ],
    ),
    ("fundportfoliostock", ["rptdate=2026-09-30", "windcode=110011.OF"]),
    ("fundportfolio", ["rptdate=2026-06-30", "windcode=110011.OF"]),
]
if __name__ == "__main__":
    records = []
    for field, parameters in queries:
        fx = formula("WSET", field, *parameters)
        row = {
            "category": "基金持仓明细",
            "title": "报告期股票持仓",
            "code": "110011.OF",
            "field": field,
            "formula": fx,
            "arguments": {},
            "api": "WSET",
            "error": "",
            "value": None,
        }
        try:
            with response(
                {"kind": "table", "formulas": [fx], "allow_blank": True}, 100
            ) as sheet:
                first = next(sheet.values, ())
                if sheet.max_row <= 1:
                    row.update(
                        status="error" if any(first) else "blank",
                        error=str(first[0])[:120] if any(first) else "",
                    )
                else:
                    row.update(
                        status="value",
                        complete=False,
                        value=f"{sheet.max_row} 行，{sheet.max_column} 列，待核对证券和报告期",
                    )
        except Exception as exc:
            row.update(status="error", error=str(exc)[:160])
        records.append(row)
        save("holdings", records)
