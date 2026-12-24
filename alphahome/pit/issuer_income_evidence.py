"""Reviewed attribution differences. The Tushare payload is kept intact.

The filings separate profit attributable to parent shareholders from income
allocated to other equity instruments. All amounts below are yuan. A later
disclosure or changed provider value must be reviewed independently.
"""
from typing import NamedTuple


class Attribution(NamedTuple):
    code: str
    period: str
    disclosed: str
    vendor: int
    ordinary: int
    filing: str


EVIDENCE = (
    Attribution("600188.SH", "2026-06-30", "2026-08-29", 7473245000, 7149644000,
                "https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12572742&stockid=600188"),
    Attribution("600188.SH", "2026-09-30", "2026-10-31", 11625444000, 11117459000,
                "https://static.cninfo.com.cn/finalpage/2026-10-31/1225647914.PDF#page=20"),
)


def attribution_sql(alias, default_basis):
    """Return value and lineage expressions for a fixed internal SQL alias."""
    if default_basis not in ('default', 'public_event_update_hash_v2'):
        raise ValueError('unexpected income selection basis')
    if alias not in ('ranked', 'source'):
        raise ValueError('unexpected income relation')
    amounts, labels = [], []
    for item in EVIDENCE:
        predicate = (
            f"{alias}.ts_code = '{item.code}' AND {alias}.end_date = DATE '{item.period}' "
            f"AND {alias}.ann_date = DATE '{item.disclosed}' "
            f"AND {alias}.f_ann_date = DATE '{item.disclosed}' "
            f"AND {alias}.n_income_attr_p = {item.vendor}"
        )
        amounts.append(f"WHEN {predicate} THEN {item.ordinary}")
        labels.append(f"WHEN {predicate} THEN 'issuer_ordinary_profit_v1'")
    return (f"CASE {' '.join(amounts)} ELSE {alias}.n_income_attr_p END",
            f"CASE {' '.join(labels)} ELSE '{default_basis}' END")
