"""Observe statement coverage separately from the success of an ingestion job."""
from collections import Counter
from datetime import date, timedelta
from math import isfinite

from .stock_identity import MANUAL_ALIAS_ROWS

STATEMENTS = {
    44: ('balancesheet', 'total_assets', 'tot_assets'),
    46: ('income', 'n_income_attr_p', 'n_income_attr_p'),
    48: ('cashflow', 'n_cashflow_act', 'n_cashflow_act'),
}
TASKS = {'tushare_fina_' + s[0] for s in STATEMENTS.values()} | {'tinysoft_stock_fina_pit_ext'}
SOURCE_TASKS = TASKS - {'tinysoft_stock_fina_pit_ext'}


def classify(row):
    source, other = row['amount'], row['benchmark']
    if row['published'] is None:
        return 'issuer_fallback' if row['issuer'] else 'missing_source'
    if row['benchmark_date'] is None:
        return 'missing_benchmark'
    if source is None or other is None or not isfinite(source) or not isfinite(other):
        return 'null_amount'
    if abs(source - other) <= 1:
        return 'match'
    if not other or not source:
        return 'zero_difference'
    ratio = max(abs(source), abs(other)) / min(abs(source), abs(other))
    if any(abs(ratio / scale - 1) < 0.00001 for scale in (1000, 10000)):
        return 'unit_mismatch'
    if source * other < 0:
        return 'sign_difference'
    if row['published'] == row['benchmark_date']:
        return 'same_date_difference'
    return 'different_date_review'


def comparison_sql(has_issuer, *, bounded=False):
    raw_cut = "AND greatest(s.ann_date,s.f_ann_date)<=$5" if bounded else ""
    bench_cut = "AND t.ann_date<=$5" if bounded else ""
    disclosed = "$5" if bounded else "CURRENT_DATE"
    # Every financial source is a separate left join. Do not assume a
    # company actually reported just because it was listed at quarter end.
    issuer_cut = "AND v.ann_date<=$5" if bounded else ""
    issuer = f"""EXISTS (SELECT FROM pit.verified_issuer_balance v
                WHERE v.ts_code=k.code AND v.end_date=k.period AND k.id=44 {issuer_cut})""" if has_issuer else 'FALSE'
    raw = ' UNION ALL '.join(f"""
        SELECT {i} id, coalesce(m.canonical,s.ts_code) code, s.end_date AS period,
               greatest(s.ann_date,s.f_ann_date) published, s.{field} amount,
               (m.canonical IS NULL) native_code, s.update_time
        FROM tushare.fina_{table} s LEFT JOIN aliases m ON m.old_code=s.ts_code
        WHERE s.end_date BETWEEN $1 AND $2 AND s.report_type=1 {raw_cut}
    """ for i,(table,field,_) in STATEMENTS.items())
    selected = ','.join(f"({i},'{field}')" for i,(_,_,field) in STATEMENTS.items())
    return f"""
    WITH aliases AS (
        SELECT ts_code_old old_code,ts_code_new canonical FROM tushare.stock_code_mapping
        UNION ALL SELECT * FROM unnest($3::text[], $4::text[]) AS a(old_code, canonical)
        WHERE NOT EXISTS (SELECT FROM tushare.stock_code_mapping WHERE ts_code_old=a.old_code)
    ), raw AS ({raw}), src AS (
        SELECT DISTINCT ON(id,code,period) * FROM raw
        ORDER BY id,code,period,published DESC NULLS LAST,native_code DESC,update_time DESC
    ), bench AS (
        SELECT DISTINCT ON(t.source_table_id,coalesce(m.canonical,t.ts_code),t.report_date)
               t.source_table_id id,coalesce(m.canonical,t.ts_code) code,t.report_date AS period,
               t.ann_date benchmark_date,t.metric_value benchmark
        FROM tinysoft.fina_pit_ext t LEFT JOIN aliases m ON m.old_code=t.ts_code
        WHERE t.report_date BETWEEN $1 AND $2
          AND (t.source_table_id,t.metric_name) IN ({selected}) {bench_cut}
        ORDER BY t.source_table_id,coalesce(m.canonical,t.ts_code),t.report_date,
                 t.ann_date DESC NULLS LAST,(m.canonical IS NULL) DESC,t.update_time DESC
    ), periods AS (
        SELECT code,period FROM src UNION SELECT code,period FROM bench
        UNION SELECT coalesce(m.canonical,d.ts_code),d.end_date
        FROM tushare.fina_disclosure d LEFT JOIN aliases m ON m.old_code=d.ts_code
        WHERE d.end_date BETWEEN $1 AND $2 AND d.actual_date IS NOT NULL
          AND d.actual_date <= {disclosed}
    ), keys AS (
        SELECT p.code,p.period,kind.id FROM periods p
        JOIN tushare.stock_basic b ON b.ts_code=p.code
        CROSS JOIN (VALUES (44),(46),(48)) kind(id)
        WHERE b.list_date<=p.period AND (b.delist_date IS NULL OR b.delist_date>p.period)
    )
    SELECT k.id,k.code,k.period,s.published,s.amount,b.benchmark_date,b.benchmark,{issuer} issuer
    FROM keys k LEFT JOIN src s USING(id,code,period) LEFT JOIN bench b USING(id,code,period)
    ORDER BY k.period DESC,k.id,k.code
    """


async def compare_statements(db, start, end, *, as_of=None):
    exists = await db.fetch("SELECT to_regclass('pit.verified_issuer_balance') AS evidence")
    has_issuer = bool(exists and exists[0]['evidence'] is not None)
    args = [start, end, [x[0] for x in MANUAL_ALIAS_ROWS], [x[1] for x in MANUAL_ALIAS_ROWS]]
    if as_of is not None:
        args.append(as_of)
    rows = await db.fetch(comparison_sql(has_issuer, bounded=as_of is not None), *args, timeout=90)
    return [dict(row, status=classify(row)) for row in rows]


def revision_requests(rows, as_of):
    """Return every later public version for a targeted VIP requery. No admission by amount."""
    requests = {}
    for r in rows:
        src, ref = r["published"], r["benchmark_date"]
        if not (src and ref and r["period"] <= src < ref <= as_of):
            continue
        key = (r["id"], r["code"], r["period"], ref)
        if key in requests:
            raise ValueError("ambiguous financial comparison")
        requests[key] = {
            "api": STATEMENTS[r["id"]][0] + "_vip", "ts_code": r["code"],
            "period": r["period"].strftime("%Y%m%d"), "report_type": "1",
            "old_publication": src.isoformat(), "expected_publication": ref.isoformat(),
            "reason": r["status"],
        }
    return [requests[k] for k in sorted(requests)]


async def earlier_revision_requests(db, start, as_of):
    """Find recently disclosed corrections to earlier comparatives, separately from coverage."""
    parts = []
    for kind, (table, field, metric) in STATEMENTS.items():
        parts.append(f"""
            SELECT {kind} AS id,b.ts_code AS code,b.report_date AS period,
                   s.published,s.amount,b.ann_date AS benchmark_date,b.metric_value AS benchmark
            FROM (
                SELECT DISTINCT ON (ts_code,report_date) ts_code,report_date,ann_date,metric_value
                FROM tinysoft.fina_pit_ext
                WHERE source_table_id={kind} AND metric_name='{metric}'
                  AND ann_date BETWEEN $1 AND $2 AND report_date >= $3 AND report_date < $4
                ORDER BY ts_code,report_date,ann_date DESC,update_time DESC
            ) b
            CROSS JOIN LATERAL (
                SELECT greatest(ann_date,f_ann_date) AS published,{field} AS amount
                FROM tushare.fina_{table}
                WHERE ts_code=b.ts_code AND end_date=b.report_date AND report_type=1
                  AND greatest(ann_date,f_ann_date)<=$2
                ORDER BY published DESC LIMIT 1
            ) s WHERE s.published < b.ann_date""")
    rows = await db.fetch(
        " UNION ALL ".join(parts), as_of - timedelta(days=30), as_of,
        as_of - timedelta(days=730), start, timeout=90,
    )
    return revision_requests([dict(row, status=classify(row)) for row in rows], as_of)


def summarize(rows):
    counts = Counter(row['status'] for row in rows)
    examples = {}
    for row in rows:
        status = row['status']
        if status == 'match':
            continue
        sample = examples.setdefault(status, [])
        if len(sample) < 5:
            sample.append(f"{row['id']}/{row['code']}/{row['period']}")
    return dict(status='no_data' if not rows else ('review' if examples else 'matched'),
                counts=dict(counts), examples=examples, checked=len(rows))


async def check_recent_statements(db, today=None):
    end = today or date.today()
    # Use the last two closed quarters. Include the quarter closing today.
    tomorrow = end + timedelta(days=1)
    quarter = (tomorrow.month - 1) // 3
    start = date(tomorrow.year - int(quarter < 2), ((quarter - 2) % 4) * 3 + 1, 1)
    rows = await compare_statements(db, start, end, as_of=end)
    result = summarize(rows)
    result["revision_requests"] = revision_requests(rows, end)
    result["revision_requests"].extend(await earlier_revision_requests(db, start, end))
    if result["revision_requests"]:
        result["status"] = "review"
    result['by_period'] = {
        p.isoformat(): dict(Counter(row['status'] for row in rows if row['period'] == p))
        for p in sorted({row['period'] for row in rows})
    }
    return dict(result, start=start.isoformat(), end=end.isoformat())
