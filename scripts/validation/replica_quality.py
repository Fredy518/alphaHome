"""Read-only replica probes. This module neither knows credentials nor awards observation days.

Use a separate read-only connection at each site. Only summaries cross the
site boundary. A shared snapshot is a prerequisite, not a freshness SLA.
"""

from datetime import date, timedelta
import hashlib

GLOBAL = {
    **dict.fromkeys(
        """bundesbank.federal_benchmark_yields calendars.global_exchange_sessions
        cboe.global_risk_indices cftc.global_futures_positions coinbase.btc_usd_daily
        ecb.global_fx_reference federalreserve.macro_h41_wednesday
        fred.global_economic_indicators fred.index_nasdaq100_total_return
        fred.macro_credit_spread fred.macro_dxy fred.macro_fed_balance
        fred.macro_fed_rate fred.macro_sofr fred.macro_sofr_term
        fred.macro_treasury_yield fred.macro_us_hy_oas fred.macro_us_ig_oas
        fred.macro_us_real_yield_10y fred.macro_us_short_rate fred.macro_vix
        ishares.allocation_fund_benchmark ishares.us_nav_snapshots
        kraken.xbt_usd_daily yahoo.global_etf_returns yahoo.global_reference_indices
        yahoo.index_sp500_total_return wind.macro_global_daily""".split(),
        "date",
    ),
    "tushare.hk_basic": None,
    "massive.stock_us_basic": "snapshot_date",
    "massive.stock_us_daily": "trade_date",
    "massive.stock_us_split": "execution_date",
}
RECENT = """stock_daily fund_share option_factor option_oi_org index_global
stock_margin_coll stock_margin_mkt_d stock_kpl_member_daily stock_ts_member_daily
stock_tdx_member_daily stock_ths_member_daily macro_dr007""".split()
FRENCH = ("p0_vintage", "p0_archive", "p0_field", "p0_panel")
BRIDGE = ("IDEV", "PBUS", "URTH")


def queries(day):
    """Use only static, schema-qualified names. Never traverse private objects."""
    if type(day) is not date:
        raise ValueError("expected calendar date")
    predicates = {}
    for name, col in GLOBAL.items():
        suffix = f" where {col} between %s and %s" if col else ""
        args = (day - timedelta(days=21), day) if col else ()
        predicates[name] = (f"select * from {name}{suffix}", args)
    for name in RECENT:
        table = "tushare." + name
        predicates[table] = (
            f"select * from {table} where trade_date between %s and %s",
            (day - timedelta(days=6), day),
        )
    for name in FRENCH:
        table = "kenfrench." + name
        predicates[table] = (f"select * from {table}", ())
    for code in BRIDGE:
        predicates["etf." + code] = (
            "select * from yahoo.global_etf_returns where series_id=%s and date<=%s",
            (code, day),
        )
    predicates["etf.current"] = (
        "select fund_code,facts_as_of,selection_status,exposure_id "
        "from fund_pool_on.etf_usable_pool_current",
        (),
    )
    return predicates


def measure(cursor, day, *, receiving):
    """Return no row contents. The caller opens a stable, read-only transaction."""
    cursor.execute(
        """select current_setting('transaction_read_only'),
        current_setting('transaction_isolation'),
        (select count(*) from pg_namespace where nspname in ('overseas_local','jkp_personal')
         or obj_description(oid,'pg_namespace')='alphahome:laptop-only:v1'),
        (select count(*) from pg_publication where puballtables),
        (select count(*) from pg_subscription where subdbid=(select oid from pg_database
          where datname=current_database()))"""
    )
    ro, level, private, all_tables, subscriptions = cursor.fetchone()
    if ro != "on" or level not in ("repeatable read", "serializable"):
        raise ValueError("requires stable read-only snapshot")
    if all_tables or subscriptions or (receiving and private):
        raise ValueError("replication boundary changed")
    cursor.execute("set local timezone='Asia/Shanghai'")
    cursor.execute("set local statement_timeout='120s'")
    cursor.execute("set local lock_timeout='5s'")
    cursor.execute("set local max_parallel_workers_per_gather=0")
    cursor.execute(
        """select nspname||'.'||relname,relkind,relispopulated
        from pg_class c join pg_namespace n on n.oid=c.relnamespace
        where nspname !~ '^pg_' and nspname not in ('ah_mirror','ah_queries',
          'information_schema','overseas_local','jkp_personal')
          and relkind in ('r','m','S')"""
    )
    objects = {n: [kind, populated] for n, kind, populated in cursor.fetchall()}
    parts = {}
    for name, (query, params) in queries(day).items():
        # Exclude local receipt times only. Amounts, versions and availability
        # dates remain part of the hash. Duplicates contribute with multiplicity.
        cursor.execute(
            """select count(*),encode(sha256(coalesce(string_agg(h,''::bytea order by h),
            ''::bytea)),'hex') from (
            select sha256(convert_to((to_jsonb(t)-'update_time'-'updated_at'
            -'created_at'-'_processed_at'-'_data_version'-'observed_at'
            -'first_seen_at')::text,'UTF8')) h from ("""
            + query
            + ") t) z",
            params,
        )
        parts[name] = list(cursor.fetchone())
    return dict(day=day.isoformat(), objects=objects, parts=parts)


def compare(reference, replica):
    day = date.fromisoformat(reference["day"])
    expected = set(queries(day))
    if reference["day"] != replica["day"] or set(reference["parts"]) != expected:
        raise ValueError("incomplete or misdated reference")
    if not reference["objects"] or set(replica["parts"]) != expected:
        raise ValueError("incomplete scope")
    drift = sorted(
        k
        for k, shape in reference["objects"].items()
        if replica["objects"].get(k) != shape
    )
    diffs = {}
    empty = []
    for k in sorted(expected):
        a, b = reference["parts"][k], replica["parts"][k]
        for n, digest in (a, b):
            if type(n) is not int or n < 0 or len(bytes.fromhex(digest)) != 32:
                raise ValueError("invalid summary")
            if n == 0 and digest != hashlib.sha256(b"").hexdigest():
                raise ValueError("invalid empty digest")
        if a != b:
            diffs[k] = dict(reference=a[0], replica=b[0], count_difference=a[0] - b[0])
        elif not a[0]:
            empty.append(k)
    missing_core = [k for k in empty if k.startswith(("kenfrench.", "etf."))]
    return dict(
        day=reference["day"],
        objects=len(reference["objects"]),
        drift=drift,
        extra=sorted(replica["objects"].keys() - reference["objects"].keys()),
        checks=len(expected),
        equal=len(expected) - len(diffs),
        differences=diffs,
        both_empty=empty,
        missing_core=missing_core,
        status="review" if drift or missing_core or diffs else "matched",
    )
