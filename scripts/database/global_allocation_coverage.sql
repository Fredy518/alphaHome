BEGIN;
CREATE OR REPLACE VIEW features.global_allocation_source_coverage AS
SELECT 'wind.global_asset_history'::text AS source_table,series_id,COUNT(*) AS observation_count,MIN(date) AS first_date,MAX(date) AS latest_date,MAX(update_time) AS last_written FROM wind.global_asset_history GROUP BY series_id
UNION ALL SELECT 'wind.global_edb_benchmarks',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM wind.global_edb_benchmarks GROUP BY series_id
UNION ALL SELECT 'bundesbank.federal_benchmark_yields',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM bundesbank.federal_benchmark_yields GROUP BY series_id
UNION ALL SELECT 'ishares.us_nav_snapshots',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM ishares.us_nav_snapshots GROUP BY series_id
UNION ALL SELECT 'phillyfed.unemployment_vintages',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM phillyfed.unemployment_vintages GROUP BY series_id
UNION ALL SELECT 'ecb.global_fx_reference',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM ecb.global_fx_reference GROUP BY series_id
UNION ALL SELECT 'fred.global_economic_indicators',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM fred.global_economic_indicators GROUP BY series_id
UNION ALL SELECT 'yahoo.global_reference_indices',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM yahoo.global_reference_indices GROUP BY series_id
UNION ALL SELECT 'yahoo.global_etf_returns',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM yahoo.global_etf_returns GROUP BY series_id
UNION ALL SELECT 'msci.global_equity_net_return',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM msci.global_equity_net_return GROUP BY series_id
UNION ALL SELECT 'cfets.fx_swap_curve',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM cfets.fx_swap_curve GROUP BY series_id
UNION ALL SELECT 'cboe.global_risk_indices',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM cboe.global_risk_indices GROUP BY series_id
UNION ALL SELECT 'ishares.allocation_fund_benchmark',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM ishares.allocation_fund_benchmark GROUP BY series_id
UNION ALL SELECT 'calendars.global_exchange_sessions',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM calendars.global_exchange_sessions GROUP BY series_id
UNION ALL SELECT 'mofjp.jgb_yield_curve',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM mofjp.jgb_yield_curve GROUP BY series_id
UNION ALL SELECT 'bis.global_policy_rates',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM bis.global_policy_rates GROUP BY series_id
UNION ALL SELECT 'kenfrench.us_bill_monthly_return',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM kenfrench.us_bill_monthly_return GROUP BY series_id
UNION ALL SELECT 'nyu.us_annual_asset_returns',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM nyu.us_annual_asset_returns GROUP BY series_id
UNION ALL SELECT 'phillyfed.us_macro_release_values',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM phillyfed.us_macro_release_values GROUP BY series_id
UNION ALL SELECT 'phillyfed.employment_release_dates',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM phillyfed.employment_release_dates GROUP BY series_id
UNION ALL SELECT 'cftc.global_futures_positions',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM cftc.global_futures_positions GROUP BY series_id
UNION ALL SELECT 'ishares.global_portfolio_facts',series_id,COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM ishares.global_portfolio_facts GROUP BY series_id
UNION ALL SELECT 'coinbase.btc_usd_daily','BTC-USD'::varchar(48),COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM coinbase.btc_usd_daily
UNION ALL SELECT 'kraken.xbt_usd_daily','XBT/USD'::varchar(48),COUNT(*),MIN(date),MAX(date),MAX(update_time) FROM kraken.xbt_usd_daily;
COMMENT ON VIEW features.global_allocation_source_coverage IS '按来源和序列计数及实际首末日期。失业率历史版本的date是版本季度起始日，CFETS的date是报价日。';
CREATE OR REPLACE VIEW features.us_payroll_release_history AS
WITH current_events AS (
 SELECT vendor_event_date, vendor_event_time,reported_actual,expected,reported_previous,
        date_trunc('month',vendor_event_date)::date AS current_month,
        array_position(ARRAY['一','二','三','四','五','六','七','八','九','十','十一','十二'],
                       substring(event from '\(([^()]+)月\)$')) AS obs_month
 FROM features.us_macro_publication_events WHERE event LIKE '美国季调后非农就业人口变动(%'
), published AS (
 SELECT date AS observation_date,release_date,NULL::text AS vendor_time,NULL::text AS vendor_actual,
        NULL::text AS vendor_expected,NULL::text AS vendor_prior,'BLS historic archive via Philadelphia Fed'::text AS timing_source
 FROM phillyfed.employment_release_dates
 UNION ALL SELECT (current_month-make_interval(months=>((extract(month FROM current_month)::int-obs_month+11)%12)+1)
       +interval '1 month'-interval '1 day')::date,vendor_event_date,vendor_event_time,reported_actual,expected,reported_previous,'TuShare economic calendar'
 FROM current_events WHERE obs_month IS NOT NULL AND reported_actual IS NOT NULL
)
SELECT r.date AS observation_month_end,r.first_value,r.second_value,r.third_value,r.latest_value,r.unit,
       p.release_date,p.vendor_time,p.vendor_actual,p.vendor_expected,p.vendor_prior,p.timing_source
FROM phillyfed.us_macro_release_values r LEFT JOIN published p ON p.observation_date=r.date WHERE r.series_id='EMPLOY';
COMMIT;
