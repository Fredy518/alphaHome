-- Apply once after the Wind mapping, P0 and shared-history migrations.
-- Only closed calendar months. Retain original observation dates and extraction times.
CREATE VIEW wind.monthly_history AS
WITH cutoff AS (
    SELECT date_trunc('month', now() AT TIME ZONE 'Asia/Shanghai')::date AS first_open_month
), domestic AS (
    SELECT (date_trunc('month',cal_date)+interval '1 month - 1 day')::date AS month_end,
           max(cal_date) FILTER (WHERE is_open=1) AS obs_date
    FROM rawdata.others_calendar CROSS JOIN cutoff
    WHERE exchange='SSE' AND cal_date>=DATE '2014-01-01' AND cal_date<first_open_month
    GROUP BY 1
    HAVING count(DISTINCT cal_date)=extract(day FROM date_trunc('month',max(cal_date))+interval '1 month - 1 day')
), overseas AS (
    SELECT (date_trunc('month',h.date)+interval '1 month - 1 day')::date AS month_end,
           max(h.date) AS obs_date
    FROM rawdata.global_exchange_sessions h JOIN rawdata.global_exchange_sessions u USING(date)
    CROSS JOIN cutoff
    WHERE h.series_id='XHKG' AND u.series_id='XNYS' AND h.date>=DATE '2010-01-01' AND h.date<first_open_month
    GROUP BY 1
), schedule AS (
    SELECT 'bond_risk' AS profile, month_end, obs_date FROM domestic
    UNION ALL SELECT 'global_value', month_end, obs_date FROM overseas
)
SELECT o.profile, s.month_end, o.obs_date, o.code, o.field, o.value, o.unit, o.observed_at, o.source
FROM wind.p0_observation o JOIN schedule s USING(profile,obs_date)
UNION ALL
SELECT 'nanhua', d.month_end, p.obs_date, p.code, 'close', p.value, '点', p.observed_at, p.source
FROM wind.p1_observation p JOIN domestic d USING(obs_date) WHERE p.code='NH0200.NHF'
UNION ALL
SELECT 'ftm', d.month_end, f.trade_date, f.ts_code, v.field, v.value, v.unit, f.observed_at, v.source
FROM wind.index_ftm_monthly f JOIN domestic d ON d.obs_date=f.trade_date
CROSS JOIN LATERAL (VALUES
 ('estpe_fy1',f.estpe_fy1,'倍','WSS'),
 ('west_netprofit_fy1',f.west_netprofit_fy1,'元','WSS'),
 ('west_netprofit_ftm',f.west_netprofit_ftm,'元','WSS'),
 ('ftm_pe',f.ftm_pe,'倍','local')
) v(field,value,unit,source);
COMMENT ON VIEW wind.monthly_history IS '已结束自然月的 Wind 月末值。港美取共同交易日，境内取上交所交易日。ftm_pe 为本地推算。采集时间不等于历史发布日期。';
