-- Install atomically with the independently validated Wind month-end extension.
-- Keep the existing FTM window and the production request sizes.
CREATE OR REPLACE VIEW wind.monthly_history AS
WITH cutoff AS (
    SELECT date_trunc('month', now() AT TIME ZONE 'Asia/Shanghai')::date AS first_open_month
), domestic AS (
    SELECT (date_trunc('month',cal_date)+interval '1 month - 1 day')::date AS month_end,
           max(cal_date) FILTER (WHERE is_open=1) AS obs_date
    FROM rawdata.others_calendar CROSS JOIN cutoff
    WHERE exchange='SSE' AND cal_date>=DATE '2010-01-01' AND cal_date<first_open_month
    GROUP BY 1
    HAVING count(DISTINCT cal_date)=extract(day FROM date_trunc('month',max(cal_date))+interval '1 month - 1 day')
), overseas AS (
    SELECT (date_trunc('month',h.date)+interval '1 month - 1 day')::date AS month_end,
           max(h.date) AS obs_date
    FROM rawdata.global_exchange_sessions h JOIN rawdata.global_exchange_sessions u USING(date)
    CROSS JOIN cutoff
    WHERE h.series_id='XHKG' AND u.series_id='XNYS' AND h.date>=DATE '2010-01-01' AND h.date<first_open_month
    GROUP BY 1
), tokyo AS (
    SELECT (date_trunc('month',date)+interval '1 month - 1 day')::date AS month_end,
           max(date) AS obs_date
    FROM rawdata.global_exchange_sessions CROSS JOIN cutoff
    WHERE series_id='XTKS' AND date>=DATE '2010-01-01' AND date<first_open_month
    GROUP BY 1
), schedule AS (
    SELECT 'bond_risk' AS profile, month_end, obs_date FROM domestic
    UNION ALL SELECT 'global_value', month_end, obs_date FROM overseas
    UNION ALL SELECT 'global_value_ext', month_end, obs_date FROM overseas
    UNION ALL SELECT 'global_value_jp', month_end, obs_date FROM tokyo
)
SELECT CASE WHEN o.profile IN ('global_value_ext','global_value_jp') THEN 'global_value' ELSE o.profile END AS profile,
       s.month_end, o.obs_date, o.code, o.field, o.value, o.unit, o.observed_at, o.source
FROM wind.p0_observation o JOIN schedule s USING(profile,obs_date)
WHERE o.code <> 'HSTECH.HI' OR o.obs_date >= DATE '2020-07-27'
UNION ALL
SELECT 'nanhua', d.month_end, p.obs_date, p.code, 'close', p.value, '点', p.observed_at, p.source
FROM wind.p1_observation p JOIN domestic d USING(obs_date) WHERE p.code='NH0200.NHF'
UNION ALL
SELECT 'ftm', d.month_end, f.trade_date, f.ts_code, v.field, v.value, v.unit, f.observed_at, v.source
FROM wind.index_ftm_monthly f JOIN domestic d ON d.obs_date=f.trade_date AND d.obs_date>=DATE '2014-01-01'
CROSS JOIN LATERAL (VALUES
 ('estpe_fy1',f.estpe_fy1,'倍','WSS'),
 ('west_netprofit_fy1',f.west_netprofit_fy1,'元','WSS'),
 ('west_netprofit_ftm',f.west_netprofit_ftm,'元','WSS'),
 ('ftm_pe',f.ftm_pe,'倍','local')
) v(field,value,unit,source);
COMMENT ON VIEW wind.monthly_history IS '2010年起的已结束月份。境内取上交所月末，日经225取东京月末，其他海外取港美共同月末。按自然月关联。保留实测日期和来源，采集时间不等于历史发布日期。';

-- Only exclude pre-launch HSTECH. A blank or unrequested observation for
-- an already published index must still show as a gap in the full panel.
CREATE OR REPLACE VIEW wind.p0_coverage AS
WITH seen AS (
    SELECT profile, obs_date, count(*) AS actual_values, count(observed_at) AS timed_values
    FROM wind.p0_observation GROUP BY 1,2
), days AS (
    SELECT profile,obs_date,actual_values,timed_values,requested_at
    FROM seen FULL JOIN (SELECT profile,obs_date,requested_at FROM wind.p0_request) r USING(profile,obs_date)
), required AS (
    SELECT profile,count(*) AS n,
        count(*) FILTER (WHERE code='HSTECH.HI') AS tech
    FROM wind.p0_definition GROUP BY 1
), counts AS (
    SELECT profile,obs_date, n - CASE WHEN obs_date < DATE '2020-07-27' THEN tech ELSE 0 END AS expected_values,
           coalesce(actual_values,0) AS actual_values, coalesce(timed_values,0) AS timed_values, requested_at
    FROM days JOIN required USING(profile)
)
SELECT profile,obs_date,expected_values,actual_values,timed_values,
       actual_values=expected_values AS complete,requested_at
FROM counts;
COMMENT ON VIEW wind.p0_coverage IS '按已发布指数的完整字段组核对截面。恒生科技正式发布前不计入。早期NDX与日经PE空缺仍记为不完整，不触发重取。';
