-- Apply in the same transaction as the checked 2021-01 to 2026-11 seed.
-- Separate profiles keep the first 203 months and original claims unchanged.
ALTER TABLE wind.p0_definition
    DROP CONSTRAINT p0_definition_profile_check,
    ADD CONSTRAINT p0_definition_profile_check CHECK
      (profile IN ('bond_risk','global_value','global_value_ext','global_value_jp','credit_curve','macro_month'));
ALTER TABLE wind.p0_request
    DROP CONSTRAINT p0_direct_only,
    DROP CONSTRAINT p0_request_check1,
    ADD CONSTRAINT p0_direct_only CHECK
      (profile IN ('bond_risk','global_value','global_value_ext','global_value_jp')),
    ADD CONSTRAINT p0_request_check1 CHECK (expected_values > 0 AND expected_values = CASE profile
        WHEN 'bond_risk' THEN 4 WHEN 'global_value' THEN 6
        WHEN 'global_value_ext' THEN 9 WHEN 'global_value_jp' THEN 3 ELSE -1 END);
INSERT INTO wind.p0_definition (profile,code,field,title,unit,api)
SELECT g.profile,g.code,s.field,s.title,s.unit,s.api
FROM wind.p0_definition s
CROSS JOIN (VALUES ('global_value_ext','NDX.GI'), ('global_value_ext','HSTECH.HI'),
                   ('global_value_ext','HSCEI.HI'), ('global_value_jp','N225.GI')) g(profile,code)
WHERE s.profile='global_value' AND s.code='SPX.GI';

CREATE OR REPLACE VIEW wind.monthly_history AS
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
), tokyo AS (
    SELECT (date_trunc('month',date)+interval '1 month - 1 day')::date AS month_end,
           max(date) AS obs_date
    FROM rawdata.global_exchange_sessions CROSS JOIN cutoff
    WHERE series_id='XTKS' AND date>=DATE '2021-01-01' AND date<first_open_month
    GROUP BY 1
), schedule AS (
    SELECT 'bond_risk' AS profile, month_end, obs_date FROM domestic
    UNION ALL SELECT 'global_value', month_end, obs_date FROM overseas
    UNION ALL SELECT 'global_value_ext', month_end, obs_date FROM overseas WHERE month_end >= DATE '2021-01-01'
    UNION ALL SELECT 'global_value_jp', month_end, obs_date FROM tokyo
)
SELECT CASE WHEN o.profile IN ('global_value_ext','global_value_jp') THEN 'global_value' ELSE o.profile END AS profile,
       s.month_end, o.obs_date, o.code, o.field, o.value, o.unit, o.observed_at, o.source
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
COMMENT ON VIEW wind.monthly_history IS '已结束月份。global_value 含港美共同交易日及日经225东京月末，按自然月关联并保留实际观察日。ftm_pe 为本地推算。采集时间不等于历史发布日期。';
