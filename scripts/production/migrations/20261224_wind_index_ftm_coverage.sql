-- Apply once after 20261224_wind_index_ftm_scope.sql. Keep the exact publication
-- dates used to construct the historical budget, independent of later vendor changes.
ALTER TABLE wind.index_ftm_universe ADD COLUMN published_on date;
UPDATE wind.index_ftm_universe u SET published_on=b.list_date
FROM rawdata.index_basic b WHERE b.ts_code=u.ts_code;
ALTER TABLE wind.index_ftm_universe ALTER COLUMN published_on SET NOT NULL;
COMMENT ON COLUMN wind.index_ftm_universe.published_on IS '指数正式发布日期。2021年起，按发布后首个月末交易日开始预期覆盖。';

CREATE OR REPLACE VIEW wind.index_ftm_coverage AS
WITH calendar AS (
 SELECT max(cal_date) FILTER (WHERE is_open=1) AS trade_date
 FROM rawdata.others_calendar
 WHERE exchange='SSE' AND cal_date >= DATE '2021-01-01'
   AND cal_date < date_trunc('month',now() AT TIME ZONE 'Asia/Shanghai')::date
 GROUP BY date_trunc('month',cal_date)
 HAVING count(DISTINCT cal_date)=extract(day FROM date_trunc('month',max(cal_date))+interval '1 month - 1 day')
), dates AS (
 SELECT trade_date FROM calendar WHERE trade_date IS NOT NULL
 UNION SELECT trade_date FROM wind.index_ftm_monthly
 UNION SELECT trade_date FROM wind.index_ftm_monthly_request
), expected AS (
 SELECT d.trade_date,u.ts_code FROM dates d JOIN wind.index_ftm_universe u
   ON u.published_on<=d.trade_date
)
SELECT e.trade_date,count(*) AS expected_indices,count(o.ts_code) AS actual_indices,
 count(o.ftm_pe) AS positive_pe,
 count(*) = count(o.ts_code) AS complete,
 array_agg(e.ts_code ORDER BY e.ts_code) FILTER (WHERE o.ts_code IS NULL) AS missing_codes,
 max(r.requested_at) AS requested_at, max(cardinality(r.requested_codes))*3 AS scheduled_values
FROM expected e LEFT JOIN wind.index_ftm_monthly o USING(trade_date,ts_code)
LEFT JOIN wind.index_ftm_monthly_request r USING(trade_date)
GROUP BY e.trade_date;
COMMENT ON VIEW wind.index_ftm_coverage IS '2021年起按发布日和上交所月末日历核对完整性。只核对三项原值。亏损导致的空推算PE不算缺失。';
