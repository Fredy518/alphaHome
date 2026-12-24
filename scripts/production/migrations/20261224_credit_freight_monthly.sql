-- Narrow provenance extension for historical ChinaBond snapshots only.
-- Retain the original three source paths and the source/observation time checks.
ALTER TABLE wind.p0_observation DROP CONSTRAINT p0_source_time,
    ADD CONSTRAINT p0_source_time CHECK (
        (observed_at IS NOT NULL AND source IN ('WSS','WSD','EDB'))
        OR (source LIKE 'WindEDB_%.xlsx' AND (observed_at IS NULL OR profile IN ('credit_curve','macro_month')))
        OR (observed_at IS NULL AND profile IN ('credit_curve','macro_month') AND
            source IN ('Wind第五批补齐_20261130.xlsx','Wind后台正式补数_20261130.xlsx'))
        OR (source='ChinaBond' AND profile='credit_curve' AND observed_at IS NOT NULL
            AND obs_date BETWEEN DATE '2010-01-01' AND DATE '2013-12-31'
            AND code IN ('M1004263','M1004271','S0059771','S0059773','S0059774','S0059776')
            AND field=code AND unit IS NOT DISTINCT FROM '%')
    );

-- Each series keeps its own last observation date. Require archive coverage
-- through month end, including December when the last index print can be early.
CREATE VIEW wind.credit_freight_monthly AS
WITH archive AS (
    SELECT c, max(a.requested_end) AS thru
    FROM wind.shared_archive a CROSS JOIN LATERAL unnest(a.codes) AS k(c)
    WHERE c IN ('S0031550','S0000066','M1004263','M1004271','S0059771','S0059773','S0059774','S0059776')
    GROUP BY c
), horizon AS (
    SELECT least(min(thru),date_trunc('month',now() AT TIME ZONE 'Asia/Shanghai')::date-1) AS cutoff
    FROM archive HAVING count(*)=8
), yield_days AS (
    SELECT (date_trunc('month',obs_date)+interval '1 month - 1 day')::date AS month_end,obs_date,
       max(value) FILTER (WHERE code='M1004263') AS cdb1_pct,
       max(value) FILTER (WHERE code='M1004271') AS cdb10_pct,
       max(value) FILTER (WHERE code='S0059771') AS aaa1_pct,
       max(value) FILTER (WHERE code='S0059773') AS aaa3_pct,
       max(value) FILTER (WHERE code='S0059774') AS aaa5_pct,
       max(value) FILTER (WHERE code='S0059776') AS aaa10_pct,
       CASE WHEN count(distinct source)=1 THEN min(source) ELSE 'mixed' END AS curve_source,
       CASE WHEN count(observed_at)=6 THEN max(observed_at) END AS curve_observed_at,
       count(*) AS n
    FROM wind.p0_observation
    WHERE profile='credit_curve' AND obs_date>=DATE '2010-01-01'
    GROUP BY obs_date
), ym AS (
    SELECT DISTINCT ON (month_end) * FROM yield_days ORDER BY month_end,obs_date DESC
), shipping AS (
    SELECT DISTINCT ON (code, month_end)
      (date_trunc('month',obs_date)+interval '1 month - 1 day')::date AS month_end,
      code, obs_date, value, source, observed_at
    FROM wind.p1_observation WHERE code IN ('S0031550','S0000066') AND obs_date>=DATE '2010-01-01'
    ORDER BY code, month_end, obs_date DESC
)
SELECT y.month_end,y.obs_date AS curve_date,
       y.cdb1_pct,y.cdb10_pct,y.aaa1_pct,y.aaa3_pct,y.aaa5_pct,y.aaa10_pct,
       s.cn5_pct,s.cn10_pct,s.aaa_minus_cgb_5y,s.aaa_minus_cgb_10y,s.aaa_minus_cdb_1y,s.aaa_minus_cdb_10y,
       b.obs_date AS bdi_date,b.value AS bdi,c.obs_date AS ccfi_date,c.value AS ccfi,
       y.curve_source,b.source AS bdi_source,c.source AS ccfi_source,
       y.curve_observed_at,b.observed_at AS bdi_observed_at,c.observed_at AS ccfi_observed_at
FROM ym y JOIN wind.p0_credit_spread_bp s ON s.obs_date=y.obs_date
JOIN shipping b ON b.month_end=y.month_end AND b.code='S0031550'
JOIN shipping c ON c.month_end=y.month_end AND c.code='S0000066'
CROSS JOIN horizon h
WHERE y.n=6 AND y.month_end<=h.cutoff AND s.cn5_pct IS NOT NULL AND s.cn10_pct IS NOT NULL;
COMMENT ON VIEW wind.credit_freight_monthly IS '完整归档月的最后可用观测。收益率为百分数，四项利差为基点。BDI 和 CCFI 分别按所属月最后记录，不用月均值。采集时间不等于历史首次发布时间。';
