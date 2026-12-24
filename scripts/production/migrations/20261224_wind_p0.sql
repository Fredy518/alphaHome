-- Installed atomically with the verified seed by bootstrap_wind_p0.py.
CREATE TABLE wind.p0_definition (
    profile text NOT NULL CHECK (profile IN ('bond_risk','global_value','credit_curve','macro_month')),
    code text NOT NULL, field text NOT NULL, title text NOT NULL, unit text,
    api text NOT NULL CHECK (api IN ('EDB','WSS')),
    PRIMARY KEY (profile,code,field)
);

CREATE TABLE wind.p0_observation (
    profile text NOT NULL, obs_date date NOT NULL, code text NOT NULL, field text NOT NULL,
    value double precision NOT NULL CHECK (
        value > '-Infinity'::float8 AND value < 'Infinity'::float8 AND value <> 0
        AND (value > 0 OR code IN ('M6179492','M6179495'))
    ),
    unit text, source text NOT NULL, observed_at timestamptz,
    provider_updated text, update_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (profile,obs_date,code,field),
    FOREIGN KEY (profile,code,field) REFERENCES wind.p0_definition,
    CHECK (profile <> 'macro_month' OR extract(day FROM obs_date+1)=1),
    CHECK ((observed_at IS NOT NULL AND source IN ('WSS','WSD','EDB'))
        OR (observed_at IS NULL AND source LIKE 'WindEDB_%.xlsx'))
);
COMMENT ON COLUMN wind.p0_observation.observed_at IS '实际采集时间。历史工作簿未知时留空，观察日和入库时间均不代表首次可见日。';
COMMENT ON COLUMN wind.p0_observation.provider_updated IS 'EDB 返回的序列更新时间原文，不代表本观察值首发时间。';
CREATE VIEW rawdata.p0_observation AS SELECT * FROM wind.p0_observation;
CREATE VIEW rawdata.p0_definition AS SELECT * FROM wind.p0_definition;

CREATE TABLE wind.p0_request (
    profile text NOT NULL, month_end date NOT NULL, obs_date date NOT NULL,
    expected_values smallint NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (profile,month_end),
    UNIQUE (profile,obs_date),
    CHECK (month_end=(date_trunc('month',obs_date)+interval '1 month - 1 day')::date),
    CHECK (month_end >= DATE '2026-12-31'),
    CHECK (expected_values = CASE profile WHEN 'bond_risk' THEN 4 WHEN 'global_value' THEN 6
                WHEN 'credit_curve' THEN 6 WHEN 'macro_month' THEN 5 ELSE -1 END AND expected_values > 0),
    CHECK (month_end=date_trunc('month',requested_at AT TIME ZONE 'Asia/Shanghai')::date-1)
);
COMMENT ON TABLE wind.p0_request IS '调用前持久化的月度占位，每组每月最多一次。失败不删除，非 Wind 计费记录。';

CREATE TABLE wind.p0_issuer_check (
    code text NOT NULL, obs_date date NOT NULL, wealth double precision NOT NULL,
    cf_duration double precision NOT NULL, mv_duration double precision NOT NULL,
    cf_convexity double precision NOT NULL, mv_convexity double precision NOT NULL,
    cf_ytm_pct double precision NOT NULL, mv_ytm_pct double precision NOT NULL,
    term_years double precision NOT NULL, source text NOT NULL,
    PRIMARY KEY (code,obs_date)
);
COMMENT ON TABLE wind.p0_issuer_check IS '中债官网历史对照样本。仅用于核验，不计入 Wind 指标，不自动刷新。';

CREATE VIEW wind.p0_coverage AS
WITH seen AS (
    SELECT profile,obs_date,count(*) AS actual_values, count(observed_at) AS timed_values
    FROM wind.p0_observation GROUP BY 1,2
), required AS (
    SELECT profile,count(*) AS expected_values FROM wind.p0_definition GROUP BY 1
)
SELECT profile,obs_date,expected_values,coalesce(actual_values,0) AS actual_values,
       coalesce(timed_values,0) AS timed_values,
       coalesce(actual_values,0)=expected_values AS complete, requested_at
FROM seen FULL JOIN (SELECT profile,obs_date,requested_at FROM wind.p0_request) r USING(profile,obs_date)
JOIN required USING(profile);

CREATE VIEW wind.p0_credit_spread_bp AS
WITH curve AS (
    SELECT obs_date,
      max(value) FILTER (WHERE code='M1004263')::numeric cdb1,
      max(value) FILTER (WHERE code='M1004271')::numeric cdb10,
      max(value) FILTER (WHERE code='S0059771')::numeric aaa1,
      max(value) FILTER (WHERE code='S0059774')::numeric aaa5,
      max(value) FILTER (WHERE code='S0059776')::numeric aaa10
    FROM wind.p0_observation WHERE profile='credit_curve'
    GROUP BY obs_date HAVING count(*)=6
), benchmark AS (
    SELECT date AS obs_date,
      max(yield) FILTER (WHERE term='5y')::numeric cn5_pct,
      max(yield) FILTER (WHERE term='10y')::numeric cn10_pct
    FROM rawdata.macro_bond_rate WHERE country='CN' AND term IN ('5y','10y') GROUP BY date
)
SELECT obs_date,cn5_pct,cn10_pct,
       round((aaa5-cn5_pct)*100,4) AS aaa_minus_cgb_5y,
       round((aaa10-cn10_pct)*100,4) AS aaa_minus_cgb_10y,
       round((aaa1-cdb1)*100,4) AS aaa_minus_cdb_1y,
       round((aaa10-cdb10)*100,4) AS aaa_minus_cdb_10y
FROM curve LEFT JOIN benchmark USING(obs_date);

CREATE VIEW wind.p0_macro_vintages AS
SELECT a.obs_date,a.value AS current_value,b.value AS initial_value,a.value-b.value AS difference
FROM wind.p0_observation a JOIN wind.p0_observation b USING(profile,obs_date)
WHERE a.profile='macro_month' AND a.code='M6179492' AND b.code='M6179495';
COMMENT ON VIEW wind.p0_macro_vintages IS '政府债券社融当月值及初值，单位亿元。current_value 是本库采集时点的值，后续修订不自动回刷。';
