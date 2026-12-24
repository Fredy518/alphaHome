-- Apply once with the validated issuer seed. These are source disclosures, not Wind quotes.
CREATE SCHEMA IF NOT EXISTS issuer;
CREATE TABLE issuer.global_index_valuation_monthly (
 provider text NOT NULL, series_id text NOT NULL, index_name text NOT NULL,
 month_end date NOT NULL, as_of date NOT NULL,
 pe double precision NOT NULL CHECK (pe>0 AND pe<=1000),
 pe_fwd double precision NOT NULL CHECK (pe_fwd>0 AND pe_fwd<=1000),
 pb double precision NOT NULL CHECK (pb>0 AND pb<=1000),
 dividend_pct double precision NOT NULL CHECK (dividend_pct>0 AND dividend_pct<=100),
 pe_ex_negative double precision CHECK (pe_ex_negative>0 AND pe_ex_negative<=1000),
 pe_fwd_ex_negative double precision CHECK (pe_fwd_ex_negative>0 AND pe_fwd_ex_negative<=1000),
 source_url text NOT NULL, source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
 observed_at timestamptz NOT NULL, source_last_modified timestamptz,
 update_time timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (series_id,month_end),
 CHECK (month_end=(date_trunc('month',as_of)+interval '1 month - 1 day')::date AND month_end-as_of<=7),
 CHECK (month_end<(observed_at AT TIME ZONE 'Asia/Shanghai')::date),
 CHECK ((provider='STOXX' AND series_id='SXXP' AND index_name='STOXX Europe 600'
         AND pe_ex_negative IS NOT NULL AND pe_fwd_ex_negative IS NOT NULL
         AND source_url LIKE 'https://stoxx.com/index/%')
     OR (provider='MSCI' AND (series_id,index_name) IN (('892400','MSCI ACWI'),('991000','MSCI World ex USA'),('891800','MSCI Emerging Markets'))
         AND pe_ex_negative IS NULL AND pe_fwd_ex_negative IS NULL
         AND source_url LIKE 'https://www.msci.com/documents/%'))
);
COMMENT ON TABLE issuer.global_index_valuation_monthly IS '指数公司月报的首个已核验快照。按正文报告日归月，独立于 Wind。';
COMMENT ON COLUMN issuer.global_index_valuation_monthly.as_of IS '报告正文日期，不是发布日期。';
COMMENT ON COLUMN issuer.global_index_valuation_monthly.observed_at IS '系统实际获取该份资料的时间，回补数据不证明当时已知。';
COMMENT ON COLUMN issuer.global_index_valuation_monthly.pe_fwd IS 'MSCI P/E Fwd 或 STOXX Projected（含亏损），倍。两家口径分开。';
COMMENT ON COLUMN issuer.global_index_valuation_monthly.dividend_pct IS '各发布方口径，数值 2 表示 2%。';
CREATE VIEW rawdata.global_index_valuation_monthly AS SELECT * FROM issuer.global_index_valuation_monthly;
CREATE TABLE issuer.valuation_attempt (
 series_id text NOT NULL CHECK (series_id IN ('SXXP','892400','991000','891800')),
 month_end date NOT NULL,
 check_date date NOT NULL DEFAULT (now() AT TIME ZONE 'Asia/Shanghai')::date,
 attempted_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(series_id,month_end,check_date),
 CHECK (month_end=date_trunc('month',check_date)::date-1)
);
COMMENT ON TABLE issuer.valuation_attempt IS '上月尚缺的公开月报每日每只至多查询一次，按上海时间。';