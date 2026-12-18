-- One-time deployment. Keep vendor values separate from the YTD cash proxy.
CREATE VIEW features.stock_fcf_scope AS
SELECT ts_code,end_date AS report_period,ann_date AS valid_from,
       lead(ann_date) OVER (PARTITION BY ts_code,end_date ORDER BY ann_date) AS valid_until_exclusive,
       source_ann_date,source_f_ann_date,source_update_time,source_version_hash,
       free_cashflow AS tushare_free_cashflow,
       n_cashflow_act AS operating_cash_ytd,c_pay_acq_const_fiolta AS capex_cash_ytd,
       n_cashflow_act-c_pay_acq_const_fiolta AS operating_less_capex_ytd
FROM pit.pit_cashflow_quarterly WHERE data_source='report';

CREATE TABLE features.tinysoft_daily_scope_input (
    trade_date date NOT NULL, ts_code text NOT NULL,
    tiny_close numeric NOT NULL CHECK(tiny_close>0 AND tiny_close<'Infinity'),
    tiny_shares bigint NOT NULL CHECK(tiny_shares>=0),
    tiny_yuan numeric NOT NULL CHECK(tiny_yuan>=0 AND tiny_yuan<'Infinity'),
    observed_at timestamptz NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY(trade_date,ts_code)
);

CREATE TABLE IF NOT EXISTS features.tinysoft_scope_alias(
 trade_date date,ts_code text,vendor_code text not null,primary key(trade_date,ts_code));
CREATE TABLE IF NOT EXISTS features.block_trade_scope_evidence(
 trade_date date,ts_code text,shares bigint NOT NULL CHECK(shares>0),yuan numeric NOT NULL CHECK(yuan>0),
 prints jsonb NOT NULL, observed_at timestamptz DEFAULT current_timestamp, PRIMARY KEY(trade_date,ts_code));

CREATE OR REPLACE VIEW features.stock_daily_scope AS
WITH blocks AS (
 SELECT trade_date,ts_code,sum(volume)*10000 AS block_shares,
        sum(volume*price)*10000 AS block_yuan
 FROM rawdata.stock_blocktrade GROUP BY trade_date,ts_code
), compared AS (
 SELECT d.trade_date,d.ts_code,d.close,d.volume*100 AS tushare_shares,d.amount*1000 AS tushare_yuan,
        t.tiny_close,t.tiny_shares,t.tiny_yuan,t.observed_at,coalesce(b.block_shares,e.shares) AS block_shares,coalesce(b.block_yuan,e.yuan) AS block_yuan,
        t.tiny_shares-d.volume*100 AS delta_shares,t.tiny_yuan-d.amount*1000 AS delta_yuan
 FROM rawdata.stock_daily d LEFT JOIN features.tinysoft_daily_scope_input t USING(trade_date,ts_code)
 LEFT JOIN features.tinysoft_scope_alias a USING(trade_date,ts_code)
 LEFT JOIN features.block_trade_scope_evidence e USING(trade_date,ts_code)
 LEFT JOIN blocks b ON b.trade_date=d.trade_date AND b.ts_code=coalesce(a.vendor_code,d.ts_code)
), classified AS (
 SELECT *, CASE
 WHEN tiny_shares IS NULL THEN 'unobserved'
 WHEN close IS DISTINCT FROM tiny_close OR delta_yuan IS NULL OR delta_shares IS NULL THEN 'review'
 WHEN delta_shares=0 AND abs(delta_yuan)<=1 THEN 'same'
 WHEN trade_date >= DATE '2026-07-06' AND delta_shares>0 AND right(ts_code,3) IN ('.SH','.SZ')
      AND abs(delta_yuan-close*delta_shares)<=1 THEN 'after_close_implied'
 WHEN delta_shares>0 AND right(ts_code,3)='.BJ' AND delta_shares=block_shares
      AND abs(delta_yuan-block_yuan)<=1 THEN 'block_matched'
 WHEN delta_shares<0 AND right(ts_code,3)='.BJ' AND -delta_shares=block_shares
      AND abs(delta_yuan+block_yuan)<=1 THEN 'block_in_tushare_only'
 ELSE 'review' END AS scope_status
 FROM compared
)
SELECT *, CASE WHEN scope_status='after_close_implied' THEN delta_shares
               WHEN scope_status='same' AND right(ts_code,3) IN ('.SH','.SZ') THEN 0 END AS after_close_shares,
          CASE WHEN scope_status='after_close_implied' THEN delta_shares*close
               WHEN scope_status='same' AND right(ts_code,3) IN ('.SH','.SZ') THEN 0 END AS after_close_yuan
FROM classified;

-- Suppress duplicate mapped codes for market aggregates only. Keep raw keys in the audit view.
CREATE OR REPLACE VIEW features.stock_daily_scope_unique AS
SELECT s.*,coalesce(a.vendor_code,m.ts_code_new,s.ts_code) AS vendor_code
FROM features.stock_daily_scope s
LEFT JOIN features.tinysoft_scope_alias a USING(trade_date,ts_code)
LEFT JOIN rawdata.stock_code_mapping m ON m.ts_code_old=s.ts_code
LEFT JOIN rawdata.stock_daily native
 ON native.trade_date=s.trade_date AND native.ts_code=coalesce(a.vendor_code,m.ts_code_new)
WHERE native.ts_code IS NULL;
