-- First install. An existing target relation aborts this transaction.
BEGIN;
SET LOCAL lock_timeout = '5s';

COMMENT ON COLUMN fred.macro_credit_spread.credit_spread IS 'BAAFF；穆迪 Baa 企业债收益率减有效联邦基金利率，单位为百分点。';
COMMENT ON COLUMN rawdata.macro_credit_spread.credit_spread IS 'BAAFF；穆迪 Baa 企业债收益率减有效联邦基金利率，单位为百分点。';
CREATE SCHEMA IF NOT EXISTS yahoo;
CREATE SCHEMA IF NOT EXISTS wind;

CREATE TABLE yahoo.index_sp500_total_return (
    date date PRIMARY KEY,
    value numeric(18,8) NOT NULL CHECK (value > 0),
    update_time timestamp DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON COLUMN yahoo.index_sp500_total_return.value IS '^SP500TR；标普500美元全收益指数点位，含分红再投资。';
CREATE VIEW rawdata.index_sp500_total_return AS SELECT * FROM yahoo.index_sp500_total_return;
COMMENT ON COLUMN rawdata.index_sp500_total_return.value IS '^SP500TR；标普500美元全收益指数点位，含分红再投资。';

CREATE TABLE fred.index_nasdaq100_total_return (
    date date PRIMARY KEY,
    value numeric(18,8) NOT NULL CHECK (value > 0),
    update_time timestamp DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON COLUMN fred.index_nasdaq100_total_return.value IS 'NASDAQXNDX；纳指100美元全收益指数点位，含分红再投资。';
CREATE VIEW rawdata.index_nasdaq100_total_return AS SELECT * FROM fred.index_nasdaq100_total_return;
COMMENT ON COLUMN rawdata.index_nasdaq100_total_return.value IS 'NASDAQXNDX；纳指100美元全收益指数点位，含分红再投资。';

CREATE TABLE fred.macro_us_real_yield_10y (
    date date PRIMARY KEY,
    value numeric(18,8) NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON COLUMN fred.macro_us_real_yield_10y.value IS 'DFII10；10年期美国通胀保值国债固定期限收益率，百分数（2.5 代表 2.5%）。';
CREATE VIEW rawdata.macro_us_real_yield_10y AS SELECT * FROM fred.macro_us_real_yield_10y;
COMMENT ON COLUMN rawdata.macro_us_real_yield_10y.value IS 'DFII10；10年期美国通胀保值国债固定期限收益率，百分数（2.5 代表 2.5%）。';

CREATE TABLE fred.macro_us_ig_oas (
    date date PRIMARY KEY,
    value numeric(18,8) NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON COLUMN fred.macro_us_ig_oas.value IS 'BAMLC0A0CM；ICE BofA 美国投资级公司债 OAS，单位为百分点。';
CREATE VIEW rawdata.macro_us_ig_oas AS SELECT * FROM fred.macro_us_ig_oas;
COMMENT ON COLUMN rawdata.macro_us_ig_oas.value IS 'BAMLC0A0CM；ICE BofA 美国投资级公司债 OAS，单位为百分点。';

CREATE TABLE fred.macro_us_hy_oas (
    date date PRIMARY KEY,
    value numeric(18,8) NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP
);
COMMENT ON COLUMN fred.macro_us_hy_oas.value IS 'BAMLH0A0HYM2；ICE BofA 美国高收益公司债 OAS，单位为百分点。';
CREATE VIEW rawdata.macro_us_hy_oas AS SELECT * FROM fred.macro_us_hy_oas;
COMMENT ON COLUMN rawdata.macro_us_hy_oas.value IS 'BAMLH0A0HYM2；ICE BofA 美国高收益公司债 OAS，单位为百分点。';

CREATE TABLE wind.macro_global_daily (
    series_id varchar(12) NOT NULL CHECK (series_id IN ('M0067855','G8322317','G1147401')),
    date date NOT NULL,
    value numeric(18,8) NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (series_id, date),
    CHECK (series_id = 'G1147401' OR value > 0)
);
COMMENT ON TABLE wind.macro_global_daily IS 'Wind EDB。M0067855、G8322317 为每美元在岸/离岸人民币报价；G1147401 为美国财政部10年实际利率（%），仅存可辨识的非零补充观测。';
CREATE VIEW rawdata.macro_global_daily AS SELECT * FROM wind.macro_global_daily;

CREATE VIEW features.us_real_yield_10y_daily AS
SELECT date, value AS yield_pct, 'FRED:DFII10'::text AS source_series
FROM fred.macro_us_real_yield_10y
UNION ALL
SELECT w.date, w.value, 'Wind:G1147401'
FROM wind.macro_global_daily w
WHERE w.series_id = 'G1147401'
  AND NOT EXISTS (SELECT FROM fred.macro_us_real_yield_10y f WHERE f.date = w.date);

CREATE VIEW features.us_equity_rmb_total_return AS
WITH indices AS (
    SELECT date, 'SP500TR'::text AS index_id, value AS usd_level FROM yahoo.index_sp500_total_return
    UNION ALL
    SELECT date, 'NASDAQXNDX', value FROM fred.index_nasdaq100_total_return
), matched AS (
    SELECT i.date, i.index_id, i.usd_level, w.value AS rmb_per_usd,
           CASE w.series_id WHEN 'M0067855' THEN 'CNY' ELSE 'CNH' END AS currency
    FROM indices i JOIN wind.macro_global_daily w USING (date)
    WHERE w.series_id IN ('M0067855','G8322317')
), intervals AS (
    SELECT *, lag(date) OVER series AS previous_date,
           lag(usd_level) OVER series AS previous_usd, lag(rmb_per_usd) OVER series AS previous_fx
    FROM matched WINDOW series AS (PARTITION BY index_id, currency ORDER BY date)
)
SELECT date, previous_date, index_id, currency, usd_level, rmb_per_usd,
       usd_level / previous_usd - 1 AS usd_return,
       rmb_per_usd / previous_fx - 1 AS fx_return,
       (usd_level * rmb_per_usd) / (previous_usd * previous_fx) - 1 AS rmb_return
FROM intervals;
COMMENT ON VIEW features.us_equity_rmb_total_return IS '收盘后研究估值，严格使用两端共有观察日。收益为小数；跨休市可覆盖多日；不代表A股同日可得或QDII实际收益。';

COMMIT;
