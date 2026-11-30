-- First install after the Wind spot FX source. Use before the global research and coverage views.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE SCHEMA IF NOT EXISTS coinbase;
CREATE SCHEMA IF NOT EXISTS kraken;

CREATE TABLE coinbase.btc_usd_daily (
    date date PRIMARY KEY,
    open double precision NOT NULL,
    high double precision NOT NULL,
    low double precision NOT NULL CHECK (low > 0),
    close double precision NOT NULL,
    volume double precision NOT NULL CHECK (volume >= 0),
    first_seen_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    CHECK (low <= open AND open <= high AND low <= close AND close <= high)
);
CREATE TABLE kraken.xbt_usd_daily (LIKE coinbase.btc_usd_daily INCLUDING ALL);
COMMENT ON TABLE coinbase.btc_usd_daily IS 'Coinbase BTC-USD 现货，UTC 自然日，成交量单位 BTC。first_seen_at 为该日本库首次入库时间。';
COMMENT ON TABLE kraken.xbt_usd_daily IS 'Kraken XBT/USD 现货，UTC 自然日，成交量单位 BTC。仅持久化已结束的日线。';
CREATE VIEW rawdata.btc_usd_daily AS SELECT * FROM coinbase.btc_usd_daily;
CREATE VIEW rawdata.xbt_usd_daily AS SELECT * FROM kraken.xbt_usd_daily;

CREATE VIEW features.btc_spot_daily AS
SELECT c.date,
       (c.date+1)::timestamp AT TIME ZONE 'UTC' AS close_time_utc,
       ((c.date+1)::timestamp AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Shanghai' AS close_time_beijing,
       c.open, c.high, c.low, c.close, c.volume, c.first_seen_at AS coinbase_first_seen_at,
       k.close AS kraken_close, k.first_seen_at AS kraken_first_seen_at,
       (k.close/c.close-1)*10000 AS kraken_minus_coinbase_bps
FROM coinbase.btc_usd_daily c LEFT JOIN kraken.xbt_usd_daily k USING(date);
COMMENT ON VIEW features.btc_spot_daily IS 'BTC 美元现货；价差为（Kraken / Coinbase - 1）× 10000。close_time 表示日线结束时点，首次写库时刻单列。';

CREATE VIEW features.btc_spot_rmb_daily AS
WITH converted AS (
    SELECT c.date, c.close_time_utc, c.close_time_beijing, p.fx_basis, c.close AS close_usd,
           fx.date AS fx_date, c.date-fx.date AS fx_age_days, fx.value AS rmb_per_usd,
           c.close*fx.value AS close_rmb
    FROM features.btc_spot_daily c
    CROSS JOIN (VALUES ('CNY','M0067855'),('CNH','G8322317')) p(fx_basis,series_id)
    LEFT JOIN LATERAL (
        SELECT w.date,w.value FROM wind.macro_global_daily w
        WHERE w.series_id=p.series_id AND w.date<=c.date AND w.value>0
        ORDER BY w.date DESC LIMIT 1
    ) fx ON true
)
SELECT converted.*,lag(date) OVER w AS previous_date,
       close_usd/lag(close_usd) OVER w-1 AS usd_return,
       rmb_per_usd/lag(rmb_per_usd) OVER w-1 AS fx_return,
       close_rmb/lag(close_rmb) OVER w-1 AS rmb_return
FROM converted WINDOW w AS (PARTITION BY fx_basis ORDER BY date);
COMMENT ON VIEW features.btc_spot_rmb_daily IS '以 BTC 观察日或之前最近的 Wind 即期汇率折算，在岸和离岸分别留存实际报价日期。汇率仅有观察日，历史读取不代表当时系统收件时间。';
COMMIT;
