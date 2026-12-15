-- Dated, unadjusted Wind quotes for listed funds that traded zero units.
-- Keep them separate from the exchange trade bars and from suspended products.
CREATE SCHEMA IF NOT EXISTS wind;
CREATE TABLE IF NOT EXISTS wind.fund_no_trade_daily (
    ts_code text NOT NULL CHECK (ts_code ~ '^[0-9]{6}[.](SH|SZ)$'),
    trade_date date NOT NULL,
    trade_status text NOT NULL CHECK (trade_status = '交易'),
    close numeric(15,4) NOT NULL CHECK (close > 0 AND close <> 'NaN'::numeric),
    pre_close numeric(15,4) NOT NULL CHECK (pre_close > 0 AND pre_close <> 'NaN'::numeric),
    volume numeric NOT NULL CHECK (volume = 0),
    amount_yuan numeric NOT NULL CHECK (amount_yuan = 0),
    observed_at timestamptz NOT NULL,
    receipt_sha256 text NOT NULL CHECK (receipt_sha256 ~ '^[a-f0-9]{64}$'),
    PRIMARY KEY (ts_code, trade_date)
);

CREATE OR REPLACE VIEW rawdata.fund_candidate_daily_quote AS
SELECT ts_code, trade_date, close, amount, 'tushare'::text AS source
FROM rawdata.fund_daily
UNION ALL
SELECT w.ts_code::varchar(15), w.trade_date, w.close,
       (w.amount_yuan / 1000)::numeric(20,3), 'wind'::text
FROM wind.fund_no_trade_daily w
WHERE NOT EXISTS (
    SELECT 1 FROM rawdata.fund_daily d
    WHERE d.ts_code=w.ts_code AND d.trade_date=w.trade_date
);
