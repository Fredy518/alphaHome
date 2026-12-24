-- Once per observation month, even if the provider or persistence failed.
CREATE TABLE IF NOT EXISTS wind.index_ftm_monthly_request (
    month_end date PRIMARY KEY,
    trade_date date NOT NULL UNIQUE,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (month_end=(date_trunc('month',trade_date)+interval '1 month - 1 day')::date)
);
CREATE TABLE IF NOT EXISTS wind.index_ftm_monthly (
    trade_date date NOT NULL,
    ts_code varchar(16) NOT NULL CHECK (ts_code IN ('000300.SH','801120.SI')),
    estpe_fy1 double precision NOT NULL CHECK (estpe_fy1>0),
    west_netprofit_fy1 double precision NOT NULL CHECK (west_netprofit_fy1>0),
    west_netprofit_ftm double precision NOT NULL CHECK (west_netprofit_ftm>0),
    ftm_pe double precision NOT NULL CHECK (ftm_pe>0),
    observed_at timestamptz NOT NULL,
    update_time timestamp DEFAULT now(),
    PRIMARY KEY (trade_date,ts_code)
);
COMMENT ON TABLE wind.index_ftm_monthly IS '月末交易日 WSS 截面，实际首次可用时间取 observed_at。ftm_pe 为本地构造值。';
