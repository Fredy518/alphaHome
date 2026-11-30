-- Second batch: additive source tables and reader mappings.
BEGIN;
SET LOCAL lock_timeout='5s';
CREATE SCHEMA IF NOT EXISTS ecb;
CREATE SCHEMA IF NOT EXISTS msci;
CREATE SCHEMA IF NOT EXISTS cboe;
CREATE SCHEMA IF NOT EXISTS phillyfed;
CREATE SCHEMA IF NOT EXISTS cfets;
CREATE SCHEMA IF NOT EXISTS calendars;

CREATE TABLE yahoo.global_etf_returns (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL CHECK(value>0), adjusted_close double precision NOT NULL CHECK(adjusted_close>0), distribution double precision, capital_gain double precision, split_ratio double precision,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_etf_returns AS SELECT * FROM yahoo.global_etf_returns;

CREATE TABLE msci.global_equity_net_return (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_equity_net_return AS SELECT * FROM msci.global_equity_net_return;

CREATE TABLE ecb.global_fx_reference (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_fx_reference AS SELECT * FROM ecb.global_fx_reference;

CREATE TABLE fred.global_economic_indicators (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_economic_indicators AS SELECT * FROM fred.global_economic_indicators;

CREATE TABLE wind.global_asset_history (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_asset_history AS SELECT * FROM wind.global_asset_history;

CREATE TABLE cboe.global_risk_indices (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_risk_indices AS SELECT * FROM cboe.global_risk_indices;

CREATE TABLE calendars.global_exchange_sessions (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    open_utc timestamptz NOT NULL, close_utc timestamptz NOT NULL, early_close boolean NOT NULL, timezone varchar(64) NOT NULL, CHECK(close_utc>open_utc),
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.global_exchange_sessions AS SELECT * FROM calendars.global_exchange_sessions;

CREATE TABLE phillyfed.us_macro_release_values (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    first_value double precision NOT NULL, second_value double precision, third_value double precision, latest_value double precision, unit text NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.us_macro_release_values AS SELECT * FROM phillyfed.us_macro_release_values;

CREATE TABLE cfets.fx_swap_curve (
    series_id varchar(48) NOT NULL, date date NOT NULL,
    value double precision NOT NULL, maturity date NOT NULL, quote_source text NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(series_id,date)
);
CREATE VIEW rawdata.fx_swap_curve AS SELECT * FROM cfets.fx_swap_curve;
COMMIT;
