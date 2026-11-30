-- First installation of publication snapshots. Run after global_allocation_daily.sql.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE SCHEMA IF NOT EXISTS federalreserve;

CREATE TABLE federalreserve.macro_h41_wednesday (
    date date NOT NULL,
    released_on date NOT NULL,
    source_url text,
    walcl bigint NOT NULL,
    tga bigint NOT NULL,
    reserves bigint NOT NULL,
    rrp_total bigint NOT NULL,
    rrp_others bigint NOT NULL,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (date, released_on)
);
CREATE INDEX idx_macro_h41_wednesday_update_time ON federalreserve.macro_h41_wednesday(update_time);
CREATE VIEW rawdata.macro_h41_wednesday AS SELECT * FROM federalreserve.macro_h41_wednesday;

CREATE SCHEMA IF NOT EXISTS tushare;
CREATE TABLE tushare.macro_ecocal_snapshots (
    date date NOT NULL,
    observed_at timestamptz NOT NULL,
    event_at timestamptz NOT NULL,
    country text NOT NULL,
    event text NOT NULL,
    forecast text,
    actual text,
    previous text,
    stage text,
    update_time timestamp DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (observed_at, event_at, country, event)
);
CREATE INDEX idx_macro_ecocal_snapshots_date ON tushare.macro_ecocal_snapshots(date);
CREATE INDEX idx_macro_ecocal_snapshots_update_time ON tushare.macro_ecocal_snapshots(update_time);
CREATE VIEW rawdata.macro_ecocal_snapshots AS SELECT * FROM tushare.macro_ecocal_snapshots;
COMMIT;
