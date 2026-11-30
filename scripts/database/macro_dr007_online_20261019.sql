-- New online DR007 relation only; the Excel archive and its view are untouched.
BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE SCHEMA IF NOT EXISTS tushare;
CREATE TABLE tushare.macro_dr007 (
    "trade_date" DATE NOT NULL,
    "ts_code" VARCHAR(16) NOT NULL,
    "repo_maturity" VARCHAR(16) NOT NULL,
    "dr007_pct" NUMERIC(12,6) NOT NULL,
    "close_pct" NUMERIC(12,6),
    "availability_date_proxy" DATE NOT NULL,
    "availability_method" VARCHAR(64) NOT NULL,
    "source_vendor" VARCHAR(16) NOT NULL,
    "source_api" VARCHAR(32) NOT NULL,
    "source_field" VARCHAR(16) NOT NULL,
    "evidence_status" VARCHAR(64) NOT NULL,
    "update_time" TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY ("trade_date"),
    CHECK (ts_code = 'DR007.IB' AND repo_maturity = 'DR007'),
    CHECK (dr007_pct BETWEEN 0 AND 100),
    CHECK (source_vendor = 'tushare' AND source_api = 'repo_daily' AND source_field = 'weight')
);
CREATE SCHEMA IF NOT EXISTS rawdata;
CREATE OR REPLACE VIEW rawdata."macro_dr007" AS SELECT * FROM "tushare"."macro_dr007";
COMMIT;
