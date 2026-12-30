-- Existing kenfrench.us_bill_monthly_return and its consumers remain in place.
-- Single release transaction. Only new or revised vectors are appended.
CREATE TABLE kenfrench.p0_archive (
    sha256 text PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    filename text NOT NULL, source_url text NOT NULL, received_at timestamptz NOT NULL,
    content bytea NOT NULL CHECK (octet_length(content)>0)
);
CREATE TABLE kenfrench.p0_vintage (
    release_id bigint PRIMARY KEY CHECK (release_id>0),
    crsp_month text NOT NULL CHECK (crsp_month ~ '^[0-9]{6}$'),
    observed_at timestamptz NOT NULL, accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    manifest jsonb NOT NULL, quality jsonb NOT NULL,
    CHECK (jsonb_typeof(manifest)='object' AND jsonb_typeof(quality)='object')
);
CREATE TABLE kenfrench.p0_field (
    release_id bigint NOT NULL REFERENCES kenfrench.p0_vintage,
    panel_id text NOT NULL, slot smallint NOT NULL CHECK (slot>0),
    source_file text NOT NULL, code text NOT NULL, original_label text NOT NULL,
    description text, sic_ranges text[],
    PRIMARY KEY (release_id,panel_id,slot), UNIQUE (release_id,panel_id,code)
);
CREATE TABLE kenfrench.p0_panel (
    panel_id text NOT NULL, obs_date date NOT NULL, release_id bigint NOT NULL REFERENCES kenfrench.p0_vintage,
    vals numeric[] NOT NULL CHECK (array_ndims(vals)=1 AND cardinality(vals) BETWEEN 1 AND 49),
    PRIMARY KEY (panel_id,obs_date,release_id)
);
CREATE INDEX kf_recent ON kenfrench.p0_panel(panel_id,obs_date,release_id DESC);

-- Inclusive version bound. No backdating to the period being measured.
CREATE FUNCTION kenfrench.panel_at(bigint) RETURNS SETOF kenfrench.p0_panel
LANGUAGE sql STABLE STRICT AS $$
    SELECT DISTINCT ON (panel_id,obs_date) *
    FROM kenfrench.p0_panel WHERE release_id <= $1
    ORDER BY panel_id,obs_date,release_id DESC
$$;
CREATE VIEW kenfrench.p0_latest AS
    SELECT DISTINCT ON (panel_id,obs_date) *
    FROM kenfrench.p0_panel ORDER BY panel_id,obs_date,release_id DESC;

CREATE VIEW kenfrench.p0_current AS
    SELECT p.obs_date, split_part(p.panel_id,'.',1) AS family,
        split_part(p.panel_id,'.',2) AS freq, split_part(p.panel_id,'.',3) AS measure,
        f.code, p.vals[f.slot] AS value, f.release_id, p.release_id AS changed_in
    FROM kenfrench.p0_latest p JOIN kenfrench.p0_field f ON p.panel_id=f.panel_id
    WHERE f.release_id=(SELECT max(release_id) FROM kenfrench.p0_vintage);

CREATE VIEW kenfrench.industry_return_daily AS
    SELECT obs_date AS trade_date, right(family,2)::int AS n_industries,
           code AS industry, measure AS weighting, value AS return_pct, value/100 AS return_decimal,
           release_id, changed_in FROM kenfrench.p0_current
    WHERE family IN ('ind30','ind49') AND freq='D' AND measure IN ('VW','EW');
CREATE VIEW kenfrench.industry_return_monthly AS
    SELECT obs_date AS month_end, right(family,2)::int AS n_industries,
           code AS industry, measure AS weighting, value AS return_pct, value/100 AS return_decimal,
           release_id, changed_in FROM kenfrench.p0_current
    WHERE family IN ('ind30','ind49') AND freq='M' AND measure IN ('VW','EW');
CREATE VIEW kenfrench.industry_definition AS
    SELECT substring(panel_id,4,2)::int AS n_industries, code AS industry, description,
           sic_ranges, release_id FROM kenfrench.p0_field
    WHERE panel_id IN ('ind30.M.VW','ind49.M.VW')
    AND release_id=(SELECT max(release_id) FROM kenfrench.p0_vintage);
CREATE VIEW kenfrench.portfolio_characteristics AS
    SELECT obs_date AS month_end, family, code, max(value) FILTER(WHERE measure='N')::int AS n_firms,
           max(value) FILTER(WHERE measure='AVG') AS avg_firm_size, release_id
    FROM kenfrench.p0_current WHERE freq='M' AND measure IN ('N','AVG')
    GROUP BY obs_date,family,code,release_id;
CREATE VIEW kenfrench.industry_characteristics AS
    SELECT month_end, right(family,2)::int AS n_industries, code AS industry,
           n_firms, avg_firm_size, release_id FROM kenfrench.portfolio_characteristics
    WHERE family IN ('ind30','ind49');
CREATE VIEW kenfrench.factor_return_daily AS
    SELECT obs_date AS trade_date, family AS model, code AS factor, value AS return_pct,
           value/100 AS return_decimal, release_id, changed_in FROM kenfrench.p0_current
    WHERE freq='D' AND measure='F';
CREATE VIEW kenfrench.factor_return_monthly AS
    SELECT obs_date AS month_end, family AS model, code AS factor, value AS return_pct,
           value/100 AS return_decimal, release_id, changed_in FROM kenfrench.p0_current
    WHERE freq='M' AND measure='F';
CREATE VIEW kenfrench.size_return AS
    SELECT obs_date, freq, code AS portfolio, measure AS weighting, value AS return_pct,
           value/100 AS return_decimal, release_id, changed_in FROM kenfrench.p0_current
    WHERE family='size' AND measure IN ('VW','EW');
CREATE VIEW rawdata.kenfrench_industry_return_daily AS SELECT * FROM kenfrench.industry_return_daily;
CREATE VIEW rawdata.kenfrench_industry_return_monthly AS SELECT * FROM kenfrench.industry_return_monthly;
CREATE VIEW rawdata.kenfrench_industry_characteristics AS SELECT * FROM kenfrench.industry_characteristics;
CREATE VIEW rawdata.kenfrench_factor_return_daily AS SELECT * FROM kenfrench.factor_return_daily;
CREATE VIEW rawdata.kenfrench_factor_return_monthly AS SELECT * FROM kenfrench.factor_return_monthly;
CREATE VIEW rawdata.kenfrench_size_return AS SELECT * FROM kenfrench.size_return;
