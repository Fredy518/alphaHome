-- Rendered once per allowed namespace. No remote DDL.
CREATE SCHEMA __ns__;
COMMENT ON SCHEMA __ns__ IS 'alphahome:laptop-only:v1';
REVOKE ALL ON SCHEMA __ns__ FROM PUBLIC;
CREATE TABLE __ns__.asset (
  sha text PRIMARY KEY CHECK(sha ~ '^[0-9a-f]{64}$'),
  first_received timestamptz NOT NULL,
  content bytea NOT NULL CHECK(octet_length(content)>0 AND encode(sha256(content),'hex')=sha)
);
CREATE TABLE __ns__.edition (
  edition_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  family text NOT NULL, product text NOT NULL, source_version text NOT NULL,
  observed_at timestamptz NOT NULL, accepted_at timestamptz DEFAULT clock_timestamp() NOT NULL,
  run_id text NOT NULL, raw_sha text NOT NULL REFERENCES __ns__.asset,
  descriptor jsonb NOT NULL, plan_sha text NOT NULL,
  UNIQUE (family,product,run_id)
);
CREATE INDEX edition_lookup ON __ns__.edition(family,product,edition_id DESC);
CREATE TABLE __ns__.segment (
  segment_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  content_sha text NOT NULL, layout text NOT NULL CHECK(layout IN ('numeric','grid','records')),
  nrows int NOT NULL CHECK(nrows>0), first_date date, last_date date,
  nfields int NOT NULL CHECK(nfields>0), nnulls bigint NOT NULL CHECK(nnulls>=0),
  UNIQUE(content_sha,layout)
);
CREATE TABLE __ns__.section (
  edition_id bigint NOT NULL REFERENCES __ns__.edition,
  section text NOT NULL, frequency text NOT NULL, measure text NOT NULL,
  labels text[] NOT NULL, properties jsonb NOT NULL,
  PRIMARY KEY(edition_id,section)
);
CREATE TABLE __ns__.member (
  edition_id bigint NOT NULL, section text NOT NULL, ordinal int NOT NULL,
  segment_id bigint NOT NULL REFERENCES __ns__.segment,
  PRIMARY KEY(edition_id,section,ordinal),
  FOREIGN KEY(edition_id,section) REFERENCES __ns__.section
);
CREATE TABLE __ns__.point (
  segment_id bigint NOT NULL DEFAULT current_setting('alphahome.segment')::bigint REFERENCES __ns__.segment,
  period_end date NOT NULL, vals double precision[] NOT NULL CHECK(array_ndims(vals)=1 AND cardinality(vals)>0),
  PRIMARY KEY(segment_id,period_end)
);
CREATE TABLE __ns__.item (
  segment_id bigint NOT NULL DEFAULT current_setting('alphahome.segment')::bigint REFERENCES __ns__.segment,
  seq bigint GENERATED ALWAYS AS IDENTITY, payload jsonb NOT NULL CHECK(jsonb_typeof(payload)='object'),
  PRIMARY KEY(segment_id,seq)
);
CREATE TABLE __ns__.spec (
  segment_id bigint NOT NULL DEFAULT current_setting('alphahome.segment')::bigint REFERENCES __ns__.segment,
  portfolio_id int NOT NULL, codes smallint[] NOT NULL CHECK(cardinality(codes)=19),
  PRIMARY KEY(segment_id,portfolio_id)
);

CREATE VIEW __ns__.latest AS
SELECT DISTINCT ON (family,product) * FROM __ns__.edition
ORDER BY family,product,edition_id DESC;

CREATE VIEW __ns__.inventory AS
SELECT e.family,e.product,e.source_version,e.edition_id,e.observed_at,e.accepted_at,e.raw_sha,
 s.section,s.frequency,s.measure,min(t.first_date) AS first_date,max(t.last_date) AS last_date,
 sum(t.nrows)::bigint AS rows,max(t.nfields) AS fields,sum(t.nnulls)::bigint AS nulls
FROM __ns__.latest e JOIN __ns__.section s USING(edition_id) JOIN __ns__.member m USING(edition_id,section)
JOIN __ns__.segment t USING(segment_id)
GROUP BY e.family,e.product,e.source_version,e.edition_id,e.observed_at,e.accepted_at,e.raw_sha,
 s.section,s.frequency,s.measure;

CREATE VIEW __ns__.panels AS
SELECT e.family,e.product,e.edition_id,e.source_version,e.observed_at,s.section,s.frequency,s.measure,
       s.labels,t.period_end,t.vals
FROM __ns__.latest e JOIN __ns__.section s USING(edition_id) JOIN __ns__.member m USING(edition_id,section)
JOIN __ns__.point t USING(segment_id);

CREATE VIEW __ns__.series AS
SELECT p.family,p.product,p.source_version,p.edition_id,p.observed_at,p.section,p.frequency,p.measure,
 p.period_end,k.slot,p.labels[k.slot] AS code,p.vals[k.slot] AS source_value,
 CASE WHEN p.measure IN ('factor_pct','vw_pct','ew_pct') THEN p.vals[k.slot]/100
 WHEN p.measure='decimal' THEN p.vals[k.slot] END AS return_decimal
FROM __ns__.panels p CROSS JOIN LATERAL generate_subscripts(p.vals,1) AS k(slot);

CREATE VIEW __ns__.records AS
SELECT e.family,e.product,e.edition_id,e.source_version,e.observed_at,i.payload
FROM __ns__.latest e JOIN __ns__.member m USING(edition_id)
JOIN __ns__.item i USING(segment_id);

REVOKE ALL ON ALL TABLES IN SCHEMA __ns__ FROM PUBLIC;
