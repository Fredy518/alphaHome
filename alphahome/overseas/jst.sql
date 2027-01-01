-- Installed in the same transaction as the initial edition, after local scope checks.
CREATE VIEW overseas_local.jst_versions AS
SELECT edition_id,source_version,observed_at,accepted_at,
       lead(accepted_at) OVER (ORDER BY edition_id) AS valid_until,
       raw_sha,descriptor #>> '{aux,xlsx,sha}' AS excel_sha,
       descriptor #>> '{aux,terms,sha}' AS terms_sha,
       descriptor->>'license' AS license, descriptor->>'url' AS url,
       descriptor->'citations' AS citations,descriptor->'quality' AS quality,run_id
FROM overseas_local.edition WHERE family='jst' AND product='macrohistory';

CREATE VIEW overseas_local.jst_history AS
SELECT v.edition_id,v.source_version,v.observed_at,v.accepted_at,v.valid_until,
       __JST_FIELDS__
FROM overseas_local.jst_versions v
JOIN overseas_local.member m USING(edition_id)
JOIN overseas_local.item i USING(segment_id)
WHERE m.section='country_year';

CREATE VIEW overseas_local.jst_country_year AS
SELECT * FROM overseas_local.jst_history WHERE valid_until IS NULL;

CREATE VIEW overseas_local.jst_dictionary AS
SELECT v.edition_id,v.source_version,d.ordinal,
       d.field->>'field' AS source_name,d.field->>'column' AS column_name,
       d.field->>'meaning' AS meaning,d.field->>'category' AS category,d.field->>'unit' AS unit
FROM overseas_local.jst_versions v JOIN overseas_local.section s USING(edition_id)
CROSS JOIN LATERAL jsonb_array_elements(s.properties->'dictionary') WITH ORDINALITY d(field,ordinal)
WHERE v.valid_until IS NULL AND s.section='country_year';

CREATE VIEW overseas_local.jst_crises AS
SELECT edition_id,source_version,accepted_at,iso,country,year,
       crisis_jst AS crisis_start,crisis_jst_old AS old_start,
       crisis_jst IS DISTINCT FROM crisis_jst_old AS flag_or_coverage_changed
FROM overseas_local.jst_country_year
WHERE crisis_jst=1 OR crisis_jst_old=1;

CREATE VIEW overseas_local.jst_returns AS
WITH h AS (
  SELECT *,lag(cpi) OVER w AS prior_cpi,lag(year) OVER w AS prior_year
  FROM overseas_local.jst_country_year WINDOW w AS (PARTITION BY iso ORDER BY year)
)
SELECT h.edition_id,h.source_version,h.accepted_at,h.iso,h.year,r.asset,r.nominal_return,
       CASE WHEN prior_year=year-1 THEN cpi/prior_cpi-1 END AS inflation,
       CASE WHEN prior_year=year-1 THEN (1+r.nominal_return)*prior_cpi/cpi-1 END AS real_return,
       r.interpolation_flag
FROM h CROSS JOIN LATERAL (VALUES
 ('equity',eq_tr,eq_tr_interp),
 ('government_bond',bond_tr,NULL::int),
 ('bill',bill_rate,NULL::int),
 ('housing',housing_tr,greatest(rent_ipolated,housing_capgain_ipolated))
) r(asset,nominal_return,interpolation_flag);

-- Compare only adjacent releases, never the first release against a fabricated zero.
CREATE VIEW overseas_local.jst_changes AS
WITH releases AS (
  SELECT edition_id,lag(edition_id) OVER (ORDER BY edition_id) AS previous_id
  FROM overseas_local.jst_versions
), rows AS MATERIALIZED (
  SELECT r.*,i.payload->>'iso' AS iso,(i.payload->>'year')::int AS year,i.payload
  FROM releases r JOIN overseas_local.member m USING(edition_id)
  JOIN overseas_local.item i USING(segment_id) WHERE m.section='country_year'
)
SELECT n.edition_id,n.previous_id,n.iso,n.year,x.key AS field,
       p.payload->x.key AS old_value,x.value AS new_value,
       CASE WHEN p.iso IS NULL THEN 'new_year' WHEN x.value='null'::jsonb THEN 'now_missing'
            WHEN p.payload->x.key='null'::jsonb THEN 'filled' ELSE 'revision' END AS change_type
FROM rows n LEFT JOIN rows p ON p.edition_id=n.previous_id AND p.iso=n.iso AND p.year=n.year
CROSS JOIN LATERAL jsonb_each(n.payload) x
WHERE n.previous_id IS NOT NULL AND n.payload IS DISTINCT FROM p.payload
  AND x.value IS DISTINCT FROM p.payload->x.key;
