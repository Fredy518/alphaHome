CREATE VIEW overseas_local.factor_return AS
SELECT product, code, frequency, period_end, source_version, return_decimal, edition_id,observed_at
FROM overseas_local.series WHERE family IN ('q5','french') AND measure='factor_pct';

CREATE VIEW overseas_local.fred_vintages AS
SELECT CASE WHEN frequency='M' THEN 'FRED-MD' ELSE 'FRED-QD' END AS dataset,
       section AS vintage,period_end,labels,vals,edition_id,observed_at
FROM overseas_local.panels WHERE family='fred';

CREATE VIEW overseas_local.macro_latest AS
WITH selected AS (
 SELECT DISTINCT ON (frequency) frequency,section,edition_id
 FROM overseas_local.inventory WHERE family='fred' ORDER BY frequency,section DESC,edition_id DESC
)
SELECT v.dataset,v.vintage,v.period_end,v.labels[j] AS series_id,v.vals[j] AS value,
       v.edition_id,v.observed_at
FROM overseas_local.fred_vintages v
JOIN selected s ON v.edition_id=s.edition_id AND v.vintage=s.section
CROSS JOIN LATERAL generate_subscripts(v.vals,1) j;

CREATE VIEW overseas_local.index_holdings AS
SELECT product AS basket,observed_at,edition_id,payload->>'symbol' AS symbol,
       payload->>'name' AS issuer,payload->>'location' AS location,payload->>'exchange' AS exchange,
       payload->>'currency' AS currency
FROM overseas_local.records WHERE family='members';

CREATE VIEW overseas_local.capital_cost AS
SELECT product AS region,(payload->>'year')::int AS year,payload->>'industry' AS industry,
       (payload->>'number_of_firms')::int AS firms,(payload->>'wacc')::float8 AS wacc,
       (payload->>'wacc_local')::float8 AS wacc_local,payload,observed_at,edition_id
FROM overseas_local.records WHERE family='capital';

CREATE VIEW overseas_local.portfolio_grid AS
SELECT g.portfolio_id,
       s.properties->'encoding'->'sorting_variable'->>(g.codes[1]::int) AS sorting_variable,
       g.codes,s.labels[2:20] AS code_labels,s.properties->'encoding' AS dictionary,
       e.edition_id,e.source_version
FROM overseas_local.latest e JOIN overseas_local.section s USING(edition_id)
JOIN overseas_local.member m USING(edition_id,section)
JOIN overseas_local.spec g USING(segment_id)
WHERE e.family='library' AND e.product='grid';

CREATE VIEW overseas_local.portfolio_returns_costs AS
WITH r AS (
 SELECT product,(payload->>'id')::int AS id,(payload->>'date')::date AS period_label,payload,
        observed_at,edition_id FROM overseas_local.records
 WHERE family='library' AND product IN ('returns','costs')
)
SELECT r.id, r.period_label, (r.payload->>'ret')::float8 AS ret,
       r.payload->>'sorting_variable' AS sorting_variable,
       (c.payload->>'turnover')::float8 AS turnover, (c.payload->>'microcap_share')::float8 AS microcap_share,
       c.payload AS details, greatest(r.observed_at,c.observed_at) AS observed_at,
       r.edition_id AS returns_edition, c.edition_id AS costs_edition
FROM r JOIN r c USING(id,period_label) WHERE r.product='returns' AND c.product='costs';

CREATE VIEW jkp_personal.industry_monthly AS
SELECT product, payload->>'location' AS region, (payload->>'date')::date AS period_label,
       CASE WHEN payload?'gics' THEN 'gics' ELSE 'ff49' END AS classification,
       coalesce(payload->>'gics',payload->>'ff49') AS industry,
       payload->>'weighting' AS weighting, (payload->>'ret')::float8 AS ret,
       (payload->>'n')::int AS firms,observed_at,edition_id
FROM jkp_personal.records WHERE family='jkp' AND (left(product,5)='gics_' OR product='ff49_usa');

CREATE VIEW jkp_personal.factor_monthly AS
SELECT product,payload->>'location' AS region, (payload->>'date')::date AS period_label,
       payload->>'name' AS factor,payload->>'weighting' AS weighting,
       (payload->>'ret')::float8 AS ret,observed_at,edition_id
FROM jkp_personal.records WHERE family='jkp' AND left(product,8)='factors_';

COMMENT ON VIEW jkp_personal.industry_monthly IS 'JKP CC BY-NC 4.0. Personal noncommercial research only. https://jkpfactors.com/data';
REVOKE ALL ON ALL TABLES IN SCHEMA jkp_personal FROM PUBLIC;
