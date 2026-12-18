-- Historical research only. Values in yuan and shares. No return or adjustment factors.
CREATE TEMP TABLE flagged ON COMMIT DROP AS
WITH src AS (
 SELECT d.ts_code,d.trade_date,d.open,d.high,d.low,d.close,d.volume*100 AS shares,
 d.amount*1000 AS yuan,t.tiny_close,t.tiny_shares::numeric AS tiny_shares,t.tiny_yuan
 FROM rawdata.stock_daily d JOIN features.tinysoft_daily_scope_input t USING(ts_code,trade_date)
 WHERE trade_date BETWEEN '19910101' AND '20101231' AND right(ts_code,2) IN ('SH','SZ')
)
SELECT * FROM src WHERE close>=4*tiny_close OR tiny_close>=4*close
 OR shares>=4*tiny_shares OR tiny_shares>=4*shares OR yuan>=4*tiny_yuan OR tiny_yuan>=4*yuan;

CREATE TEMP TABLE candidates ON COMMIT DROP AS
WITH valid AS (
 SELECT *, yuan BETWEEN (low-.01)*shares AND (high+.01)*shares AS ts_ok,
 tiny_yuan BETWEEN (low-.01)*tiny_shares AND (high+.01)*tiny_shares AS tiny_ok
 FROM flagged WHERE low>0 AND open BETWEEN low AND high AND close BETWEEN low AND high
 AND shares>0 AND yuan>0 AND tiny_shares>0 AND tiny_yuan>0
), trial AS (
 SELECT v.*,r.*,open*p AS adj_open,high*p AS adj_high,low*p AS adj_low,
 close*p AS adj_close,shares*s AS adj_shares,yuan*y AS adj_yuan,tiny_shares*q AS adj_tiny_shares
 FROM valid v CROSS JOIN (VALUES
 ('amount_div5',1,1,.2,1),('amount_mul5',1,1,5,1),
 ('shares_mul5',1,5,1,1),('shares_div5',1,.2,1,1),
 ('amount_div10',1,1,.1,1),('amount_mul10',1,1,10,1),
 ('shares_mul10',1,10,1,1),('shares_div10',1,.1,1,1),
 ('amount_div100',1,1,.01,1),('amount_mul100',1,1,100,1),
 ('shares_mul100',1,100,1,1),('shares_div100',1,.01,1,1),
 ('price_div10',.1,1,1,1),('price_div100',.01,1,1,1),
 ('tiny_shares_mul100',1,1,1,100)
 ) r(rule,p,s,y,q)
 WHERE CASE WHEN p<>1 THEN right(ts_code,2)='SH' AND NOT ts_ok AND NOT tiny_ok
 WHEN q<>1 THEN ts_code='000508.SZ' AND ts_ok AND NOT tiny_ok AND close=tiny_close
 ELSE NOT ts_ok AND tiny_ok AND close=tiny_close END
)
SELECT * FROM trial WHERE abs(adj_close-tiny_close)<=.005
 AND abs(adj_shares-adj_tiny_shares)<=.01*CASE WHEN q=1 THEN tiny_shares ELSE shares END
 AND abs(adj_yuan-tiny_yuan)<=.01*CASE WHEN q=1 THEN tiny_yuan ELSE yuan END
 AND adj_yuan BETWEEN (adj_low-.01)*adj_shares AND (adj_high+.01)*adj_shares
 AND tiny_yuan BETWEEN (adj_low-.01)*adj_tiny_shares AND (adj_high+.01)*adj_tiny_shares;
CREATE UNIQUE INDEX ON candidates(ts_code,trade_date);

CREATE TEMP TABLE decisions ON COMMIT DROP AS
WITH ranked AS (
 SELECT *, count(*) OVER(PARTITION BY ts_code,rule) AS support_days
 FROM candidates
)
SELECT f.*,r.rule,r.support_days,r.p,r.s,r.y,r.q,
 CASE WHEN r.support_days>=20 OR
 (r.rule='shares_div10' AND f.trade_date='20000214' AND right(f.ts_code,2)='SH')
 THEN 'normalized' ELSE 'review' END AS decision
FROM flagged f LEFT JOIN ranked r USING(ts_code,trade_date);

-- deploy
CREATE TABLE features.early_unit_evidence_v1 AS TABLE decisions;
ALTER TABLE features.early_unit_evidence_v1 ADD PRIMARY KEY(ts_code,trade_date);
CREATE VIEW features.early_daily_units AS
WITH checked AS (
 SELECT e.*,CASE WHEN
 (d.open,d.high,d.low,d.close,d.volume*100,d.amount*1000,t.tiny_close,t.tiny_shares,t.tiny_yuan)
 IS DISTINCT FROM (e.open,e.high,e.low,e.close,e.shares,e.yuan,e.tiny_close,e.tiny_shares,e.tiny_yuan)
 OR d.ts_code IS NULL OR t.ts_code IS NULL THEN 'stale' ELSE e.decision END AS unit_status
 FROM features.early_unit_evidence_v1 e
 LEFT JOIN rawdata.stock_daily d USING(ts_code,trade_date)
 LEFT JOIN features.tinysoft_daily_scope_input t USING(ts_code,trade_date)
)
SELECT ts_code,trade_date,rule,support_days,unit_status,
 CASE WHEN unit_status='normalized' THEN open*p END AS research_open,
 CASE WHEN unit_status='normalized' THEN high*p END AS research_high,
 CASE WHEN unit_status='normalized' THEN low*p END AS research_low,
 CASE WHEN unit_status='normalized' THEN close*p END AS research_close,
 CASE WHEN unit_status='normalized' THEN shares*s END AS research_shares,
 CASE WHEN unit_status='normalized' THEN yuan*y END AS research_yuan,
 CASE WHEN unit_status='normalized' THEN tiny_shares*q END AS research_tiny_shares
FROM checked;
COMMENT ON VIEW features.early_daily_units IS
'Retrospective unit diagnostics, flagged rows only. Never splice into returns or PIT inputs. Shares and yuan.';
