-- Frozen research cohort, inclusive start and end. No change to raw prices.
CREATE TABLE features.early_price_regimes_v1 AS
WITH evidence AS (
 SELECT d.ts_code,d.trade_date,
 CASE WHEN d.close BETWEEN 95*t.tiny_close AND 105*t.tiny_close THEN 100
      WHEN d.close BETWEEN 9.5*t.tiny_close AND 10.5*t.tiny_close THEN 10 END AS divisor
 FROM rawdata.stock_daily d JOIN features.tinysoft_daily_scope_input t USING(ts_code,trade_date)
 WHERE trade_date BETWEEN '19910101' AND '19941231' AND right(ts_code,3)='.SH'
)
SELECT ts_code,divisor,min(trade_date) AS since,max(trade_date) AS until_inclusive,count(*) AS anchors
FROM evidence WHERE divisor IS NOT NULL GROUP BY 1,2;
ALTER TABLE features.early_price_regimes_v1 ADD PRIMARY KEY(ts_code,divisor);

CREATE OR REPLACE VIEW features.early_price_chain AS
WITH bars AS (
 SELECT d.ts_code,d.trade_date,d.open,d.high,d.low,d.close,d.pre_close,d.pct_chg,
 a.adj_factor,t.tiny_close,coalesce(r.divisor,1) AS k
 FROM rawdata.stock_daily d
 LEFT JOIN features.early_price_regimes_v1 r ON r.ts_code=d.ts_code
 AND d.trade_date BETWEEN r.since AND r.until_inclusive
 LEFT JOIN rawdata.stock_adjfactor a ON (d.ts_code,d.trade_date)=(a.ts_code,a.trade_date)
 LEFT JOIN features.tinysoft_daily_scope_input t ON (d.ts_code,d.trade_date)=(t.ts_code,t.trade_date)
 WHERE d.trade_date BETWEEN '19910101' AND '19941231'
 AND d.ts_code IN (SELECT ts_code FROM features.early_price_regimes_v1)
), validated AS (
 SELECT *,coalesce(low>0 AND open BETWEEN low AND high AND close BETWEEN low AND high
 AND adj_factor>0 AND CASE WHEN k=1 THEN close BETWEEN tiny_close*.99 AND tiny_close*1.01
 ELSE abs(close/k-tiny_close)<=.02 END,false) AS anchor
 FROM bars
), neighbors AS (
 SELECT *,lag(k) OVER w AS prev_k,lag(anchor) OVER w AS prev_ok,lead(anchor) OVER w AS next_ok,
 lead(k) OVER w AS next_k,lag(close) OVER w AS prev_close,lag(adj_factor) OVER w AS prev_factor,
 lead(pre_close) OVER w AS next_ref,lead(adj_factor) OVER w AS next_factor,
 lag(trade_date) OVER w AS prev_date
 FROM validated WINDOW w AS (PARTITION BY ts_code ORDER BY trade_date)
), checked AS (
 SELECT *,CASE WHEN anchor THEN 'observed'
 WHEN tiny_close IS NULL AND trade_date='19920527' AND ts_code IN ('600604.SH','600606.SH','600608.SH')
 AND prev_ok AND next_ok AND k=10 AND prev_k=k AND next_k=k
 AND low>0 AND open BETWEEN low AND high AND close BETWEEN low AND high
 AND adj_factor>0 AND prev_factor=adj_factor AND adj_factor=next_factor
 AND pre_close=prev_close AND next_ref=close THEN 'bridged' ELSE 'review' END AS price_status
 FROM neighbors
), links AS (
 SELECT *,lag(price_status) OVER (PARTITION BY ts_code ORDER BY trade_date) AS prev_status,
 close*adj_factor/nullif(prev_close*prev_factor,0)-1 AS factor_return
 FROM checked
), classified AS (
 SELECT *,CASE WHEN price_status='review' OR prev_status='review' THEN 'price_review'
 WHEN prev_date IS NULL THEN 'first'
 WHEN k<>prev_k AND (prev_k<>10*k OR abs(adj_factor*k/(prev_factor*prev_k)-1)>.00002 OR abs(pre_close/k-prev_close/prev_k)>.005) THEN 'link_review'
 WHEN pre_close IS NULL OR pre_close<=0 OR pct_chg IS NULL
 OR abs(prev_close*prev_factor/adj_factor-pre_close)>.01
 OR abs(factor_return*100-pct_chg)>.03 THEN 'link_review'
 ELSE 'ok' END AS link_status
 FROM links
)
SELECT ts_code,trade_date,prev_date,k AS divisor,prev_k AS prev_divisor,price_status,link_status,
 CASE WHEN price_status<>'review' THEN open/k END AS unit_open,
 CASE WHEN price_status<>'review' THEN high/k END AS unit_high,
 CASE WHEN price_status<>'review' THEN low/k END AS unit_low,
 CASE WHEN price_status<>'review' THEN close/k END AS unit_close,
 CASE WHEN price_status<>'review' THEN pre_close/k END AS unit_pre_close,
 CASE WHEN price_status<>'review' THEN adj_factor*k END AS unit_adj_factor,
 CASE WHEN link_status='ok' THEN factor_return END AS research_return,
 sum((link_status<>'ok')::int) OVER (PARTITION BY ts_code ORDER BY trade_date) AS segment_id,
 close AS raw_close,pre_close AS raw_pre_close,adj_factor AS raw_factor,pct_chg,tiny_close
FROM classified;
COMMENT ON VIEW features.early_price_chain IS 'Retrospective 1991-94 SH cohort. Decimal research_return only within segment_id. No PIT or execution use.';
