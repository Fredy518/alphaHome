BEGIN;
SET LOCAL lock_timeout='5s';

CREATE VIEW features.global_index_currency_returns AS
WITH market(code, currency) AS (VALUES
 ('AS51','AUD'),('CKLSE','MYR'),('CSX5P','EUR'),('DJI','USD'),('FCHI','EUR'),('FTSE','GBP'),
 ('GDAXI','EUR'),('HKAH','HKD'),('HKTECH','HKD'),('HSI','HKD'),('IBOVESPA','BRL'),('IXIC','USD'),
 ('KS11','KRW'),('N225','JPY'),('RTS','USD'),('RUT','USD'),('SENSEX','INR'),('SPTSX','CAD'),
 ('SPX','USD'),('TWII','TWD'),('XIN9','CNY')
), fx AS (
 SELECT date,currency,cny_per_unit,usd_per_unit,'ECB reference' AS fixing FROM features.ecb_rmb_cross_rates
 UNION ALL SELECT f.date,'TWD', e.cny_per_unit/f.value,1/f.value,'Fed H.10 USD/TWD and ECB reference'
 FROM fred.global_economic_indicators f JOIN features.ecb_rmb_cross_rates e ON e.date=f.date AND e.currency='USD'
 WHERE f.series_id='DEXTAUS' AND f.value>0
), observations AS (
 SELECT i.ts_code,i.name,i.trade_date,m.currency,i.close,fx.fixing,fx.cny_per_unit,fx.usd_per_unit,
        i.close*fx.usd_per_unit AS usd_level,i.close*fx.cny_per_unit AS rmb_level
 FROM rawdata.index_global i JOIN market m ON m.code=i.ts_code JOIN fx ON fx.date=i.trade_date AND fx.currency=m.currency
 WHERE i.close>0
)
SELECT *,lag(trade_date) OVER w AS previous_date,close/lag(close) OVER w-1 AS local_return,
       usd_level/lag(usd_level) OVER w-1 AS usd_return,rmb_level/lag(rmb_level) OVER w-1 AS rmb_return
FROM observations WINDOW w AS (PARTITION BY ts_code ORDER BY trade_date);
COMMENT ON VIEW features.global_index_currency_returns IS '同一对观测日，按指数自身公布口径及参考汇率折算。欧洲央行当日参考价可能晚于亚洲收盘。';
CREATE VIEW features.global_us_bill_monthly_rmb AS
WITH pairs AS (
 SELECT b.date,b.value/100 AS usd_return,w.series_id AS fx_id,w.date AS fx_date,w.value AS rmb_per_usd
 FROM kenfrench.us_bill_monthly_return b
 CROSS JOIN (VALUES('M0067855'),('G8322317')) ids(code)
 JOIN LATERAL (SELECT series_id,date,value FROM wind.macro_global_daily x WHERE x.series_id=ids.code
    AND x.date BETWEEN b.date-10 AND b.date ORDER BY date DESC LIMIT 1) w ON true
), returns AS (
 SELECT *,lag(date) OVER win AS prior_month,lag(fx_date) OVER win AS prior_fx_date,lag(rmb_per_usd) OVER win AS prior_fx
 FROM pairs WINDOW win AS (PARTITION BY fx_id ORDER BY date)
)
SELECT date,usd_return,CASE fx_id WHEN 'M0067855' THEN 'CNY' ELSE 'CNH' END AS fx_basis,fx_date,prior_fx_date,
       rmb_per_usd,(1+usd_return)*rmb_per_usd/prior_fx-1 AS rmb_return FROM returns
WHERE prior_month=(date_trunc('month',date)-interval '1 day')::date;
COMMIT;
