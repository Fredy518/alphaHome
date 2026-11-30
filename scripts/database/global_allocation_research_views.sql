BEGIN;
SET LOCAL lock_timeout='5s';

CREATE OR REPLACE VIEW features.ecb_rmb_cross_rates AS
SELECT f.date, f.series_id AS currency, c.value / f.value AS cny_per_unit,
       u.value / f.value AS usd_per_unit
FROM ecb.global_fx_reference f
JOIN ecb.global_fx_reference c ON c.date=f.date AND c.series_id='CNY'
JOIN ecb.global_fx_reference u ON u.date=f.date AND u.series_id='USD'
UNION ALL
SELECT c.date,'EUR',c.value,u.value FROM ecb.global_fx_reference c
JOIN ecb.global_fx_reference u ON c.date=u.date AND u.series_id='USD' WHERE c.series_id='CNY';

CREATE OR REPLACE VIEW features.global_allocation_levels AS
SELECT date,'ETF:' || series_id AS asset_id, 'USD'::text AS currency,
       'etf_market_adjusted_close'::text AS measure, adjusted_close AS level FROM yahoo.global_etf_returns
UNION ALL SELECT date,'MSCI:' || series_id,'USD','net_dividend_total_return_index',value FROM msci.global_equity_net_return
UNION ALL SELECT date,'SP500TR','USD','total_return_index',value FROM yahoo.index_sp500_total_return
UNION ALL SELECT date,'NASDAQXNDX','USD','total_return_index',value FROM fred.index_nasdaq100_total_return
UNION ALL SELECT date,'BTC-USD','USD','crypto_spot_close',close FROM coinbase.btc_usd_daily
UNION ALL SELECT date,series_id,'USD',CASE WHEN series_id='SOFRINDEX' THEN 'overnight_compounded_rate_index' ELSE 'total_return_index' END,value FROM fred.global_economic_indicators
WHERE series_id IN ('BAMLCC0A0CMTRIV','BAMLHYH0A0HYM2TRIV','SOFRINDEX')
UNION ALL SELECT date,series_id,'USD',
    CASE series_id WHEN 'AGGG_USD_NAV_RETURN' THEN 'fund_nav_total_return' ELSE 'fund_reported_benchmark_total_return' END,value
FROM ishares.allocation_fund_benchmark WHERE series_id IN ('AGGG_USD_NAV_RETURN','BLOOMBERG_GLOBAL_AGG_USD')
UNION ALL SELECT date,series_id,'USD',CASE series_id WHEN 'SPGSCITR.SPI' THEN 'commodity_futures_collateralized_total_return'
    ELSE 'commodity_futures_excess_return' END,value FROM wind.global_asset_history WHERE series_id IN ('SPGSCITR.SPI','SPGSCIP.SPI')
UNION ALL SELECT date,series_id,'USD','commodity_spot_index',value FROM yahoo.global_reference_indices WHERE series_id='^SPGSCI'
UNION ALL SELECT date,series_id,CASE series_id WHEN 'AU9999.SGE' THEN 'CNY' ELSE 'USD' END,
    CASE series_id WHEN 'SPGSCI.SPI' THEN 'commodity_spot_index' WHEN 'CA.LME' THEN 'copper_contract_price'
    ELSE 'gold_spot_price' END,value
FROM wind.global_asset_history WHERE series_id IN ('SPGSCI.SPI','SPTAUUSDOZ.IDC','AU9999.SGE','CA.LME');

CREATE OR REPLACE VIEW features.global_allocation_rmb_returns AS
WITH pairs AS (
    SELECT date,CASE series_id WHEN 'M0067855' THEN 'CNY' ELSE 'CNH' END AS fx_basis,value AS rmb_per_usd
    FROM wind.macro_global_daily WHERE series_id IN ('M0067855','G8322317')
), matched AS (
    SELECT a.*,p.fx_basis,p.rmb_per_usd,
       CASE WHEN a.currency='USD' THEN a.level ELSE a.level/p.rmb_per_usd END AS usd_level,
       CASE WHEN a.currency='USD' THEN a.level*p.rmb_per_usd ELSE a.level END AS rmb_level
    FROM features.global_allocation_levels a JOIN pairs p USING(date)
    WHERE a.currency='USD' OR p.fx_basis='CNY'
), intervals AS (
    SELECT *, lag(date) OVER w AS previous_date, lag(level) OVER w AS prior_local,
              lag(usd_level) OVER w AS prior_usd, lag(rmb_level) OVER w AS prior_rmb,
              lag(rmb_per_usd) OVER w AS prior_fx
    FROM matched WINDOW w AS (PARTITION BY asset_id,fx_basis ORDER BY date)
)
SELECT date,previous_date,asset_id,currency,measure,fx_basis,level,rmb_per_usd,
       level/prior_local-1 AS local_return, usd_level/prior_usd-1 AS usd_return,
       rmb_per_usd/prior_fx-1 AS usd_fx_return, rmb_level/prior_rmb-1 AS rmb_return
FROM intervals;

CREATE OR REPLACE VIEW features.qdii_listing_benchmarks AS
SELECT f.ts_code,f.name,f.etf_type,f.index_code AS exchange_index_code,o.index_code AS off_exchange_index_code,
       (CASE WHEN f.ts_code='513500.SH' THEN 'SPTR500N.OTH' ELSE coalesce(f.index_code,o.index_code) END)::varchar(20) AS index_code,
       CASE WHEN f.ts_code='513500.SH' THEN '标普500净总收益指数' ELSE coalesce(f.benchmark,o.benchmark) END AS benchmark
FROM rawdata.fund_etf_basic f LEFT JOIN rawdata.fund_etf_basic o
  ON o.ts_code=split_part(f.ts_code,'.',1)||'.OF' AND o.name=f.name
WHERE f.etf_type='QDII' AND split_part(f.ts_code,'.',2) IN ('SH','SZ');
COMMENT ON VIEW features.qdii_listing_benchmarks IS '按交易所代码一产品一行。513500采用博时上交所披露的标普500 NTR，保留场内与OF主数据原标识供核对。';

CREATE OR REPLACE VIEW features.qdii_price_nav_daily AS
SELECT f.ts_code,f.name,f.index_code,f.benchmark,d.trade_date,d.close,
       published.nav_date AS last_published_nav_date,published.ann_date AS last_nav_ann_date,
       published.unit_nav AS last_published_nav,
       d.close/nullif(published.unit_nav,0)-1 AS premium_to_last_published_nav,
       v.unit_nav AS same_date_nav,v.ann_date AS same_date_nav_ann_date,
       d.close/nullif(v.unit_nav,0)-1 AS ex_post_same_date_premium,
       lim.snapshot_date,lim.purchase_status,lim.redemption_status,lim.daily_limit_amount
FROM features.qdii_listing_benchmarks f
JOIN rawdata.fund_daily d USING(ts_code)
LEFT JOIN rawdata.fund_nav v ON v.ts_code=f.ts_code AND v.nav_date=d.trade_date
LEFT JOIN LATERAL (
    SELECT n.nav_date,n.ann_date,n.unit_nav FROM rawdata.fund_nav n
    WHERE n.ts_code=f.ts_code AND n.nav_date<=d.trade_date AND n.ann_date<d.trade_date AND n.unit_nav>0
    ORDER BY n.nav_date DESC LIMIT 1
) published ON true
LEFT JOIN LATERAL (
    SELECT s.snapshot_date,s.purchase_status,s.redemption_status,s.daily_limit_amount
    FROM rawdata.fund_purchase_limit s WHERE s.fund_code=split_part(f.ts_code,'.',1)
      AND s.snapshot_date<d.trade_date ORDER BY s.snapshot_date DESC,s.row_no LIMIT 1
) lim ON true
WHERE f.etf_type='QDII';

CREATE OR REPLACE VIEW features.qdii_benchmark_tracking AS
WITH mappings(fund_index,benchmark_code,ccy) AS (VALUES
 ('NDX.NASDAQ','^NDX','USD'),('N225.JT','N225','JPY'),('SPX.OTH','SPX','USD'),('SPX.UN','SPX','USD'),
 ('GDAXI.GY','GDAXI','EUR'),('CAC40.FP','FCHI','EUR'),('FCHI.FP','FCHI','EUR'),
 ('HSTECH.HI','HKTECH','HKD'),('HSI.HI','HSI','HKD'),('DJIA.UN','DJI','USD'),('DJI.UN','DJI','USD'),
 ('IBOV.OTH','IBOVESPA','BRL'),('BOVESPA.OTH','IBOVESPA','BRL'),
 ('HSCGSI.HI','HSCGSI.HI','HKD'),('HSHCI.HI','HSHCI.HI','HKD'),('HSBIO.HI','HSBIO.HI','HKD'),
 ('HSIII.HI','HSIII.HI','HKD'),('HSCEI.HI','HSCEI.HI','HKD'),('HSHYLV.HI','HSHYLV.HI','HKD'),
 ('HSIDI.HI','HSIDI.HI','HKD'),('HSCSOE.HI','HSCSOE.HI','HKD'),
 ('931787.CSI','931787.CSI','HKD'),('931574.CSI','931574.CSI','HKD'),('930914.CSI','930914.CSI','HKD'),
 ('H30106.CSI','H30106.CSI','HKD'),('H11153.CSI','H11153.CSI','HKD'),
 ('930604.CSI','930604.CSI','CNY'),('H30533.CSI','H30533.CSI','CNY'),('930796.CSI','930796.CSI','CNY'),
 ('931456.CSI','931456.CSI','CNY'),('931127.CSI','931127.CSI','CNY'),('931790.CSI','931790.CSI','CNY'),
 ('NDXTMC.NASDAQ','NDXTMC.GI','USD'),('NBI.OTH','NBI.GI','USD'),('NBI.NASDAQ','NBI.GI','USD'),
 ('SPSIOP.OTH','SPSIOP.SPI','USD'),('SPSIBI.OTH','SPSIBI.SPI','USD'),('SPTR500N.OTH','SPTR500N.SPI','USD'),
 ('750108.MI','750108.MI','USD'),('TOPIX.OTH','TPX.GI','JPY'),('TPX.JT','TPX.GI','JPY'),
 ('SP5CSSUP.OTH','SP5CSSUP.SPI','USD'),('SPNCSCHN.OTH','SPNCSCHN.SPI','HKD')
), benchmarks AS (
 SELECT ts_code AS code,trade_date AS date,close AS level FROM rawdata.index_global
 UNION ALL SELECT series_id,date,value FROM yahoo.global_reference_indices WHERE series_id='^NDX'
 UNION ALL SELECT series_id,date,value FROM wind.global_asset_history
), fx AS (
 SELECT date,'USD'::text AS ccy,value AS cny_per_unit FROM wind.macro_global_daily WHERE series_id='M0067855'
 UNION ALL SELECT date,currency,cny_per_unit FROM features.ecb_rmb_cross_rates WHERE currency IN ('EUR','JPY','HKD','BRL')
), matched AS (
 SELECT f.ts_code,f.index_code,m.benchmark_code,m.ccy,n.nav_date,n.ann_date,n.adj_nav,b.level,
        CASE WHEN m.ccy='CNY' THEN 1 ELSE fx.cny_per_unit END AS cny_per_unit
 FROM features.qdii_listing_benchmarks f JOIN mappings m ON m.fund_index=f.index_code
 JOIN rawdata.fund_nav n ON n.ts_code=f.ts_code AND n.adj_nav>0
 JOIN benchmarks b ON b.code=m.benchmark_code AND b.date=n.nav_date AND b.level>0
 LEFT JOIN fx ON fx.ccy=m.ccy AND fx.date=n.nav_date
 WHERE f.etf_type='QDII' AND (m.ccy='CNY' OR fx.cny_per_unit IS NOT NULL)
), returns AS (
 SELECT *,lag(nav_date) OVER w AS previous_date,adj_nav/lag(adj_nav) OVER w-1 AS fund_return,
       (level*cny_per_unit)/lag(level*cny_per_unit) OVER w-1 AS benchmark_cny_return
 FROM matched WINDOW w AS (PARTITION BY ts_code,index_code ORDER BY nav_date)
)
SELECT *,fund_return-benchmark_cny_return AS return_difference FROM returns;
COMMENT ON VIEW features.qdii_benchmark_tracking IS '按当前ETF主数据映射，基金复权净值对比同估值日境外指数×观察汇率；无历史映射版本或基金专用估值汇率保证。';

CREATE OR REPLACE VIEW features.us_macro_publication_events AS
SELECT date AS vendor_event_date,time AS vendor_event_time,event,
       value AS reported_actual,fore_value AS expected,pre_value AS reported_previous,update_time AS stored_at
FROM rawdata.macro_ecocal WHERE country='美国' AND
  (event ~ '^美国(季调后非农就业人口变动|失业率\(|(未季调|季调后)?(核心)?CPI|核心PCE|PCE物价指数|核心个人消费支出|个人消费支出|.*消费者物价指数|.*居民消费价格|实际GDP|GDP平减指数)');
COMMIT;
