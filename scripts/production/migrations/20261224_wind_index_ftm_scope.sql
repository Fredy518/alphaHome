-- Apply atomically after the initial two-index migration. No table or view rebuild.
CREATE TABLE wind.index_ftm_universe(
  ts_code varchar(16) PRIMARY KEY, name text NOT NULL,
  category text NOT NULL CHECK(category IN ('broad','sw_l1'))
);
INSERT INTO wind.index_ftm_universe VALUES
 ('000001.SH','上证指数','broad'),
 ('000016.SH','上证50','broad'),
 ('000300.SH','沪深300','broad'),
 ('000510.SH','中证A500','broad'),
 ('000688.SH','科创50','broad'),
 ('000852.SH','中证1000','broad'),
 ('000903.SH','中证A100','broad'),
 ('000905.SH','中证500','broad'),
 ('000906.SH','中证800','broad'),
 ('000985.CSI','中证全指','broad'),
 ('399001.SZ','深证成指','broad'),
 ('399006.SZ','创业板指','broad'),
 ('399303.SZ','国证2000','broad'),
 ('801010.SI','农林牧渔','sw_l1'),
 ('801030.SI','基础化工','sw_l1'),
 ('801040.SI','钢铁','sw_l1'),
 ('801050.SI','有色金属','sw_l1'),
 ('801080.SI','电子','sw_l1'),
 ('801110.SI','家用电器','sw_l1'),
 ('801120.SI','食品饮料','sw_l1'),
 ('801130.SI','纺织服饰','sw_l1'),
 ('801140.SI','轻工制造','sw_l1'),
 ('801150.SI','医药生物','sw_l1'),
 ('801160.SI','公用事业','sw_l1'),
 ('801170.SI','交通运输','sw_l1'),
 ('801180.SI','房地产','sw_l1'),
 ('801200.SI','商贸零售','sw_l1'),
 ('801210.SI','社会服务','sw_l1'),
 ('801230.SI','综合','sw_l1'),
 ('801710.SI','建筑材料','sw_l1'),
 ('801720.SI','建筑装饰','sw_l1'),
 ('801730.SI','电力设备','sw_l1'),
 ('801740.SI','国防军工','sw_l1'),
 ('801750.SI','计算机','sw_l1'),
 ('801760.SI','传媒','sw_l1'),
 ('801770.SI','通信','sw_l1'),
 ('801780.SI','银行','sw_l1'),
 ('801790.SI','非银金融','sw_l1'),
 ('801880.SI','汽车','sw_l1'),
 ('801890.SI','机械设备','sw_l1'),
 ('801950.SI','煤炭','sw_l1'),
 ('801960.SI','石油石化','sw_l1'),
 ('801970.SI','环保','sw_l1'),
 ('801980.SI','美容护理','sw_l1'),
 ('899050.BJ','北证50','broad'),
 ('930050.CSI','中证A50','broad'),
 ('932000.CSI','中证2000','broad');

ALTER TABLE wind.index_ftm_monthly
 DROP CONSTRAINT index_ftm_monthly_ts_code_check,
 DROP CONSTRAINT index_ftm_monthly_estpe_fy1_check,
 DROP CONSTRAINT index_ftm_monthly_west_netprofit_fy1_check,
 DROP CONSTRAINT index_ftm_monthly_west_netprofit_ftm_check,
 ALTER COLUMN ftm_pe DROP NOT NULL,
 ADD CONSTRAINT ftm_universe_fk FOREIGN KEY (ts_code) REFERENCES wind.index_ftm_universe,
 ADD CONSTRAINT ftm_raw_valid CHECK (
   abs(estpe_fy1) < 'Infinity'::float8 AND estpe_fy1 NOT IN (0,-999999)
   AND abs(west_netprofit_fy1) < 'Infinity'::float8 AND west_netprofit_fy1 NOT IN (0,-999999)
   AND abs(west_netprofit_ftm) < 'Infinity'::float8 AND west_netprofit_ftm NOT IN (0,-999999)
   AND (estpe_fy1>0)=(west_netprofit_fy1>0)
 ),
 ADD CONSTRAINT ftm_derived_valid CHECK (
   CASE WHEN west_netprofit_fy1>0 AND west_netprofit_ftm>0
   THEN ftm_pe IS NOT NULL AND ftm_pe < 'Infinity'::float8 AND
        abs(ftm_pe-estpe_fy1*west_netprofit_fy1/west_netprofit_ftm)<=ftm_pe*1e-10
   ELSE ftm_pe IS NULL END
 );
COMMENT ON COLUMN wind.index_ftm_monthly.ftm_pe IS '本地推算。FY1或FTM亏损时留空，三项Wind原值保留负数。';

ALTER TABLE wind.index_ftm_monthly_request ADD COLUMN requested_codes text[];
UPDATE wind.index_ftm_monthly_request SET requested_codes=ARRAY['000300.SH','801120.SI'];
ALTER TABLE wind.index_ftm_monthly_request ALTER COLUMN requested_codes SET NOT NULL,
 ADD CONSTRAINT ftm_request_size CHECK(cardinality(requested_codes) BETWEEN 1 AND 47);
CREATE VIEW wind.index_ftm_coverage AS
WITH dates AS (
 SELECT trade_date FROM wind.index_ftm_monthly
 UNION SELECT trade_date FROM wind.index_ftm_monthly_request
), expected AS (
 SELECT d.trade_date,u.ts_code FROM dates d CROSS JOIN wind.index_ftm_universe u
 WHERE d.trade_date >= DATE '2025-12-01' OR u.ts_code IN ('000300.SH','801120.SI')
)
SELECT e.trade_date,count(*) AS expected_indices,count(o.ts_code) AS actual_indices,
 count(o.ftm_pe) AS positive_pe,
 count(*) = count(o.ts_code) AS complete,
 array_agg(e.ts_code ORDER BY e.ts_code) FILTER (WHERE o.ts_code IS NULL) AS missing_codes,
 max(r.requested_at) AS requested_at, max(cardinality(r.requested_codes))*3 AS scheduled_values
FROM expected e LEFT JOIN wind.index_ftm_monthly o USING(trade_date,ts_code)
LEFT JOIN wind.index_ftm_monthly_request r USING(trade_date)
GROUP BY e.trade_date;
COMMENT ON VIEW wind.index_ftm_coverage IS '三项原值齐备即完整。历史2025-12起47只，之前2只。常态任务请求量按单值估算。';
