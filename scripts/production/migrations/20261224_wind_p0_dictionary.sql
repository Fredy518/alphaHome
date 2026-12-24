-- Definition metadata from the verified P0 catalog. No observation data.
INSERT INTO wind.p0_definition(profile,code,field,title,unit,api) VALUES
('bond_risk','CBA00101.CS','convexity','凸性','原值','WSS'),
('bond_risk','CBA00101.CS','duration','久期','年','WSS'),
('bond_risk','CBA00601.CS','convexity','凸性','原值','WSS'),
('bond_risk','CBA00601.CS','duration','久期','年','WSS'),
('credit_curve','M1004263','M1004263','中债国开债到期收益率:1年','%','EDB'),
('credit_curve','M1004271','M1004271','中债国开债到期收益率:10年','%','EDB'),
('credit_curve','S0059771','S0059771','中债企业债到期收益率(AAA):1年','%','EDB'),
('credit_curve','S0059773','S0059773','中债企业债到期收益率(AAA):3年','%','EDB'),
('credit_curve','S0059774','S0059774','中债企业债到期收益率(AAA):5年','%','EDB'),
('credit_curve','S0059776','S0059776','中债企业债到期收益率(AAA):10年','%','EDB'),
('global_value','HSI.HI','dividendyield2','近十二个月股息率','%','WSS'),
('global_value','HSI.HI','pb_lf','市净率','倍','WSS'),
('global_value','HSI.HI','pe_ttm','滚动市盈率','倍','WSS'),
('global_value','SPX.GI','dividendyield2','近十二个月股息率','%','WSS'),
('global_value','SPX.GI','pb_lf','市净率','倍','WSS'),
('global_value','SPX.GI','pe_ttm','滚动市盈率','倍','WSS'),
('macro_month','G0002323','G0002323','美国:ISM:制造业PMI',NULL,'EDB'),
('macro_month','G0002324','G0002324','美国:ISM:服务业PMI',NULL,'EDB'),
('macro_month','M0001622','M0001622','中国:金融机构资金来源:各项存款:境内存款:政府存款:财政性存款:人民币','亿元','EDB'),
('macro_month','M6179492','M6179492','中国:社会融资规模:政府债券:当月值','亿元','EDB'),
('macro_month','M6179495','M6179495','中国:社会融资规模:政府债券:当月值:初值','亿元','EDB')
ON CONFLICT (profile,code,field) DO NOTHING;
