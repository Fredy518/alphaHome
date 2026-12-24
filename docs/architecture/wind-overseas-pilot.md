# 海外指数估值和盈利预期小样本核验

**后续已完成正式扩围。** [四只指数回补、常态更新与官方资料核验](wind-overseas-monthly.md)已复用本批 24 个估值原值。以下保留试取时的判断和计划。

2026 年 12 月 24 日核验。**纳斯达克100、恒生科技、恒生中国企业、日经225** 的 PE TTM、PB LF、近十二个月股息率在两个样本日均有数。建议先对这四只做月频连续性验证。恒生系列的 Wind 市盈率与指数公司月报有差异，保留来源与计算口径。欧洲600、三条 MSCI 以及八只的预测字段暂停批量取数。

[93 条实测明细](../../artifacts/wind_overseas_pilot_20261224/八指数实测明细.csv) · [24 个候选原值](../../artifacts/wind_overseas_pilot_20261224/Wind_WSS_24.json) · [核验摘要](../../artifacts/wind_overseas_pilot_20261224/audit.json) · [现有正式月末数据](wind-monthly-history.md)

## 两个月末的 Wind 估值

两日都是港、美、日及本轮核对的欧洲市场交易日。表内三项按 PE TTM（倍）、PB LF（倍）、近十二个月股息率（%）排列。字段依次为 `pe_ttm`、`pb_lf`、`dividendyield2`。股息率保留百分数原值。表格取四位小数，原值文件保留接口精度。

| 指数 | Wind 代码 | 2021-01-29 | 2026-11-30 |
|---|---|---:|---:|
| 纳斯达克100 | NDX.GI | 39.7890 / 8.4986 / 0.6949% | 25.6089 / 7.9351 / 0.5149% |
| 恒生科技 | HSTECH.HI | 48.4971 / 7.3597 / 0.1151% | 17.0128 / 1.8702 / 1.2549% |
| 恒生中国企业 | HSCEI.HI | 14.3718 / 1.4604 / 1.5658% | 9.1280 / 0.8691 / 3.3591% |
| 日经225 | N225.GI | 38.7839 / 2.0833 / 1.4733% | 20.1596 / 2.4800 / 1.5749% |
| STOXX 欧洲600 | SXXP.GI | 三项空白 | 三项空白 |
| MSCI ACWI | 892400.MI | 三项空白 | 三项空白 |
| MSCI World ex USA | 991000.MI | 三项空白 | 三项空白 |
| MSCI 新兴市场 | 891800.MI | 三项空白 | 三项空白 |

两个时点返回的 12 对数值都不同。只确认这两个历史截面可以查询，尚未确认中间月份无缺口或当时可见的数值与当前回溯值一致。回测需单独记录实际观察日、实际采集时间和信号可用时间。

## 空白与字段证据

- 从 [Wind 本地证券与板块映射、AlphaDB 指数表及交易日历](../../artifacts/wind_overseas_pilot_20261224/sources.json) 确定代码。后四只另查名称和 2026-11-30 收盘点位，分别为 643.92、1080.008726、3074.675559、1524.015989。欧洲600另一代码 `SXXP.DF` 同名、同收盘点位，估值三项也为空。仅能确认当日行情可取，无法区分估值空白由权限、字段适用范围还是数据覆盖造成。
- [预测字段依据](../../artifacts/wind_overseas_pilot_20261224/forecast.plan) 来自[原 Wind 目录](../../outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229/Wind实测目录.json)中沪深300在 2026-12-18 成功的 WSS 公式。八只均以 2026-11-30 测试 `estpe_fy1`、`west_netprofit_fy1`、`west_netprofit_ftm`、`west_eps_ftm`，32 条全为空，未向前追取。未发现可直接验证海外指数专用字段的公式。不据此认定 Wind 所有海外预测数据均不可取。
- 请求共 93 个不同的 WSS 单值，包括名称 4、两期估值 48、行情及备用代码对照 9、预测 32。共 24 个有效估值、10 个名称或行情对照、59 个空白、0 个接口错误。没有重试。统计按代码、日期、字段去重，Wind 账户实际扣量以终端为准。

## 指数公司同日对照

2026-11-30 恒生科技与恒生国企的 AlphaDB 收盘点位分别为 3,671.79 与 7,708.72，和月报一致。Wind 的 PE TTM 分别为 17.01 与 9.13 倍，月报 PE 分别为 24.86 与 11.41 倍。股息率分别为 1.2549% 与 3.3591%，月报为 1.25% 与 3.03%。差异原因尚未确认，不能直接拼接、套固定换算系数或认定其中一方错误。参见[恒生科技月报](https://www.hsi.com.hk/api/wsit-hsi-ddoc-ea-public-website-proxy/v1/content/gcs/download?resource=%2Fpublic-website%2Fwebapp%2Ffactsheets%2Fen-hk%2Fhstech.pdf)和[恒生中国企业月报](https://www.hsi.com.hk/api/wsit-hsi-ddoc-ea-public-website-proxy/v1/content/gcs/download?resource=%2Fpublic-website%2Fwebapp%2Ffactsheets%2Fen-hk%2Fhscei.pdf)。

另外四只可从指数公司公开资料复核 2026-11-30 的指标。下列数据单列来源，未并入 Wind 样本。页面或 PDF 会更新，须核对资料标注日期。

| 官方资料 | PE（倍） | 前瞻 PE（倍） | PB（倍） | 股息率 |
|---|---:|---:|---:|---:|
| [STOXX 欧洲600](https://stoxx.com/index/SXXP/factsheet/) | 17.9 | 14.4 | 2.4 | 2.8% |
| [MSCI ACWI](https://www.msci.com/indexes/index/892400/msci-acwi-index) | 19.52 | 14.80 | 3.56 | 1.66% |
| [MSCI World ex USA](https://www.msci.com/indexes/index/991000/msci-world-ex-usa-index) | 17.29 | 14.11 | 2.31 | 2.69% |
| [MSCI 新兴市场](https://www.msci.com/documents/10199/255599/msci-emerging-markets-index-usd-net.pdf) | 12.05 | 8.06 | 2.09 | 2.30% |

STOXX 表中取含亏损公司的 PE，剔除亏损时同期为 16.7 倍。官方 Projected 或 P/E Fwd 不能直接标为 Wind FY1 或 FTM，也不能据此倒推指数预测净利润。现阶段仅确认一个月末，公开档案的可追溯范围和历史发布时间仍需核验。

## 月末日期与后续预算

现有 `wind.monthly_history` 的 `global_value` 包含标普500和恒生指数，自 2010-01 至 2026-11 各 203 个月，每月三项。原生产任务、正式库和原目录的 917 条样本统计保持不变。八只新增指数未在 `rawdata.p0_observation` 查到重复记录。

核对 [AlphaDB 71 个月末收盘价与 SQL](../../artifacts/wind_overseas_pilot_20261224/calendar.json)，纳指100、恒生科技、恒生国企在原港美共同月末均有行情。日经225只覆盖 67 个月，其中 2021-12-31、2022-04-29、2024-12-31、2025-12-31 缺行情。东京月末与港美共同月末有 7 个月不同。建议前三只保留港美口径，日经225用东京最后交易日，行情可覆盖 71 个月。跨市场按自然月关联，保留真实观察日，待各市场数据均可见后再使用。

| 四只通过初筛的指数 | 原始单值 | 本批可复用 | 预计新增 |
|---|---:|---:|---:|
| 最近 12 个月，2025-12 至 2026-11 | 144 | 12 | 132 |
| 整段 71 个月，2021-01 至 2026-11 | 852 | 24 | 828 |
| 后续每个完整月 | 12 | 0 | 12 |

两种回补范围相互包含。假设无重复、无重试，先做最近一年后，向前补到 2021 年初再需 696 个单值。届时海外估值月度总量将由 6 增至 18。建议按 `ts_code, trade_date, field` 先核对正式库和本批原值，再生成缺项清单。空值不写零，不进入例行重试。月度覆盖和口径核验通过后再决定是否接入生产。

## 离线复核

在仓库根目录执行 `python artifacts/wind_overseas_pilot_20261224/audit.py`。脚本仅读取本批归档，核对每条请求、返回、公式、摘要、交易日和复用预算。已存在的导出文件按字节核对，不发起 Wind 请求。原始请求和结果包括 [名称](../../artifacts/wind_overseas_pilot_20261224/identify.json)、[估值](../../artifacts/wind_overseas_pilot_20261224/valuation.json)、[对照](../../artifacts/wind_overseas_pilot_20261224/control.json)、[预测](../../artifacts/wind_overseas_pilot_20261224/forecast.json)。
