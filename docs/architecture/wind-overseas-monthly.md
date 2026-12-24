# 海外指数月度估值与指数公司口径核对

**[2010 年扩充后的最新覆盖](wind-history-2010.md)** 合计 3,230 个单值。六只指数从 2020-07 起每月 18 项。下文保留首轮扩围记录和指数公司对照。

2026 年 12 月 24 日已在 AlphaDB 主库提交并回读。正式月末视图 `wind.monthly_history` 的 `global_value` 分组共 2,070 个单值。标普500和恒生指数从 2010 年 1 月起每月三项。自 2021 年 1 月起再加入四只指数，六只均已补至 2026 年 11 月。2026 年 12 月尚未结束。

[852 条正式记录](../../artifacts/wind_overseas_history_20261224/四指数入库核验.csv) · [入库核验](../../artifacts/wind_overseas_history_20261224/verify.json) · [任务核验](../../artifacts/wind_overseas_history_20261224/schedule.json) · [恒生同日对照](../../artifacts/wind_overseas_history_20261224/恒生系列同日对照.csv) · [指数公司估值样本](../../artifacts/wind_overseas_history_20261224/指数公司估值样本.csv)

## 供研究项目复用

```sql
SELECT month_end, obs_date, code, field, value, unit, observed_at, source
FROM wind.monthly_history
WHERE profile = 'global_value' AND month_end >= DATE '2021-01-01'
ORDER BY month_end, code, field;
```

返回 71 个月 × 6 只 × 3 项，共 1,278 条。跨市场按自然月末 `month_end` 对齐，实际报价日用 `obs_date`。仅有历史查询回执，不能证明这些数值在当日可见且从未经修订。回测时另设信号可用时间，避免用未收盘市场的数值交易。

| 新增指数 | 代码 | 原表采集组 | 月末选择 | 每项月数 | 入库单值 |
|---|---|---|---|---:|---:|
| 纳斯达克100 | NDX.GI | global_value_ext | 港美共同交易日 | 71 | 213 |
| 恒生科技 | HSTECH.HI | global_value_ext | 港美共同交易日 | 71 | 213 |
| 恒生中国企业 | HSCEI.HI | global_value_ext | 港美共同交易日 | 71 | 213 |
| 日经225 | N225.GI | global_value_jp | 东京交易日 | 71 | 213 |

- 原表 `rawdata.p0_observation` 采用上表的分组保存，原两只继续使用 `global_value`。合并六只请使用月末视图。每只取 `pe_ttm`、`pb_lf`（倍）和 `dividendyield2`（百分数，3.36 表示 3.36%）。所有值来自 Wind WSS。
- 先复用[试取原值](wind-overseas-pilot.md)的 2021-01-29、2026-11-30 两期 24 条，按 2026 年至 2021 年依次提交 120、144、144、144、144、132 个单值。六批共 828 个唯一组合，未重试，没有空值或错误。实际扣量以 Wind 账户为准。
- 核对 [计划](../../artifacts/wind_overseas_history_20261224/plan.json)、每批提交标记和回执、公式、单位、时间戳及每月当地行情。东京与港美月末有 7 个月不同，若沿用港美月末，日经225有 4 个月缺行情。日经225的 PB 在 2023 年 11、12 月均为 1.80 倍，2025 年 11、12 月均为 2.35 倍，另外两项有变动。2022 年 8 月和 11 月的日经225 PE 分别环比约 +48% 和 −44%，已保留回执原值，原因未核实，使用变化率前宜单独复核。
- [迁移](../../scripts/production/migrations/20261224_wind_global_valuation.sql)与种子同一事务执行。先完整试写并回滚，核对计划和原有数据摘要后提交。新连接逐项比对原表和视图，旧月末序列、旧原表、旧字典和请求记录摘要均保持不变。新增分组共 142 个完整月度截面。核验材料包括[变更前定义](../../artifacts/wind_overseas_history_20261224/baseline.json)、[预演](../../artifacts/wind_overseas_history_20261224/preview.json)、[提交](../../artifacts/wind_overseas_history_20261224/commit.json)及[检查脚本](../../artifacts/wind_overseas_history_20261224/publish.py)。

## 常态更新

[wind_p0_observation](../../alphahome/fetchers/tasks/macro/wind_p0_observation.py) 随 AlphaHome 日常计划的智能增量执行，交易日和非交易日的计划都已核对。首次检查 2026 年 12 月的时点为 2027 年 1 月。只读历史复核已覆盖 71 个自然月，未提前触发新月份的实盘请求。[116 项 Wind 测试](../../artifacts/wind_overseas_history_20261224/wind_tests.log)通过。

新组每月最多 9 + 3 个单值，加原有两只的 6 个，海外合计 18 个。连同原债券 4 个，整个 P0 任务每月最多 22 个。各组独立等待交易日历和收盘价就绪，日经225休市不阻塞港美。先检查正式表、请求占位和缓存，部分入库或已提交且无可用缓存时停止自动重取。失败组需按回执复核，不能直接重跑历史采集脚本。

## 同日核对恒生系列

2026-11-30，AlphaDB 三只指数收盘点位均与[恒生科技官方月报](https://www.hsi.com.hk/api/wsit-hsi-ddoc-ea-public-website-proxy/v1/content/gcs/download?resource=%2Fpublic-website%2Fwebapp%2Ffactsheets%2Fen-hk%2Fhstech.pdf)一致。相对差按 Wind PE ÷ 官方 PE − 1 计算。

| 指数 | 收盘点位 | Wind PE TTM | 官方 PE | 相对差 | Wind 近12月股息率 | 官方股息率 |
|---|---:|---:|---:|---:|---:|---:|
| 恒生指数 | 22,902.43 | 10.2369 | 12.82 | −20.15% | 3.6312% | 3.19% |
| 恒生科技 | 3,671.79 | 17.0128 | 24.86 | −31.57% | 1.2549% | 1.25% |
| 恒生中国企业 | 7,708.72 | 9.1280 | 11.41 | −20.00% | 3.3591% | 3.03% |

[恒生指数操作指南第 10.15、10.16 节](https://www.hsi.com.hk/content/dam/wpb/hsil/index_operation/zh_cn/index_operation_guide.pdf#page=34)采用最新末期业绩的每股盈利和最新年度业绩的全年股息。指数 PE 取指数市值除以调整后成份股盈利之和，股息收益率取调整后总股息除以指数市值。股数按自由流通量和适用的权重上限调整，未公布过末期业绩的公司剔除。

Wind 本地字段字典 `WindNET/etc/Matrix/excel_chs.dat` 区分普通、加权、发布方等口径。本次所取为普通 PE TTM 和近十二个月股息率。已确认指标期间的定义差异，尚未证实 Wind 对亏损股、权重和币种的全部处理，不能把差值百分之百归因于报告期。保留两套来源，禁止按固定倍数换算或直接拼接。

## 零 Wind 额度的官方数据

[按日期整理的 42 行](../../artifacts/wind_overseas_history_20261224/指数公司估值样本.csv)和[核验摘要](../../artifacts/wind_overseas_history_20261224/public_check.json)已在[独立官方估值表](issuer-valuation-monthly.md)正式入库，并随 AlphaHome 按月更新。未写入 Wind 表。数据日期、实际采集时间、原网址与内容摘要分列保留。页面后续可能更新。

| 官方来源 | 已验证范围 | 2026-11 PE | 前瞻 PE | PB | 股息率 |
|---|---|---:|---:|---:|---:|
| [STOXX Europe 600](https://stoxx.com/index/SXXP/factsheet/) | 2023-09 至 2026-11，每月连续 | 17.9 | 14.4 | 2.4 | 2.8% |
| [MSCI ACWI](https://www.msci.com/documents/10199/255599/msci-acwi-net.pdf) | 2026-11 | 19.52 | 14.80 | 3.56 | 1.66% |
| [MSCI World ex USA](https://www.msci.com/documents/10199/255599/msci-world-ex-usa-index-net.pdf) | 2026-11 | 17.29 | 14.11 | 2.31 | 2.69% |
| [MSCI Emerging Markets](https://www.msci.com/documents/10199/255599/msci-emerging-markets-index-usd-net.pdf) | 2026-11 | 12.05 | 8.06 | 2.09 | 2.30% |

**STOXX**　读取首页实际列出的 38 个历史链接及当前页，按正文的 as-of 日期去重，得到 39 个连续月份。其中 27 个历史链接的月份与正文不同。[首期](https://stoxx.com/index/sxxp/factsheet/2023-09/)为 2023 年 9 月 29 日，[链接 2025-01](https://stoxx.com/index/sxxp/factsheet/2025-01/)实际为 2024 年 12 月 31 日。未补到 2021-01 至 2023-08。表内 PE 与 Projected 都取包含亏损公司的列，同时另存剔除亏损的两列。官方股息率按收益指数与价格指数的回报差定义，参见[统计计算指南 §4.2](https://www.stoxx.com/document/Indices/Common/Indexguide/stoxx_statistical_calculations_guide.pdf#page=13)。Projected 的预测期尚未确认，保留原标签。

**MSCI**　从各自美元版官方 PDF 的 FUNDAMENTALS 区读取，ACWI 与新兴市场在两份资料中互为对照，四项指标一致。按[MSCI 基本面数据方法](https://www.msci.com/eqb/methodology/meth_docs/MSCI_Fundamental_Data_Methodology_Jun2024.pdf#page=50)识别未来 12 个月的预测盈利口径，保留发布方 P/E Fwd，不能直接换算成 Wind FY1 或预测净利润。[官方历史查询](https://app2.msci.com/products/index-data-search/)主要提供点位和回报。[另一 ACWI 链接](https://www.msci.com/documents/10199/a71b65b5-d0ea-4b5c-a709-24b1213bc3c5)和[另一除美国指数链接](https://www.msci.com/documents/10199/d9f1fb16-eb74-417c-b64a-4ade300fd9bd)也都指向同一月份。未验证可按月追溯的免费估值档案，不能把检索摘要的旧日期当作历史快照。

**后续留档**　[官方资料采集脚本](../../artifacts/wind_overseas_history_20261224/official.py)使用 Python、requests、BeautifulSoup 和 pdftotext，不依赖 Wind。可在每月官方资料更新后使用下列命令。第一条按资料实际月份与摘要分别留存四只指数，第二条可导入已持有的 MSCI 官方旧版 PDF。已用三份当期文件验证本地解析及 42 行重复归档的去重逻辑。旧版格式变化时需单独核验。日常使用以正式表为准。上述命令只用于研究留档，请勿与常态任务重复采集。

```powershell
python artifacts/wind_overseas_history_20261224/official.py capture ./artifacts/issuer_valuation_snapshots
python artifacts/wind_overseas_history_20261224/official.py archive-pdf "MSCI ACWI" ".\msci-acwi-net.pdf" ./artifacts/issuer_valuation_snapshots
```
