# 美国指数前瞻估值与 2010 年扩展核验

2026 年 12 月 24 日完成。研究文件覆盖 2010 年 1 月至 2026 年 11 月共 203 个完整月份。分来源保存，缺测留空。另保留当月已发布快照。只读 AlphaDB，Wind 新增 0 个请求，未改生产任务或正式表。

[下载研究数据包](../../artifacts/us_forward_history_20261224/美国指数前瞻估值与2010扩展核验.zip) · [离线核验脚本](../../artifacts/us_forward_history_20261224/assemble.py)

## 如何选择序列

| 研究问题 | 推荐数据 | 使用限制 |
|---|---|---|
| 2010 年以来标普500估值和隐含盈利如何变化 | [美联储月末数据](../../artifacts/us_forward_history_20261224/results/标普500_美联储月末.csv)，2010-01 至 2026-09 共 201 个月 | 按 2026 年 11 月版回溯，旧日期不等于当时已知 |
| 在某一历史月份能看到哪份 FactSet 预测 | [周报](../../artifacts/us_forward_history_20261224/results/FactSet_周报实测.csv)及[每月最后一份已核验报告](../../artifacts/us_forward_history_20261224/results/FactSet_分月.csv)，2016-12 至 2026-11 连续 120 个月 | PE 是报告所列值，报告日不必等于估值日。交易信号至少滞后至后续交易日 |
| 标普与纳指同日比较 | [官方报告逐日核验](../../artifacts/us_forward_history_20261224/results/美国指数_同日核验.csv)，7 期双指数点位吻合 | 覆盖零散，不能充作连续月度样本 |
| 纳指100长期估值描述 | [月度候选](../../artifacts/us_forward_history_20261224/results/纳指100_月度候选.csv)，2016-01 至 2026-08 共 128 个标签 | 观察日待核，最后一期不足整月，条件性 EPS 仅供敏感性检查 |

[203 个月分来源对照](../../artifacts/us_forward_history_20261224/results/2010起_两指数分来源对照.csv)保留两只指数各自的纽约月末收盘价、标普两种来源及纳指候选范围。不要把空值前向填充，也不要将不同来源拼成一条连续曲线。

## 标普500

美联储[2026 年 11 月金融稳定报告图 1.4](https://www.federalreserve.gov/publications/2026-november-financial-stability-report-accessibility-tables.htm)和[2025 年 11 月版](https://www.federalreserve.gov/publications/november-2025-financial-stability-report-accessibility-tables.htm)均来自 LSEG I/B/E/S，统计未来 12 个月盈利对应的指数 PE。网页将月份记为每月 1 日，按表下注释转换为该月最后一个纽约交易日。**两版最后一条分别是当年 10 月截稿值，均已排除**。用 AlphaDB 中 SPX 的精确收盘价除以前瞻 PE，得到对应口径的隐含 EPS，单位为指数点。

两版重叠的 189 个月（2010-01 至 2025-09）均存在数值差异。按新版 PE ÷ 旧版 PE − 1 计算，绝对相对差异中位数为 1.465%，最大为 6.678%（2011-08）。数据修订、成分和计算方法各自贡献未确认。研究长期估值可使用同一版序列。严格历史信号需另获报告当时已披露的版本，不能用今天下载的历史值替代。

FactSet 从[2016 年 12 月 16 日周报](https://insight.factset.com/hubfs/Earnings%20Insight/EarningsInsight_121616.pdf)至[2026 年 12 月 18 日周报](https://insight.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_121826.pdf)共取得 294 份不同日期且摘要唯一的报告，其中 3 份复用之前的解析结果。报告内日期须与目标日一致，须有标普500未来 12 个月 PE 数字。文件名不能单独证明数据日期。

- 2016—2020 年围绕月末取样。2021 年起额外按周检查 312 个星期五，242 个取得对应报告。另外 62 个日期未取得报告，8 个日期取得其他内容或格式无法解析。原因可能包括非发布周、改期、历史未归档或排版变化。缺份不等于当周没有发布。详见[星期五逐日清单](../../artifacts/us_forward_history_20261224/results/FactSet_周五覆盖检查.csv)。
- 月度取当月已验证报告中的最后一份，实际报告日距月末中位数为 4 天，32 个月超过 7 天，最长 27 天。2026 年 12 月未结束，已取得的当月报告只在逐期表保留。
- FactSet 周报的收盘参考日未全部核实，故这里不以报告日或月末价格反推 EPS。另有三条带同日原始 EPS 的 FactSet 对照，按价格和 PE 复算的相对误差均在 0.142% 以内。参见[2024 年 11 月](https://insight.factset.com/highest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-3-years)、[2025 年 11 月](https://insight.factset.com/highest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-5-years)、[2026 年 11 月](https://insight.factset.com/lowest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-3-years)。这一精度不能直接外推到其他供应商。

## 纳斯达克100

Nasdaq Global Index Snapshot 复用此前 8 期并增核 2 期，共 10 期。按正文日期核对 NDX 和 SPX，两个点位均须与本地收盘价相差不超过 0.5 点。通过的 7 期计算同日隐含 EPS，具体链接见逐日表。[12 月 15 日样本](https://www.nasdaq.com/docs/global-indexes/global-markets-dashboard-dec-18-2026)的纳指100前瞻 PE 为 16.86 倍，按 25,728.48 点推算 EPS 为 1,526.01 点。

| 报告标注日期 | 两个点位实际吻合的日期 | 处理 |
|---|---|---|
| [2026-02-19](https://www.nasdaq.com/docs/global-markets-dashboard-february-2026) | 2026-02-18 | 隔离 |
| [2026-03-05](https://www.nasdaq.com/docs/global-markets-dashboard-march-2026) | 2026-03-04 | 隔离 |
| [2026-06-18](https://www.nasdaq.com/docs/index/global-markets-dashboard-june-22-2026) | 2026-06-16 | 隔离 |

不能根据点位相符就认定预测 PE 也属于那一天，三期均未改日或反推 EPS。

另按 [There Is No Bubble 的 Nasdaq-100 月度图表](https://www.thereisnobubble.com/equity-valuation/nasdaq-forward-pe)提取 128 个公开观察值，页面注明上游为 Trendonify。核对点数、最高最低与五个日期锚点。月份标签缺少可验证的实际收盘日。2026 年 8 月仅截至 25 日，保留原始 PE，EPS 留空。其余 127 个 `eps_if_month_end` 仅表示**假设该 PE 属于月末**时的隐含盈利点数，不作为供应商一致预期或正式盈利修正信号。

例证为 2025 年 12 月，候选值 24.3 倍，[Nasdaq 季度回顾](https://www.nasdaq.com/articles/global-indexes/biweekly-investment-insights-fundamentals-over-market-noise)为 26.2 倍，前者低 7.25%。据此暂不将两条序列并用。另一来源 [History of Market](https://historyofmarket.com/nasdaq/ndx-forward-pe/) 的终端历史数据[仅限展示](https://historyofmarket.com/license/)，未纳入文件。2010—2015 年缺少可复用且口径明确的纳指100月度前瞻 PE。


## 其他序列一次性前推至 2010 年的可行性

海外四只、两只债券和南华工业品的[实际回补结果](wind-history-2010.md)已入库。下表保留执行前的评估预算。

[月频宏观与指数盈利预期的后续实测](wind-macro-ftm-2010.md)已完成。月频新增 170 个有效值，境内盈利预期前推仅做小样本核验。

按现有 AlphaDB 的行情、交易日历和指数发布日期计算。以下为新增观察格数，不代表 Wind 实际扣量或字段必然可取。**本批未提交任何 Wind 查询。**

| 序列 | 起点判断 | 2010 至原起点之前的潜在用量 |
|---|---|---:|
| 标普500、恒生指数三项估值 | 自 2010-01 已完整 | 0 |
| 纳指100、恒生国企、日经225三项估值 | 2010-01 至 2020-12 每只均有 132 个对应月末收盘，Wind 估值仍需逐年抽验 | 1,188 |
| 恒生科技三项估值 | [指数公司](https://www.hsi.com.hk/api/wsit-hsi-ddoc-ea-public-website-proxy/v1/content/gcs/download?resource=%2Fpublic-website%2Fwebapp%2Ffactsheets%2Fen-hk%2Fhstech.pdf)公布的推出日为 2020-07-27，按正式发布后口径只能补 2020 年 7—12 月 | 18 |
| 47 只境内指数三项盈利预期 | 23 只可覆盖全部 132 个月，16 只仅能补部分，8 只于 2021 年或之后发布 | 4,352 个指数月，三项共 13,056 格 |
| 两只债券指数久期及凸性 | 目前自 2014-01 起，拟向前 48 个月 | 192 |
| 南华工业品收盘点位 | 目前自 2014-01 起，拟向前 48 个月 | 48 |
| 两项美国 ISM 指标 | 现从 2014 年起，优先核对共享档案和最初发布时间 | 合计 96 个月频值 |
| 信用曲线和社融初值 | 需先核对原始序列和版本，交易日数量不代表有报价。不能以现值替代初值 | 暂不批取 |
| 官方 STOXX 和 MSCI | 现有官方月报归档分别始于 2023-09 和 2026-11 | 独立于 Wind，待查早期资料 |

[境内 47 只指数逐项预算](../../artifacts/us_forward_history_20261224/results/境内47指数_2010至2020发布日期与预算.csv)按境内实际月末交易日和 `wind.index_ftm_universe.published_on` 生成。沪深300与申万食品饮料此前在 2016 至 2020 年的 10 个抽样月份共返回 56 个空值。13,056 格是按发布日期计算的需求量，已知空白和其他项目已有数据应在取数前扣除。仅凭两个指数的空值不能判定所有指数相同。

若上述海外四只、两只债券与南华的缺失月末均可取，合计 1,446 个单值，未扣除尚未发现的可复用点位。建议先验证海外四只的估值，再验证两只债券指数和南华工业品。港美共同月末与纽约本地月末在 2010—2020 年间有 3 个月不同，Wind 估值按既有生产日历，美国前瞻数据按纽约实际交易日。境内盈利先查 Wind 字段历史边界，按发布后可得月份制表，不批扫空白。

## 使用与核验

文件包内 [SQLite 研究库](../../artifacts/us_forward_history_20261224/results/美国指数前瞻研究.sqlite) 与 CSV 同源。主表 `monthly_comparison` 保存统一月份，`spx_fed`、`spx_factset_reports`、`spx_factset_by_month`、`ndx_reference_only`、`spot_checks`、`friday_coverage`、`cn_scope` 分开保留各自的口径与核验结果。

```sql
SELECT month, price_date, spx_close, fed_2026_11_forward_pe, implied_eps
FROM spx_fed ORDER BY month;

SELECT report_date, pe_ntm, days_before_end, source_url
FROM spx_factset_by_month ORDER BY month;

SELECT * FROM spot_checks WHERE code='NDX' AND price_matched='True';
```

[样本摘要](../../artifacts/us_forward_history_20261224/results/audit.json)与[校验清单](../../artifacts/us_forward_history_20261224/results/verification.json)保留覆盖、缺口及 SHA-256。该研究包只反映本次采集状态，不新增自动任务或对外发布数据。
