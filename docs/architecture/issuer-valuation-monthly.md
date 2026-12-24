# 指数公司月度估值及美国指数盈利预期抽样

后续已完成[美国指数历史数据与 2010 年范围评估](us-forward-valuation-history.md)。下文保留首轮采样和正式入库记录。

2026 年 12 月 24 日核验。STOXX、MSCI 已正式入库并接入 AlphaHome。美国两只指数仍是研究样本。两项工作均未请求 Wind。

## AlphaDB 查询

```sql
SELECT provider, series_id, month_end, as_of, pe, pe_fwd, pb, dividend_pct,
       pe_ex_negative, pe_fwd_ex_negative, observed_at, source_url
FROM rawdata.global_index_valuation_monthly
ORDER BY series_id, month_end;
```

[42 行回读明细](../../artifacts/issuer_valuations_20261224/官方估值入库回读.csv) · [回读结果](../../artifacts/issuer_valuations_20261224/verify.json) · [调度结果](../../artifacts/issuer_valuations_20261224/schedule.json) · [测试记录](../../artifacts/issuer_valuations_20261224/tests.log)

| 发布方与指数 | series_id | 按正文日期归月 | 月数 | 非空指标值 |
|---|---|---|---:|---:|
| [STOXX Europe 600](https://stoxx.com/index/SXXP/factsheet/) | SXXP | 2023-09 至 2026-11 连续 | 39 | 234 |
| [MSCI ACWI](https://www.msci.com/documents/10199/255599/msci-acwi-net.pdf) | 892400 | 2026-11 | 1 | 4 |
| [MSCI World ex USA](https://www.msci.com/documents/10199/255599/msci-world-ex-usa-index-net.pdf) | 991000 | 2026-11 | 1 | 4 |
| [MSCI Emerging Markets](https://www.msci.com/documents/10199/255599/msci-emerging-markets-index-usd-net.pdf) | 891800 | 2026-11 | 1 | 4 |

- 主表 `issuer.global_index_valuation_monthly`，按指数代码和自然月末唯一。PE、前瞻 PE 和 PB 单位为倍，股息率为百分数。STOXX 的普通 PE 和 Projected 取含亏损列，另保留剔除亏损的两列。MSCI 的 P/E Fwd 按发布方原值记录，两列亏损调整值不适用，保留空值。STOXX 的 Projected 预测期尚未核实，不直接并作 NTM。各来源与 Wind 表独立。
- `as_of` 是正文标注的观察日，`month_end` 是自然月末，`observed_at` 是实际收取时间。保留来源网址、原文件 SHA-256 和可获取的 HTTP Last-Modified。后者无法证明历史发布日期。历史回测不能将收取前的旧月报视为当时已知。
- 复用[上轮留存的 42 份提取结果](wind-overseas-monthly.md)，与逐行 CSV、38 个历史链接、最新一期四份官方资料互核。STOXX 当前 HTML 字节有变化，但正文日期和六项指标一致，保留首次值。没有重抓整段历史。MSCI 暂未确认同口径免费历史档案，后续逐月积累。
- [迁移脚本](../../scripts/production/migrations/20261224_issuer_valuation_monthly.sql)与种子同一事务执行。[部署脚本](../../artifacts/issuer_valuations_20261224/deploy.py)先[试写回滚](../../artifacts/issuer_valuations_20261224/preview.json)，按同一输入摘要[正式提交](../../artifacts/issuer_valuations_20261224/commit.json)，重连逐字段比对原表及视图。既有 Wind 海外估值摘要不变。

## 月度任务

[issuer_global_index_valuation_monthly](../../alphahome/fetchers/tasks/macro/issuer_valuation_monthly.py) 随现有交易日、非交易日智能增量计划运行。按上海时间查上一个已结束月，逐只跳过已有数据。尚缺资料的指数每天最多申请一次，访问前先写 `issuer.valuation_attempt` 去重。遇到旧报告不挪动日期，不覆盖首份有效快照。下一检查期为 2027 年 1 月，目标为 2026-12。跨月仍缺的报告需要检查历史原件后独立补录。

[解析器](../../alphahome/fetchers/sources/issuer_valuation.py)使用 requests、BeautifulSoup 和本机 pdftotext。按指数身份、栏目顺序、正文日期、单位及有效范围核验。若文件结构改变会停止该份写入。已对正式库执行当前 SMART 检查，上月完整，返回 `expected_no_data`，未发新请求。临时表模拟四组入库并重复执行，重复新增 0 行。未来月份的实际发布和下载还需运行时验证。

## 标普500与纳斯达克100

[22 条样本与逐项判定](../../artifacts/issuer_valuations_20261224/美股前瞻估值实测.csv) · [核对结果](../../artifacts/issuer_valuations_20261224/us_check.json) · [价格核验和 EPS 推算](../../artifacts/issuer_valuations_20261224/us_forward.py) · [公开报告提取脚本](../../artifacts/issuer_valuations_20261224/read_us_sheets.py)

### 两只指数共用的 NTM PE

Nasdaq 的 Global Index Snapshot 列出两只指数的收盘点位及未来 12 个月 PE。以正文日期分别匹配 AlphaDB 的 `rawdata.index_global`（SPX）和 `rawdata.global_reference_indices`（^NDX），与按整数展示的点位相差不超过 0.5 点才接受。用更高精度的本地指数点位除以发布的 PE 得到**隐含预测 EPS**。它只在对应的指数 PE 定义下成立，不能视作供应商直接发布的一致预期。明细中的上下界仅反映 PE 的显示精度。

| 2026 年观察日 | 标普500 NTM PE | 纳指100 NTM PE | 核对 |
|---|---:|---:|---|
| [02-04](https://www.nasdaq.com/docs/global-markets-dashboard) | 21.64 | 24.16 | 两只通过 |
| [03-18](https://www.nasdaq.com/docs/index/global-markets-dashboards) | 20.19 | 23.05 | 两只通过 |
| [04-08](https://www.nasdaq.com/docs/index/global-markets-dashboard) | 20.10 | 22.09 | 两只通过 |
| [06-02](https://www.nasdaq.com/docs/global-markets-dashboard-june-2026) | 21.10 | 24.96 | 两只通过 |
| [06-18](https://www.nasdaq.com/docs/index/global-markets-dashboard-june-22-2026) | 20.70 | 24.12 | 两只隔离 |
| [11-10](https://www.nasdaq.com/docs/global-indexes/global-markets-dashboard-nov-13-2026) | 18.12 | 18.69 | 两只通过 |
| [12-02](https://www.nasdaq.com/docs/global-indexes/global-markets-dashboard-dec-04-2026) | 17.64 | 18.12 | 两只通过 |
| [12-15](https://www.nasdaq.com/docs/global-indexes/global-markets-dashboard-dec-18-2026) | 16.37 | 16.86 | 两只通过 |

6 月 18 日标注的点位为 7,511 与 29,968，同日库内为 7,500.58 与 30,406.19。6 月 16 日的两只收盘价都更接近报告，但没有证据证明 PE 的估值日也应调整。原记录保留，推算值留空。12 月 15 日的隐含 EPS 分别约 421.10 和 1,526.01 指数点。

已从公开 PDF 的结构化文本复核八期，两条 Nasdaq 网站直连下载测试超时。当前验证了[八期公开表格的提取与复核](../../artifacts/issuer_valuations_20261224/dashboard_extracts.json)，尚未验证无人值守的批量下载。个别链接可能滚动更新。样本没有覆盖连续月末，未逐份验证最早发布时间，不进入回测生产表。

### 标普500直接披露的 EPS

| 观察日 | 公开文章日期 | 未来12个月 PE | 披露 EPS | 隐含 EPS | 绝对相对误差 |
|---|---|---:|---:|---:|---:|
| 2024-11-07 | [2024-11-11](https://insight.factset.com/highest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-3-years) | 22.2 | 269.44 | 269.06 | 0.142% |
| 2025-10-29 | [2025-11-04](https://insight.factset.com/highest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-5-years) | 23.1 | 298.56 | 298.29 | 0.089% |
| 2026-11-05 | [2026-11-09](https://insight.factset.com/lowest-forward-12-month-p/e-ratio-for-the-sp-500-in-more-than-3-years) | 17.7 | 415.82 | 415.46 | 0.085% |

FactSet 的三条直接披露验证了按点位和 PE 复算的精度。结果仅适用于这些样本，无法证明纳指100或其他供应商口径有同等精度。另对 [2022-05-20](https://insight.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_052022A.pdf)、[2023-07-28](https://insight.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_072823.pdf)、[2026-11-20](https://insight.factset.com/hubfs/Website/Resources%20Section/Research%20Desk/Earnings%20Insight/EarningsInsight_112026.pdf) 三期 Earnings Insight 官方 PDF 进行后台下载和解析，读到 16.4、19.4、17.1 倍。未确认其实际收盘基准日，仅存为报告日期样本，不推算 EPS。见[解析证据](../../artifacts/issuer_valuations_20261224/factset_parser.json)。

如继续扩大采样，建议分别保存资料原件、观察日、首次收取时间和可确认的发布日。月末按当时可见的最后一期选择，并保留距离月末的天数。标普500优先留存直接披露值，纳指100的隐含值单独命名，不用 ETF 估值或预测增速填补。
