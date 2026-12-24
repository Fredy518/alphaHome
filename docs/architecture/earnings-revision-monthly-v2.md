# AlphaHome 月度盈利预期修正与 Wind 估值快照

2026-12-24 生效。研究盈利变化时读 `pit.pit_earnings_revision_monthly`，观察 Wind 指数估值时读 `rawdata.index_ftm_monthly`。两者的覆盖股票、预测来源和时间戳不同，不能混合计算同一组利润变化。

[Wind 指数月末盈利预期](wind-index-ftm-monthly.md) 自 2021-01 起按发布日期覆盖 39 至 47 只。2024-09 起完整覆盖 16 个宽基及 31 个申万一级行业。2016—2020 年的早期双指数抽样为空。历史回补与常态任务分开记录。严格时点回测须核对实际采集时间。

## 查询与时间边界

```sql
SELECT obs_date, universe_type, universe_code, revision_rate, revision_breadth,
       matched_stocks, stock_coverage, new_report_pairs, entries, exits,
       source_max_report_date, availability_basis, revision_version
FROM pit.pit_earnings_revision_monthly
WHERE universe_code IN ('000300.SH', '801120.SI')
  AND is_revision_eligible
ORDER BY obs_date, universe_code;
```

- 比例按小数储存。横截面仅选 `universe_type = 'sw_l1'`，避免重复纳入宽基指数。查询缺口时先去掉资格过滤，查看 `quality_reasons`。禁止把缺测填成零，禁止用旧版一月数值补洞。
- `obs_date` 是自然月末，`source_max_report_date` 是入选研报最晚日期。历史序列按研报日期重建，研报回补、行业归属更正和实际接收时间均可能影响结果。重算会替换月份，`updated_at` 无法证明首次可见时间。研究复现需要保存当时的查询结果和截点。
- 复算研究使用下月第 5、10 个交易日收盘。实盘研究还要核对信号真正到达时间。Wind 快照按 `observed_at` 控制可用时间，按 `trade_date` 标识估值日期。滞后执行只能缓解时点问题。

## 修正口径

版本为 `calendar_matched_median_v2`。令 t 为期末，s 为上月末，Y 为 t 的自然年。

1. 指数按 `rawdata.index_weight` 当月最近一次权重合计在 99 到 101 之间的截面取成分，距对应月末超过 10 天则不可用。申万一级按 `rawdata.index_swmember` 在两端生效的归属取成分，退出日包含在内。归属冲突采用生效日最新的一条，同日仍有歧义就剔除。仅取两期共同股票，另存调入调出数量。
2. 从 `rawdata.stock_report_rc` 取两端各自前六个自然月内的年度净利润预测，左开右闭。以股票、去除首尾空格的机构名称、目标年匹配，取最近有效预测，同日同年数值冲突时该项不可用。每只股票至少 3 家共同机构在两端都完整覆盖 Y 和 Y+1。机构匹配无法保证分析师个人相同。
3. 每端对各股票、各目标年的共同机构预测取中位数。两端都用同一个期初权重 w 汇总为 (1−w) × Y 年利润 + w × (Y+1) 年利润。同年 w 为 s 当日序号除以全年天数。跨年时 w 为 0，两端都只计新本年，仍要求双年覆盖。
4. `revision_rate` 为固定样本的期末利润合计除以期初利润合计再减 1。利润单位为万元，指数权重只用于识别成分。各月的匹配样本可能变化，不能直接拼接相邻月份的合计值。该修正率会受大额利润公司影响。
5. `revision_breadth` 为上调股数减下调股数再除以匹配股票数，分母含未变股。每股一票。它衡量有覆盖公司的变化方向，不能代表全部成分股。
6. `stock_coverage` 为匹配股数除以共同股数。`new_report_pairs` 为至少一个目标年预测的日期晚于 s 的股票与机构组合数，不等于上调次数。质量门槛为成分有效、至少 10 只匹配股、覆盖率至少 20%、期初合计为正、有新增研报。门槛用于拦截稀疏数据，未经收益优化。未通过时即使有数值也跳过。

旧版 `common_stock_org_decomp_v1` 仍在原指数和行业 FTTM 表。一月非空修正值加标记 `year_roll_unobservable_v1` 且取消资格。旧版行业观测物化视图仍读旧口径。V2 仅覆盖已配置重点指数和申万一级，未推广至 ALL_A 或申万二级。

## 运行与故障定位

日常更新沿用 AlphaHome 现有入口。非工作日执行月度 PIT 任务 `pit_earnings_revision_monthly`，按已结束月份回算最近三个月，并追补末尾缺月。日常计划由现有更新流程触发，不含独立系统定时器。在仓库根目录单独预览该任务可用

```powershell
.\.venv\Scripts\python.exe -m alphahome.pit.pit_data_update_production --target earnings_revision --mode incremental --dry-run
```

检查月份、阻断项和预计替换行数后，用同一组参数将 `--dry-run` 替换为 `--expected-plan-hash <本次预览的plan_hash>`。新环境需先安装 [PIT 表结构](../../alphahome/pit/database/create_pit_earnings_revision_monthly_table.sql) 和 [Wind 两张表](../../scripts/production/migrations/20261224_wind_index_ftm.sql)。[旧版一月质量迁移](../../scripts/production/migrations/20261224_fttm_january_quality.sql) 涉及历史标记与物化视图刷新，先保存受影响主键及原始质量字段，事务内执行。如需恢复，按备份主键核实未再重算后还原两个质量字段并刷新视图，同时检查旧版生成代码，防止下次更新再次改标。

```sql
SELECT obs_date, universe_type, count(*) AS total,
       count(*) FILTER (WHERE is_revision_eligible) AS usable,
       count(*) FILTER (WHERE new_report_pairs = 0) AS no_refresh,
       count(*) FILTER (WHERE source_max_report_date > obs_date) AS late_report
FROM pit.pit_earnings_revision_monthly
GROUP BY 1, 2 ORDER BY 1 DESC, 2 LIMIT 6;
```

Wind 任务 `wind_index_ftm_monthly` 每次日常采集检查是否到期。自 2026 年 12 月起，按上海时间月内最后一个上交所交易日 18 时后，在当月和上月中选最近已到期的一期。要求整月日历完整、桌面 Excel 和 Wind 插件已登录可用。仅智能更新，不做批量回填。若下月初才取得，严格采用实际观测时间。

- 每月最多一次 WSS 批次，47 个指数各三个字段，最多 141 个目标单值。保留负值，三项均正时推算 FTM PE = `estpe_fy1 × west_netprofit_fy1 / west_netprofit_ftm`，否则留空。结果属于本地推算值。实际扣量以 Wind 为准。
- 请求表按月登记并记录代码。缺项时核对 `wind.index_ftm_coverage`、本地回执和任务日志。只恢复已核验缓存，不自动重发。

```sql
SELECT r.month_end, r.trade_date, r.requested_at, count(s.ts_code) AS received,
       max(s.observed_at) AS last_observed
FROM wind.index_ftm_monthly_request AS r
LEFT JOIN wind.index_ftm_monthly AS s USING (trade_date)
GROUP BY 1, 2, 3 ORDER BY 1 DESC LIMIT 12;
```

[计算器](../../alphahome/pit/calculators/earnings_revision.py) · [数据选择和写入](../../alphahome/pit/pit_earnings_revision_manager.py) · [Wind 月末任务](../../alphahome/fetchers/tasks/index/wind_index_ftm_monthly.py) · [历史比较脚本](../../scripts/validation/earnings_revision_comparison.py) · [Wind 研究目录](../../scripts/validation/wind_excel_catalog/README.md)
