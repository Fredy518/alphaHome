# Wind 海外估值、债券风险与南华工业品月末历史

2026 年 12 月 24 日已提交 AlphaDB 主库并独立回读。按月使用 `wind.monthly_history`。本次七只指数涉及 17 条序列，新增 1,400 个值，复用已有 1,627 个，合计 3,027 个。末期均为 2026-11。各自起点后缺月、重复键均为 0。要求所有指标同时有值时，可从 2020-07 起取 77 个月。

[203 个月宽表](../../artifacts/wind_history_2010_20261224/monthly_panel.csv) · [含采集时间与来源的长表](../../artifacts/wind_history_2010_20261224/monthly_long.csv) · [逐项覆盖及衔接变动](../../artifacts/wind_history_2010_20261224/coverage.csv) · [未覆盖位置](../../artifacts/wind_history_2010_20261224/gaps.csv) · [大幅波动](../../artifacts/wind_history_2010_20261224/large_moves.csv)

| 代码 | 指标 | 首个月 | 每项月数 | 新增值 | 复用值 |
|---|---|---|---:|---:|---:|
| 恒生中国企业 HSCEI.HI | PE TTM、PB LF、近12月股息率 | 2010-01 | 203 | 396 | 213 |
| 纳斯达克100 NDX.GI | 同上 | 2011-04 | 188 | 351 | 213 |
| 日经225 N225.GI | PB LF、近12月股息率 | 2010-01 | 203 | 264 | 142 |
| 日经225 N225.GI | PE TTM | 2010-02 | 202 | 131 | 71 |
| 恒生科技 HSTECH.HI | PE TTM、PB LF、近12月股息率 | 2020-07 | 77 | 18 | 213 |
| 中债新综合财富总值 CBA00101.CS | 久期、凸性 | 2010-01 | 203 | 96 | 310 |
| 中债国债总财富总值 CBA00601.CS | 久期、凸性 | 2010-01 | 203 | 96 | 310 |
| 南华工业品 NH0200.NHF | 收盘点位 | 2010-01 | 203 | 48 | 155 |

[下载数据及核验包](../../artifacts/wind_history_2010_20261224/Wind月末历史_2010扩充.zip) · [视图迁移](../../scripts/production/migrations/20261224_wind_history_2010.sql) · [独立复核脚本](../../artifacts/wind_history_2010_20261224/independent.py)

## 查询与口径

```sql
SELECT month_end, obs_date, profile, code, field, value, unit, source, observed_at
FROM wind.monthly_history
WHERE code IN ('HSCEI.HI','NDX.GI','N225.GI','HSTECH.HI','CBA00101.CS','CBA00601.CS','NH0200.NHF')
  AND month_end BETWEEN DATE '2010-01-31' AND DATE '2026-11-30'
ORDER BY month_end, code, field;
```

- 按自然月末 `month_end` 对齐。实际日期 `obs_date` 分别取港美共同交易日、东京交易日、上交所交易日中的当月最后一天。宽表保留这三列日期。跨市场信号须考虑收盘时差和可见时间。
- 海外 `pe_ttm`、`pb_lf` 单位为倍，`dividendyield2` 为百分数，4.027 表示 4.027%。这里是 Wind 历史估值，前瞻 PE 及指数公司口径需分开使用。中债 `duration` 为年，`convexity` 为原值。南华 `close` 为指数点，2024 年前仅存月末历史，之后复用日频记录。
- 七只指数的原始月末值中有 34 个旧南华记录缺采集时间。新增行均保存带时区的实测时间。历史回补无法证明观察日当时可见且从未修订。
- 六只海外指数含原有标普500和恒生指数，月末合计 3,230 个单值。债券 812 个，南华 203 个。境内盈利预期 12,640 个字段值保持不变。生产更新仍按原任务执行，未增加常态额度。

## 如何处理早期空值

- 纳指100在 2010 年 1、6、12 月及 2011 年 1—3 月的三项估值共 18 个样本为空。2011-04-29 起三项逐月连续。2010 年另 9 个月的 27 个单值未请求，无法断言不存在零散数据。日经225仅 2010-01-29 的 PE 为空，2010-02-26 首个有效值为 138.7687 倍。
- 恒生科技以正式推出日 2020-07-27 为界，未取发布前的回溯值。覆盖检查 `wind.p0_coverage` 在此之前对 `global_value_ext` 预期 6 项，此后为 9 项。纳指100起点前仍有 15 个截面标记不完整，日经225另有 1 个。保留其他可用字段，避免补零、插值或自动重取。
- [空白与未请求清单](../../artifacts/wind_history_2010_20261224/gaps.csv)中 `WSS_blank` 表示接口实测为空，`before_verified_start_unrequested` 表示早于已验证连续起点，未提交。其他项目请先核对该清单和原表。

## 用量和验收

核对 AlphaDB、917 条目录记录、历史请求、Wind 缓存和共享档案。初步预算 1,446 个位置。首批 34 个单值有 27 个有效，三批边界验证再提交 45 个。小样本的 60 个有效值全部入库并从后续计划移除。余下 12 批取回 1,340 个有效值。合计 16 批 WSS、1,419 个唯一公式、19 个空白、零次重复提交。账户扣量以 Wind 账单为准。

先试写后回滚，核对输入摘要，再同一事务更新两张视图并写入原表 `wind.p0_observation` 1,352 条、`wind.p1_observation` 48 条，新增 1 份南华共享档案。既有原始记录、月末记录、字段字典和请求记录的摘要保持不变。新连接逐项比对原值、单位、来源和时间。另用交易日历及前两次导出的存量文件独立复算全部 3,027 个值的日期与覆盖。

全期共有 12 次月度相对变动绝对值达到 40%，其中 7 次来自新增历史，5 次在原有区间。新旧数据接续处最大绝对变动约 12.49%。日经225 PE 在 2010-04 至 05 从 117.08 降至 33.54 倍，恒生国企股息率在 2011-05 至 06 从 1.7863% 升至 4.0270%。原始公式、日期和回执均吻合，跳变原因未独立确认，使用变化率时需另行检查。

[分批记录](../../artifacts/wind_history_2010_20261224/batches.csv) · [原值校验](../../artifacts/wind_history_2010_20261224/validated.json) · [预演](../../artifacts/wind_history_2010_20261224/preview.json) · [提交](../../artifacts/wind_history_2010_20261224/commit.json) · [回读](../../artifacts/wind_history_2010_20261224/verify.json) · [独立核验](../../artifacts/wind_history_2010_20261224/independent.json) · [离线测试](../../artifacts/wind_history_2010_20261224/offline_tests.log)
