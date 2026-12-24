# Wind 指数月末盈利预期

[2010—2020 年可用性抽样与逐年预算](wind-macro-ftm-2010.md)已核验。2020 年末当时已发布的 39 只指数 FTM 利润均为空，2021 年 1 月均可取。更早年份仅部分抽样。暂不扩大正式回补范围。

2026-12-24 已在 AlphaDB 主库部署并完成 2021 年起的月度回补。16 个主要宽基和全部 31 个申万一级行业已纳入 AlphaHome 的 `wind_index_ftm_monthly` 任务。历史按发布日期起算，2024 年 9 月起覆盖全部 47 只。

## 查询与口径

研究项目先查 `rawdata.index_ftm_monthly`。主键为实际月末交易日和指数代码。按自然月关联其他资产时可查 `wind.monthly_history`，限定 `profile='ftm'`。代码、名称和分组见 `wind.index_ftm_universe`，历史样本选择见[扩围评估](wind-index-scope.md)。

```sql
SELECT m.trade_date, m.ts_code, u.name, u.category,
       m.estpe_fy1, m.west_netprofit_fy1, m.west_netprofit_ftm, m.ftm_pe, m.observed_at
FROM rawdata.index_ftm_monthly m
JOIN wind.index_ftm_universe u USING (ts_code)
WHERE trade_date BETWEEN DATE '2021-01-01' AND DATE '2026-11-30'
ORDER BY trade_date, m.ts_code;

SELECT * FROM wind.index_ftm_coverage ORDER BY trade_date DESC LIMIT 12;
```

- `estpe_fy1` 为 FY1 预测 PE（倍），`west_netprofit_fy1` 和 `west_netprofit_ftm` 分别为 FY1、未来十二个月预测净利润（元）。FY1 在年报窗口切换，不能直接标成自然年。三项原值均保留负数。FY1 估值与利润符号须一致。空白、报错、非有限值、零值及错误占位符留在回执中待核查。
- 三项均为正时，`ftm_pe = estpe_fy1 × west_netprofit_fy1 ÷ west_netprofit_ftm`。该字段为本地推算值。亏损时保留利润和 FY1 PE，推算 PE 留空。完整性按三项原值判断，`positive_pe` 另列能计算的指数数目。
- `observed_at` 为实际采集时间，历史补录不能证明当时首次可见。严格时点回测须以截止时刻限定可见数据，另行核验当时的覆盖。自建盈利修正和 FTTM 与 Wind 预测口径不同，不能直接拼接。

## 2021 年起的逐年回补

**截至 2026 年 11 月末**，71 个月共有 3,160 条原始截面记录，9,480 个 Wind 原值。每个指数自 2021 年 1 月或正式发布月两者中较晚的月份起统计。按月末交易日与 `wind.index_ftm_universe.published_on` 判断。覆盖随指数发布变化，不能将 47 只统一倒推到 2021 年初。

| 起始月份 | 新纳入范围 | 当月应有指数数 |
|---|---|---:|
| 2021-01 | 12 个宽基及 27 个申万一级行业 | 39 |
| 2021-12 | 煤炭、石油石化、环保、美容护理 | 43 |
| 2022-11 | 北证50 | 44 |
| 2023-08 | 中证2000 | 45 |
| 2024-01 | 中证A50 | 46 |
| 2024-09 | 中证A500 | 47 |

| 年份 | 应有与实有行数 | 原有行数 | 复用早期样本行数 | 新取单值 | 可推算 PE 行数 |
|---|---:|---:|---:|---:|---:|
| 2021 | 472 | 24 | 3 | 1,335 | 469 |
| 2022 | 518 | 24 | 0 | 1,482 | 483 |
| 2023 | 533 | 24 | 1 | 1,524 | 508 |
| 2024 | 556 | 24 | 1 | 1,593 | 537 |
| 2025 | 564 | 69 | 0 | 1,485 | 545 |
| 2026 年 1 至 11 月 | 517 | 517 | 0 | 0 | 494 |
| 合计 | 3,160 | 682 | 5 | 7,419 | 3,036 |

按 2025、2024、2023、2022、2021 的顺序分 20 批发送。先扣除 AlphaDB 中 682 行的 2,046 个原值，再复用中证500、银行、美容护理、中证2000、中证A500 的 15 个早期样本原值。各批按日期、代码、字段去重，未重发已登记请求。实际扣量以 Wind 为准。常态月度任务仍限 141 个单值。

按年核验后在一个事务内写入 2,478 行。提交后独立回读，既有记录和时间戳均未改动。逐月加总沪深300与中证500的 FY1 和 FTM 预测净利润，再与中证800对比，两项最大绝对差为 1.00098 元。另有 6 只宽基的 426 个观测可与 `rawdata.index_dailybasic` 的总市值交叉核对。按本地市值除以 FY1 PE 与 FY1 利润的乘积再减 1 计算，最大绝对偏差约为 0.433%。124 条记录因亏损仅保留原值，其中 FY1 亏损而 FTM 转正 102 条，FTM 仍亏损 22 条。行业分类变更前后的样本构成也会影响跨期比较。

[全部数据 CSV](../../artifacts/wind_index_history_2021_20261224/Wind指数盈利预期_202101至202611.csv) · [分指数覆盖](../../artifacts/wind_index_history_2021_20261224/分指数覆盖与盈亏.csv) · [逐月完整性](../../artifacts/wind_index_history_2021_20261224/逐月完整性与加总核对.csv) · [独立回读](../../artifacts/wind_index_history_2021_20261224/independent_audit.json) · [正式核验](../../artifacts/wind_index_history_2021_20261224/verify.json)

[逐年取数](../../scripts/production/wind_index_ftm_years.py) · [核验入库](../../scripts/production/wind_index_ftm_publish.py) · [覆盖率视图迁移](../../scripts/production/migrations/20261224_wind_index_ftm_coverage.sql) · [测试记录](../../artifacts/wind_index_history_2021_20261224/pytest.log)

## 扩围时首批 12 个月的验收记录

| 2025-12 至 2026-11 | 指数数 | 指数月记录 | 三项原值 | 推算 PE 有值 | 推算 PE 空 |
|---|---:|---:|---:|---:|---:|
| 宽基 | 16 | 192 | 576 | 192 | 0 |
| 申万一级 | 31 | 372 | 1,116 | 348 | 24 |
| 合计 | 47 | 564 | 1,692 | 540 | 24 |

12 个上交所月末交易日各有 47 行。房地产 12 个月、综合 9 个月、商贸零售 2 个月、农林牧渔 1 个月触发亏损规则，其中 FY1 亏损而 FTM 转正 16 行、FTM 亏损 8 行。逐月检查沪深300与中证500的预测利润之和，和中证800相比，FY1 与 FTM 两项最大绝对差均小于 1.01 元。该检查仅反映这组代码的样本一致性。

先复用沪深300和申万食品饮料的 72 个库内原值、11 月回执的 135 个原值。对 2025-12 至 2026-10 每月各取 45 只的三个字段，11 批共 1,485 个新增单值，均有有效返回。11 月没有重复请求。实际扣量以 Wind 账户为准。

回补在事务内预演并回滚，使用相同输入摘要正式提交表结构和 540 行新增记录。旧有 142 行连同采集和更新时间保持一致。该批结束时共 682 行，2021-01 至 2025-11 每月为原两只，之后每月为 47 只。独立回读对照了全部 1,692 个原值和 564 个派生值或留空原因。

[12 个月明细 CSV](../../artifacts/wind_index_47_20261224/Wind指数盈利预期_47只_202512至202611.csv) · [回读结果](../../artifacts/wind_index_47_20261224/verified.json) · [核验摘要](../../artifacts/wind_index_47_20261224/independent_audit.json) · [正式提交记录](../../artifacts/wind_index_47_20261224/apply.json)

## 常态任务与异常处理

AlphaHome 的交易日和非交易日采集计划都包含此任务。每次按上海时间检查本月和上月最近到期的一期，完整交易日历中的最后一个上交所交易日 18 时后可请求。未到期会返回 `expected_no_data`。首个到期时间为 2026-12-31 18 时。上月未取时可在下月新一期到期前补取。没有另设定时器。

1. 先核验目标映射、代码和分组，跳过已存在的指数。每期最多一个 WSS 批次，最多 141 个目标单值，12 期最多 1,692 个。请求前向 `wind.index_ftm_monthly_request` 按月登记本次代码，记录不会在失败后自动删除。
2. 本地 `~/.alphahome/wind_index_ftm/cache/` 留存按交易日命名的发送记录和结果。已请求但保存中断时，只读取同批校验通过的缓存。没有结果的已发请求会报错并停止。如果存在不可用字段，其余完整指数仍整行入库，缺项通过 `missing_codes` 和任务回执定位。保留原回执，不用删除占位的方式强制重发。
3. `wind.index_ftm_coverage` 对照上交所完整月历和指数正式发布日期核对已结束月份。已有请求或已入库的当月也纳入核对。可用 `WHERE NOT complete` 查缺口，另查日历自身是否完整。历史回补独立留存回执，不占用常态任务的月度登记。
4. 12 月 24 日 SMART 实际入口成功空跑。用模拟时钟和回滚事务核验了 17:59、18:00、次月衔接、重复登记拦截。未触发额外 Wind 请求，未留下模拟登记。首期真实采集仍取决于届时 AlphaHome 运行环境、Wind 登录和插件状态。

[任务实现](../../alphahome/fetchers/tasks/index/wind_index_ftm_monthly.py) · [请求和校验工具](../../alphahome/fetchers/sources/wind/index_ftm.py) · [迁移](../../scripts/production/migrations/20261224_wind_index_ftm_scope.sql) · [本次回补脚本](../../scripts/production/wind_index_ftm_history.py) · [计划核验](../../artifacts/wind_index_47_20261224/daily_plan.json) · [到期测试](../../artifacts/wind_index_47_20261224/schedule_gate.json) · [自动化测试](../../artifacts/wind_index_47_20261224/pytest.log)
