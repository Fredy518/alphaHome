# Wind P0 数据的 AlphaDB 查询和更新

2026-12-24 已在 AlphaDB 主库部署。研究直接读取 `rawdata.p0_observation` 和 `rawdata.p0_definition`。信用曲线与月频宏观已切换至[共享归档日常更新](wind-shared-history.md)。

## 入库范围与频率

[从 2010 年起的实际覆盖及缺项](wind-history-2010.md)已核验。纳指100自 2011-04 起可取，恒生科技自 2020-07 起纳入。`wind.p0_coverage` 保留 16 个早期不完整截面。

按月研究请直接读取 [Wind 月末历史](wind-monthly-history.md) 中的 `wind.monthly_history`，该视图排除了两组指数各 4 个非月末样本。[六只海外指数](wind-overseas-monthly.md)在该视图中共用 `global_value`，在原表分下列三组保存。

| 分组 | 序列和单位 | 扩充后数据 | 后续观察日 | AlphaHome 每月新增请求上限 |
|---|---|---|---|---:|
| `bond_risk` | 中债新综合财富总值 CBA00101.CS、国债总财富总值 CBA00601.CS，各取 duration（年）和 convexity（原值） | 203 个月末，含种子共 828 条 | 上月最后一个上交所交易日 | 4 |
| `global_value` | SPX.GI、HSI.HI 各取 pe_ttm 和 pb_lf（倍）、dividendyield2（%） | 203 个月末，含种子共 1,242 条 | 上月港美共同交易的最后一天 | 6 |
| `global_value_ext` | NDX.GI、HSTECH.HI、HSCEI.HI，各取上述三项 | 203 个月末，分指数起算，共 1,404 条 | 上月港美共同交易的最后一天 | 9 |
| `global_value_jp` | N225.GI 取上述三项 | 203 个月末，共 608 条，首月缺 PE | 上月东京最后交易日 | 3 |
| `credit_curve` | 国开债 1、10 年和 AAA 企业债 1、3、5、10 年收益率（%） | 3,243 天，19,458 条 | 共享文件内的有效报价日 | 0 |
| `macro_month` | 美国两项 ISM PMI、财政性存款、社融政府债券当月值及初值（后三项为亿元） | 905 条，两项 ISM 自 2010-01 起 | 共享文件内的观察月 | 0 |

两类指数的种子日期为 2025-12-30、2026-12-16 至 18 日。12 月 24 日定向补取后，四个日期的两类指数截面均已完整。六条曲线覆盖 2014-01-02 至 2026-12-23 的 3,243 个有效日，12 月 1 至 23 日的 17 个交易日均有记录。做变化率时先核对间隔。宏观最早 2004 年 12 月，五项可配对的完整月份共 116 个。

## 直接查询

主键为分组、观察日、证券或指标代码、字段。EDB 行的代码与字段相同。字典的 api 表示新增快照用的接口，原值的 source 保留实际接口或历史工作簿名。以下查询均只读 AlphaDB。

```sql
-- 各组最新完整截面。每组的观察日可不同。
WITH latest AS (
    SELECT profile, max(obs_date) AS obs_date
    FROM wind.p0_coverage WHERE complete GROUP BY profile
)
SELECT o.profile, o.obs_date, o.code, o.field, d.title,
       o.value, o.unit, o.source, o.observed_at
FROM rawdata.p0_observation o
JOIN latest USING (profile, obs_date)
JOIN rawdata.p0_definition d USING (profile, code, field)
ORDER BY o.profile, o.code, o.field;

-- 实际有记录或有请求但缺项的日期。完全未采集的历史日期不会自动生成。
SELECT * FROM wind.p0_coverage WHERE NOT complete ORDER BY obs_date, profile;
SELECT * FROM wind.p0_credit_spread_bp ORDER BY obs_date DESC LIMIT 12;
SELECT * FROM wind.p0_macro_vintages ORDER BY obs_date DESC LIMIT 12;
```

- `obs_date` 是观察日。历史扩充后 4,285 条记录有带时区的实际采集时间 `observed_at`，20,160 条工作簿历史行的该列留空。只用当时已留存的数据做回放时，先按 `observed_at <= 截止时间` 筛选，再检查分组完整性。入库时间 `update_time` 和 EDB 序列更新时间 `provider_updated` 均无法证明首发时间。
- `wind.p0_credit_spread_bp` 使用同日同期限的 AAA 企业债收益率减国债或国开债收益率，再乘 100。国债基准来自 `rawdata.macro_bond_rate` 的 CN 5y、10y，单位为百分数。缺基准时相应利差为空，基准修订会反映在视图中。3 年节点只保留原值。
- `wind.p0_macro_vintages` 取 M6179492 减 M6179495，保留负值。前者为采集时的社融政府债券当月值，后者为初值。后续修订不自动回刷。 按统一统计口径比较时，优先使用 2019 年 12 月起的 `wind.p0_macro_comparable`。
- `wind.p0_issuer_check` 单列 10 条中债官网历史对照及来源网址。16 条 Wind 久期和凸性与现金流法的最大绝对差约 0.00000625。官网收益率、待偿期、未验证的海外前瞻估值字段不进入 Wind 更新清单。

## 日常运行和额度

[注册任务](../../alphahome/fetchers/tasks/macro/wind_p0_observation.py) `wind_p0_observation` 由 AlphaHome 日常采集计划和 SMART 生产入口发现。交易日、非交易日均随计划检查。没有另设系统定时器。首次处理 2026 年 12 月，2027 年 1 月才开始检查到期数据。真实调用需要运行环境中的 Wind 登录与 Excel 插件可用。

1. 四组 WSS 只处理上一个自然月。国内使用完整上交所日历。港美两组使用 XHKG 与 XNYS 共同交易日，东京组使用 XTKS。各自日历须覆盖至月末或之后，并且该组各只指数均有对应收盘价。
2. 先查库，再查用户目录下的 `.alphahome/wind_p0/cache`。完整数据跳过，已有完整缓存可按零预算恢复。部分数据、已有失败回执或请求日期冲突均停止自动重取。未就绪的组可在同一采集月的后续运行检查，跨月不追补。
3. 实际请求前独立提交 `wind.p0_request`。数据库按组和月份去重，插件另留 `.sent` 文件。四组最多合计 22 个目标单值，约束范围为本任务，实际计费以 Wind 为准。失败、超时或进程中断后保留占位。下游先看 `wind.p0_coverage` 的 complete 和 requested_at，再核对日志和缓存。无自动重试、全量更新或历史补数。
4. 完整快照按组原子插入，不覆盖已有观察。基准和初值差在数据库中计算，无额外 Wind 取数。新任务成功空跑只说明本次没有可请求数据，研究时仍要核验观察日。

## 首次安装与验收

已有生产库无需再安装。[安装脚本](../../scripts/production/bootstrap_wind_p0.py) 只接受已核验的 `Wind_P0.sqlite` 文件哈希，使用[建表脚本](../../scripts/production/migrations/20261224_wind_p0.sql) 在一个事务内完成部署。传入离线库路径默认演练后回滚，附加 `--apply-plan-hash` 和当次演练输出的摘要才提交。同键不同值或基准核对失败时中止。

2026-12-24 首次导入后逐行回读 4,558 条原值、21 条定义及 10 条对照，差异为 0。再次提交导入新增 0 条。725 个日期的四项利差和 35 个月的初值差逐项核对通过。SMART 生产入口单任务执行结果为 `expected_no_data`，生产请求记录 0 条。历史扩充和更新切换后的验收详见[共享历史与日常更新](wind-shared-history.md)。
