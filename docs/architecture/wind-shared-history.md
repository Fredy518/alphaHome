# Wind 共享历史与日常更新

[最新月频宏观历史](wind-macro-ftm-2010.md)已增加两项 ISM 各 48 条、两项工业企业指标各 37 条。财政性存款、社融当月值和初值沿用已入库记录。2010 年以来七项共 1,200 个有效观测。

[后续月末历史扩充](wind-history-2010.md)已将南华工业品月末收盘补至 2010-01，2010—2023 年为月末点，2024 年起沿用日频。下文保留初次安装记录。

2026-12-24 已部署至 AlphaDB。新增可直接研究的记录 20,511 条，另存 3 条社融初值零值供复核。本次安装和两项任务验收均未调用 Wind。

## 12 月 24 日定向补取

历史扩充完成后另行执行一轮 Wind 补取，新增 140 个有效值。六条中债曲线补 96 条，BDI、CCFI 和南华工业品补 37 条，三组历史截面缺项补 7 条。国债基准另从原 AkShare 来源补充 6 条。未把周末和周度序列的 50 个网格零值写入。P0 和 P1 分别达到 20,307 和 4,902 条。初次部署时的统计数字保留在下文。

12 月 1 至 23 日共 17 个交易日的四项利差均已核验。共享目录中的 `Wind定向补齐_20261223_20261224_原频率.json` 供宏观项目直接读取，包含 133 条新增共享记录和 6 条已入库的 12 月 18 日曲线。AlphaHome 的常规扫描只处理“Wind统一刷新”文件，避免把这份定向补充当作新的上游批次。下次取数前仍应按代码和日期去重。

## 查询入口

[月末历史补充](wind-monthly-history.md) 已新增 1,838 条债券及海外估值原值和 120 条南华工业品月末点位。P0 和 P1 分别达到 22,145 和 5,022 条。南华的 `source` 在 2014—2023 年为 WSS，2024 年起沿用原日频工作簿。按月取值可直接查询 `wind.monthly_history`。

| 入口 | 数据及注意事项 |
|---|---|
| `rawdata.p1_observation`、`rawdata.p1_definition` | 按 code 关联。P1 以 code、obs_date 唯一。source 为接口或原工作簿名，archive_sha256 对应入库批次 |
| `rawdata.p0_observation`、`rawdata.p0_definition` | P0 原四组继续在原表查询。[口径与示例](wind-p0-monthly.md) |
| `wind.shared_coverage` | 16 条共享序列各自的首末观察日、数量、带采集时间条数、核验记录数、档案截止日期 |
| `wind.shared_archive` | 已受理文件名、内容哈希、工作簿哈希、覆盖代码与每批新增条数 |
| `wind.shared_review` | 不确定的社融零值、后续同键不同值的记录，保留原值与新值，等待核验 |
| `wind.p0_credit_spread_bp` | 按同日基准计算的四项利差。初装 3,227 个日期，定向补取后共 3,243 个日期 |
| `wind.p0_macro_vintages`、`wind.p0_macro_comparable` | 前者保留能配对的 116 个月，后者限 2019 年 12 月起的 84 个月，均按当月值减初值计算 |

```sql
SELECT * FROM wind.shared_coverage ORDER BY code;
SELECT o.obs_date, d.title, o.value, d.unit, o.observed_at, o.source
FROM rawdata.p1_observation o JOIN rawdata.p1_definition d USING (code)
WHERE o.code='S0000066' ORDER BY obs_date DESC LIMIT 12;
SELECT code,obs_date,value,previous_value,reason,source
FROM wind.shared_review ORDER BY recorded_at DESC,code,obs_date;
SELECT * FROM wind.p0_macro_comparable ORDER BY obs_date DESC LIMIT 12;
```

## 初次部署范围

| 数据 | 归档覆盖 | 正式新增 |
|---|---|---:|
| BDI，S0031550 | 2014-01-02 至 2026-11-30，日频 | 3,228 |
| CCFI 综合，S0000066 | 2014-01-03 至 2026-11-27，周频 | 651 |
| 南华工业品，NH0200.NHF | 2024-01-02 至 2026-11-30，日收盘 | 704 |
| 规上工业企业产成品存货同比，M0000561 | 2014 年 2 月至 2026 年 10 月 | 141 |
| 规上工业企业利润累计同比，M0000557 | 2014 年 2 月至 2026 年 10 月 | 141 |
| P0 六条中债曲线 | 2014 至 2023 年，2,502 个共同报价日 | 15,012 |
| P0 两项 ISM、财政性存款和两条社融序列 | 分别从 2014 年 1 月、2004 年 12 月、2017 年 1 月开始，补至 2023 年 12 月 | 634 |

**零值依据。** 2016 年 3 月产成品存货同比确认为零，正式保留。[国家统计局解读](https://www.stats.gov.cn/sj/sjjd/202302/t20230202_1897019.html) 说明当期同比为零。M6179495 在 2017 年 1 月、2 月及 2018 年 1 月的工作簿值均为零，现有证据无法确认这些值代表当时公布的政府债券融资初值。三行单独存入核验表，未补值。[人民银行统计表注释](https://www.pbc.gov.cn/diaochatongjisi/attachDir/2025/11/2025110510114371284.pdf#page=1) 说明政府债券统计口径自 2019 年 12 月合并。研究跨期变化优先使用 `wind.p0_macro_comparable`。

**时点边界。** 早期文件只有归档日期，缺少可靠采集时刻，保留空的 observed_at。完整刷新文件按带时区的 extracted_at 落库，不以观察日、入库时间或源表更新时间冒充首发时间。2017 年以前五条宏观序列的可用期不同，按研究所需代码查覆盖范围。CCFI 源文件可能用日频网格，沿用已核对的周度观察值，不做前向填充。

## 一处取数，多个项目共用

- “宏观周期观察”继续负责已有的 16 条共享指标。其现有流程按月生成全量或分组的原频率归档。AlphaHome 不启动该项目，不修改它的计划，也不在缺数时调用 Wind。上游自身的 Wind 用量仍按其原计划发生。
- [wind_p1_observation](../../alphahome/fetchers/tasks/macro/wind_p1_observation.py) 随 SMART 日常计划检查共享文件夹。默认路径为 `D:\TradeHome\个人投资框架\06_研究验证\宏观周期观察\流水线\wind_updates`。迁移时可通过环境变量 `ALPHAHOME_WIND_SHARED_DIR` 指向已同步的归档目录。支持 all、monthly、daily 三类原频率文件。保留同目录的刷新核对 JSON 及原始工作簿。
- [读取与核验代码](../../alphahome/fetchers/sources/wind/shared_archive.py) 核查文件指纹、回执、代码、名称、频率、单位、日期、工作簿缓存值和曲线齐全性。文件夹缺失或文件被篡改时报告错误，超过 35 天未完整刷新时记录告警。没有新文件时正常跳过。应同时检查各代码的 last_date 和 archive_end，后者只表示提取截止日。
- 每个归档在单独的数据库事务内完成。按文件指纹、业务主键及数据库事务锁防重。已有同值跳过，同键异值进入核验表，首次有效观测保留。各序列按原始频率追加，日常检查不代表每天都有新发布文件。
- [wind_p0_observation](../../alphahome/fetchers/tasks/macro/wind_p0_observation.py) 负责四组独立 WSS，债券指数 4 个单值、[海外估值](wind-overseas-monthly.md) 18 个单值，每月合计上限 22 个。历史版本对共享 EDB 的请求占位也受数据库约束阻止。该上限只覆盖此任务。

## 部署与复核

在初始 P0 已安装的 AlphaDB 上，[安装器](../../scripts/production/bootstrap_wind_shared_history.py) 使用[迁移文件](../../scripts/production/migrations/20261224_wind_shared_history.sql) 与固定摘要的历史包。默认演练回滚，匹配演练摘要才提交。生产已部署，日常运行无需重复安装。

本次共核对 25,028 个归档键。与上次 P0 重叠 4,514 条，P1 两版重叠 1,642 条，均无数值差异。生产回读确认 20,204 条 P0 和 4,865 条 P1 与原档相符。两个任务分别在交易日、非交易日计划中被选中。测试中用临时表重放 6,158 条刷新文件，第二次处理新增 0 条，模拟修订和疑似零值进入核验表，事务已回滚。自然到达的下一份新归档尚未发生。
