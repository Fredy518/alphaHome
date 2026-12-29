# 期权风险、机构持仓与四源概念历史成分

AlphaHome 通过七个注册任务写入 `tushare`，使用同名的 `rawdata` 视图读取。任务名为 `tushare_` 加下表中的表名。首批历史截止 2026-12-25，首日是本次实际能读到的最早交易日。ETF 申赎清单未纳入。

| 数据与接口说明 | 表名 | 首日 | 口径 |
| --- | --- | --- | --- |
| [沪深期权风险指标](https://tushare.pro/document/2?doc_id=543) | `option_factor` | 2015-02-09 | 按交易日、合约取 Delta、Gamma、Theta、Vega、Rho |
| [期权经营机构持仓](https://tushare.pro/document/2?doc_id=547) | `option_oi_org` | 2015-02-09 | 沪深活跃标的按认购或认沽、机构名次披露，`vol_ratio` 为百分数 |
| [期权会员排名](https://tushare.pro/document/2?doc_id=548) | `option_rank_org` | 2019-12-23 | 中金所系列的成交量、持买、持卖排名及增减量，0 名为合计 |
| [TS](https://tushare.pro/document/2?doc_id=557) | `stock_ts_member_daily` | 2025-03-28 | 按当日 `ts_index` 目录核对，明细的 name 为证券简称 |
| [通达信](https://tushare.pro/document/2?doc_id=377) | `stock_tdx_member_daily` | 2025-03-28 | 仅含当日 `tdx_index` 分类中的概念板块，目录外记录另标 |
| [同花顺](https://tushare.pro/document/2?doc_id=261) | `stock_ths_member_daily` | 2026-07-23 | 以 A 股 `ths_index` 的 N 类清单查找历史，不向过去填充今天的板块名称或成员 |
| [开盘啦](https://tushare.pro/document/2?doc_id=561) | `stock_kpl_member_daily` | 2026-12-25 | 返回板块名及证券代码，未提供证券简称。与原月度接口分开 |

## 研究使用

- 查询风险指标时先看 `features.option_factor_coverage`。统计仅含沪深行情合约，按到期日缺失和其他缺失分列。未提供的 Greeks 应保留为空。
- 用 `features.option_oi_org_checked` 的 `complete_top5` 筛选完整排名。2015-07-29 的 OP510050.SH 认沽缺第 4 名。持仓只覆盖披露机构，持仓占比计算分母取当组 `total_hold_vol`，勿跨名次求和分母。
- 用 `features.option_rank_org_members` 取排除合计行的会员明细。分组键为 trade_date、exchange、stat_dim、ts_code、contract_type、indicator_code。持买和持卖榜的会员范围可能不同。
- 概念原表每个交易日和板块代码对应一条快照。JSONB 字段 `member_map` 保存证券代码到源名称的映射，新增或修订按整张快照写入，避免成分退出后仍留在同日。缺报的 `member_count` 为 NULL，`reported_count` 只取同日目录声明值。
- 四张同名 `features.stock_*_member_daily` 视图将合格快照展开为一条板块与证券的关系。筛选日期和板块后再展开。TS 和通达信需匹配当日目录及人数，记为 `matched`。同花顺和开盘啦缺同等历史目录，实际观测记为 `observed`，无法据此证明当日全市场完整。原表的缺报 `missing`、目录人数差异 `count_mismatch`、非交易日 `off_calendar`、目录外 `unlisted` 均排除。各来源可能重复覆盖股票，跨板块汇总要按业务目的去重。
- 用 `features.stock_concept_membership_coverage` 检查交易日覆盖。通达信 2025-07-18 整日缺报。同花顺首批历史来自当前可枚举的板块，早期稀疏并可能存在存续偏差。开盘啦首批只有一个交易日。原有同花顺及开盘啦静态或月度历史保留独立口径。
- `trade_date` 是归属日，`update_time` 为本地写入时间。下载的历史不能证明当日盘中已经可用。研究中若无更精确的公开时间，按下一交易日使用，并注明历史回填的限制。

```sql
SELECT * FROM features.stock_concept_membership_coverage
WHERE trade_date = DATE '2026-12-25' ORDER BY source;

SELECT ts_code, board_name, con_code, con_name
FROM features.stock_ts_member_daily
WHERE ts_code = '800001.TS' AND trade_date = DATE '2026-12-25';

SELECT * FROM features.option_factor_coverage WHERE other_missing > 0;
```

## 最新交易日迟发

期权 SMART 请求优先取 Tushare。仅当最近七个日历日内的最后一个交易日整日未返回、同批更早交易日均已返回时，风险指标和机构持仓可使用沪深交易所当日原始数据。未放宽手工回补、历史缺日、上一批已入库键消失或接口异常的检查。部分市场缺失不拼接。原始响应及带请求参数、SHA-256 的清单保存在用户目录 `.alphahome/option_exchange_evidence/`，日志记录对应路径。补采仍写入原表，后续 SMART 会再次查询供应商。

- 风险指标来自[上交所](https://www.sse.com.cn/assortment/options/risk/)和[深交所](https://www.szse.cn/option/quotation/delay/risk/index.html)。深市导出文件没有日期列，须与同日 JSON 的日期、总数和首页逐字段一致。沪深风险指标须覆盖全部非到期行情合约，且不得出现行情之外的合约。保留真实希腊值，不推算缺失项。
- 机构持仓来自[上交所](https://www.sse.com.cn/assortment/options/disclo/tradeinfo/)和[深交所](https://www.szse.cn/option/quotation/statistical/ranking/interestrank/index.html)。按两市各三个标的、认购认沽各五名校验。沪市只给出标的名称，要求近 60 日库中同名映射唯一。用披露的机构持仓量除以同口径总持仓量，百分数保留四位小数。
- 若当日已入库的记录与交易所补采存在字段冲突，任务失败并保留原值。缺少交易所日期、完整市场、行情对照或可靠映射时仍会告警。

## 运行和验收

在仓库根目录执行下列命令。数据库安装器仅创建缺少的对象，省略 `--apply` 可预览。Windows 安装器只新增计划，不覆盖已有同名任务。日常查看质量用 `--check-only`，去掉它可手动执行七项 SMART 和验收。

```powershell
.\.venv\Scripts\python.exe -B -X utf8 -m scripts.maintenance.install_tushare_option_concepts --apply
.\scripts\production\data_updaters\tushare\install_option_concepts_schedule.ps1 -Install
.\.venv\Scripts\python.exe -B -X utf8 -m scripts.production.data_updaters.tushare.option_concepts_daily --check-only
Get-ScheduledTaskInfo -TaskName AlphaHome-Tushare-Option-Concepts-Daily
```

- Windows 计划按本机北京时间每天 21:55 执行。使用当前用户交互登录会话，需要该用户已登录，机器、网络和本地数据库可用。错过后可补跑，同名任务不并发，失败后每隔 30 分钟重试，最多两次。P0 的 21:15 计划独立运行。
- 20:00 前检查至上一已结束交易日，之后检查至当日应到交易日。常规增量期权回看 8 个日历日，概念回看 2 个日历日。更早更正可用相应注册任务的 MANUAL 日期段补查。风险指标必须传相同的 start_date 和 end_date，单传 trade_date 实测会混入其他日期。TS 和通达信按目录分板块分段下载，触及翻页上限或长区间返回重复键时拆分日期重取，单日仍重复则阻断。
- 日更经生产更新器显式指定七项任务。增量窗内已观测的合约、排名或整张板块快照消失时阻断，避免旧值掩盖缺报。校验日期、交易所、方向、持仓占比、排名分组及增减汇总、板块数下降、目录和最新展开行数。已复核的历史例外保留明细，新增意外缺口使作业失败。行情对照表落后时记录 `quote_check_lagging`，行情追平后再复查。
- `logs/tushare_option_concepts/` 下的 JSON 同时记录采集与独立检查结果，按 `run_id` 查 `receipts/` 内的逐任务回执。仅当生产采集与独立检查均通过时，完整作业返回 0。手动只读检查不产生采集回执。
- 首批回填和逐字段比对依据保存在本机 `research/experiments/tushare_new_20261228/p12/`。该目录保留 `boards.py`、`members.py`、`factor.py` 和 `p1.py` 下载的分片及清单。其 `load_*.py`、`audit_*.py` 和 `accept.py` 只用于该批次的导入和核对。常规日更不依赖该目录。
