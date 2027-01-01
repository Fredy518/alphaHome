# 日线清理和缺口回填

## Massive 美股

`massive_stock_us_daily` 在解析分组行情和回放数据时按完整代码过滤测试证券，写入前再次检查。过滤后单日低于配置的最小记录数、某日只剩测试证券或发现旧测试符号已被正式证券复用时，停止整日替换。不要按子串、正则模式或证券主表缺失直接删除，`TEST` 是保留样本。

`equity_test_issues.REVIEWED` 固定已核实的 48 个符号，包含已退出目录的代码。近七天的自动采集另读 [Nasdaq 全市场目录](https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt)，只使用有效日期附近的 Test Issue=Y。目录不可用时记录告警并继续执行固定清单。新增测试代码若未进清单且目录刷新失败，可能需要补查。长期回填或发现符号复用前需重核历史身份和适用日期。

本次历史核查覆盖 2024-09-30 至 2026-12-30。补充证据包括 [ZFZZT 历史目录](https://github.com/datasets/nasdaq-listings/blob/441144e6fb2d57675450bfca8cecf57fb9ac754d/data/nasdaq-listed-symbols.csv)、[MIAX 测试证券表](https://www.sec.gov/Archives/edgar/vprr/2401/24010774.pdf#page=313)、[CTA 测试安排](https://www.ctaplan.com/publicdocs/ctaplan/CTA_Round_Lot_Changes_FAQ.pdf#page=4)、[CQS 测试代码](https://www.nyse.com/publicdocs/ctaplan/notifications/trader-update/cqs_output_spec.pdf#page=75)、[ZTST 专项通知](https://www.nyse.com/publicdocs/ctaplan/notifications/trader-update/CTS_CQS%20%20NEW%20DEDICATED%20TEST%20SYMBOL_09102015.pdf) 和 [TXSE 通知](https://www.txse.com/alerts/0d799055-c8c3-42e5-ad40-76096983aea6)。核实证券身份、检查正式证券目录有无冲突并保留原始行后，才能在授权日期内按精确主键清理。

## 境内行情

### 2027-01-01 历史补录的来源例外

同一研究视图内包含按日期核定的多来源历史。使用 [指数历史核对 SQL](../../scripts/maintenance/index_history_audit.sql) 查询本批键、实际来源、发布日期标记、相邻收盘收益及跨缺口标记。该脚本只读。底表沿用既有列结构，不能仅凭表的 schema 推断每一行的供应商。来源标记描述此次补录，后续历史重刷需对照更正后的版本。

- `000847.SH` 和 `000853.SH` 的早期区间采用天软未复权日线。成交股数除以 100、金额元除以 1000，分别转换为手和千元。两段在原起点之后分别与既有行情比对 31 和 34 个交易日。
- `399402.SZ`、`399404.SZ`、`399670.SZ` 的发布前序列以及 `399298.SZ`、`399299.SZ`、`399302.SZ`、`399296.SZ` 的基日点位来自[国证指数网历史行情](https://www.cnindex.com.cn/module/index-detail.html?indexCode=399296)。这些日期只有收盘点位。保留空开高低、量额和技术因子，不用收盘价复制整根 K 线。两类外部补充区间均只在段内相邻观测之间计算昨收、涨跌额和百分比，首日留空。
- 收盘冲突的日期逐一记录在核对 SQL 中。深市以指数编制方行情核定。沪市以天软佐证两个 Tushare 候选值。个股以原面值日线入库，沪股先比对当期面值，深股结合[当时的涨跌幅制度](https://www.szse.cn/aboutus/sse/documents/P020180328485825173419.pdf)与相邻日核验。
- 历史更正可能使既存下一日的 `pre_close` 与上一行收盘不一致。复核历史指数收益应比较 `stored_pct` 与 `close_to_close_pct`（单位均为百分数）。`intervening_session` 为真时，该区间不可直接视为单日。个股涉及除权，不能套用指数的相邻收盘算法。

### 取数口径

2027 年 1 月 1 日的昨收复核涉及 11 个指数的 371 个原始差异及 62 个联动日期。核对时优先确定前后两日的收盘，再按同一市场日历检查前一观测是否为上一交易日。深市按国证发布点位核对，半个末位单位以内保留较高精度。沪市对照天软与 Tushare 普通日线。后续修正了 74 个收盘点位，先前批次的来源标记仍描述原始补录。新结果应以复核后的收盘为准。

在 AlphaDB 运行 [昨收与收益逐键检查](../../scripts/maintenance/index_return_links_audit.sql)，正常返回 433 行且每行 `passed` 为真。百分比收益以收盘差额除以前收乘 100，按十进制保留六位。年、月收益直接按相邻期末的收盘点位计算，避免逐日四舍五入误差积累。跨缺口只报告区间收益。此约定只用于本批指数，不适用于直接拼接个股除权日。

`scripts.maintenance.index_return_links` 仅用于有原件、来源核验和逐键清单的专项维护。调用方持有事务并先演练恢复，收盘修正须同时检查下一条记录。历史全量重采后应重新执行只读复核。本轮未改变自动采集时间或上游供应商的技术指标定义。

研究端沿用 `rawdata.index_factor_pro` 和 `rawdata.stock_daily`，按 `(ts_code, trade_date)` 查询。历史目录只用于提出覆盖疑点。退役本地文件不能证明数据库发生过删除。交易日历缺口也不等于存在成交。

- 指数优先取 `idx_factor_pro`。核对 `index_daily`、相同代码的库内重叠区间和收盘点位。仅普通日线有记录时允许保留其真实点位，`pct_chg` 映射为 `pct_change`，`vol` 映射为 `volume`。缺少的技术因子、开高低及量额保持 NULL。两接口收盘差超过 0.01 点且超过万分之一时暂存复核。量额或开高低明显冲突时不拼接两组行情。
- 查询历史区间需检查来源清单的 `pre_release` 和 `close_only`。前者按指数发布日期标识回溯点位，不能据此假设当时已可交易或实收。后者禁止用于依赖开盘、日内高低价的计算。完整性检查应按所需字段执行，不能用 0 填空。
- 股票按单股与全市场日期两种请求核实，要求本地复权因子存在，检查已有收盘价证据。原始日线保留供应商历史计量口径。早期面值和成交单位特殊，不能直接按现代成交均价公式推算，更不能对价格和复权因子重复调整。北交所换码先按 `stock_code_mapping` 和人工代码映射核验旧码，避免重复计入同一证券。
- 不用近似标的代替通达信专用指标，不把沪市 B 股引入既有 A 股样本。

### 维护入口

`scripts.maintenance.quote_history` 供经核查的维护批次使用。采样、来源判断和授权清单独立保存。它不注册调度或变更数据库结构。对受控连接调用 `stage(cursor, table, root, entry)`，按表收集结果传给 `repair(cursor, staged)`，先回滚演练，核对后再执行提交。提交后从新连接重新暂存并执行 `verify` 核对研究视图。暂存、修复和验证由调用者管理事务。

每张表的 `entry` 包含 `parts` 和 `scope`。分片包含相对文件名 `file`、`sha256`、来源及行数。数据是带表头的 gzip CSV，以目标表去掉 `update_time` 后的物理列序排列。`scope` 为条数、证券数及起止日期，字段为 `count`、`symbols`、`start`、`end`。出现重复、已存在主键、校验和不符、无效价格或读回不一致即中止。再次执行时先按当前实库重建缺键清单。

回退前须逐键比对归档与现值，只撤销本批新增且业务字段仍完全一致的行。已有后续修订的键单列复核。美股原件按整行 COPY 归档，先在临时表验证类型、键和摘要，再在无冲突时恢复。
