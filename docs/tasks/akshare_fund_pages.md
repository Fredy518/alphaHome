# 公募基金概况与费率的常规更新

注册任务 `akshare_fund_overview_em` 和 `akshare_fund_fee_em` 默认使用统一的页面核验、退避和按月续传流程。通过 GUI 或生产采集入口创建任务即可生效，无须注入一次性恢复脚本。

## 费率解析与后端代码

费用按栏目解析。同一栏目明确标注“暂无数据”时，仅该项记为源站缺项，其余有效栏目继续保存。栏目损坏、未知页面或错误基金身份记为解析/页面异常，不当作源站无数据，也不填成零费率。

以下是允许核验的后端映射候选，每次实际抓取后端费率页，都必须从两端当前概况页确认相同的前后端代码对和基金全称；核验不通过就记录异常，不能直接套用表中映射。

| 后端代码 | 前端代码 |
| --- | --- |
| 006050 | 006049 |
| 051011 | 050011 |
| 100036 | 100035 |
| 519681 | 519680 |
| 519994 | 519995 |
| 519996 | 519997 |

后端代码默认采集“申购费率（后端）”、赎回费率和共享运作费用，不复制前端申购费率。显式选择前端指标时，已知后端代码也会转换到后端指标。按年列示的持有条件保留原文，不把一年近似成 365 天。费率行的 `raw_json._source` 保存页面摘要、实际观测时间，以及映射两端的概况页证据。

## 原始页面与独立缺项记录

默认目录为仓库下 `artifacts/fund_page_updates/YYYY-MM/fund_fee_em/`，概况任务使用同级 `fund_overview_em/`：

- `*.html.gz`：按请求类型、基金代码、SHA-256 保存原始页面。
- `observations.jsonl`：通过核验的页面、可用栏目、缺项和映射证据。
- `source_gaps.jsonl`：追加式逐项记录，包含月份、快照锚点、实际观测时间、状态、原因和原始页面摘要。相同业务键以最后一条为准。
- `collection_events.jsonl`：单页异常、限流退避、访问限制和调速事件。

缺项状态区分 `source_empty_page`（整页空模板）、`source_explicit_no_data`（该栏明确暂无数据）、`source_section_absent`（未列该栏目）。`page_error` 和 `parser_error` 是仍需排查的异常，不是已确认的源站缺项。后来取得数据会记录 `available`，撤销旧缺项判断；该记录不证明数据已入库，仍以数据库业务键决定是否续传。

SMART 更新先查当月数据库业务键，再跳过当月有完整原始页面、匹配解析版本的源站缺项。缺页、摘要不符、旧版本或损坏记录不能用于跳过。下个月自动重新采集。只含已确认缺项的结果返回带原因的 `expected_no_data`；出现页面或解析异常时继续其他基金，最终结果保留 `partial_success`/`error`。生产采集回执保留缺项分类数、同月跳过数和记录文件位置，不能用“完成核对”冒充“费率全有数据”。

月度 `snapshot_date` 是批次锚点；实际已知时间取页面 `observed_at`，不能据此倒推严格历史费率。

## 续传与重新核验

任务配置项（传给 `UnifiedTaskFactory.create_task_instance(..., task_config=...)`）：

- `fund_codes`：限制基金范围；未提供时按常规有效基金池生成。
- `retry_source_gaps: true`：重查已确认源站缺项，已入库业务键仍跳过。
- `force_refresh: true`：重新采集所选范围，包括已入库键；沿用现有强制刷新日期规则。
- `page_evidence_dir`：自定义证据目录；改目录不会自动继承旧目录的缺项记录。

正常采集默认单路，1.25 秒起步，稳定后最低 0.75 秒。概况与费率任务在同一采集批次内共享节奏、退避和访问停止状态，避免两任务叠加请求。429/514 等限流遵守至少 15 分钟退避及更长的 Retry-After；验证页、401/403/407 停止访问，状态保持到本批次结束。退避可以响应停止信号。独立批次或进程间不共享限流状态，不应重复启动同一批采集。

测试：`python -m pytest tests/unit/test_eastmoney_fund_pages.py tests/unit/test_akshare_fund_fee_tasks.py tests/unit/test_adaptive_fund_pages.py tests/unit/test_fund_page_updates.py tests/unit/test_collection_receipts.py tests/unit/test_data_collection_required_inputs.py -q`。
