# AlphaHome fundpos engine

`packages/fundpos` 是 AlphaHome 内部维护的公募基金仓位测算引擎。它负责申万一级行业、
港股、转债、普通债券和非权益仓位的估算、验证与 `fundpos` schema 入库。

该子包使用 Python 3.12 和独立 `uv.lock`，避免与 AlphaHome 主环境的 Python 3.13、
pandas 3 及求解器依赖相互污染。生产编排入口位于
`scripts/production/fundpos/run_fundpos_daily.py`，不得从其他仓库直接导入或执行代码。

生产配置为 `config/v3.toml`。固定 110 只范围保存在
`resources/universe/pilot_110.parquet`；可变补充证据位于
`../../logs/fundpos-engine/supplements`，首次部署由 AlphaHome 的状态初始化命令从带哈希
的版本种子创建。行情和基金原始数据继续从 AlphaDB 只读获取。

```powershell
uv sync --frozen
uv run --frozen pytest
uv run --frozen fundpos estimate --config config/v3.toml `
  --family convertible_dominant --scope v3-pilot --date latest
```

数据库迁移只由显式 `db-migrate --plan/--apply` 执行。生产链为“估算冻结 Parquet →
事务入库 → 数据库勾稽 → 可选发布”。AlphaDB `fundpos` schema 是结果、诊断和证据的
唯一维护与消费层；定时任务不生成 Excel、HTML 或 JSON 业务报表。Parquet 只用于入库
前的不可变审计、幂等校验与故障恢复，不作为下游数据接口。

`report` 命令仅保留为人工显式调用的临时 HTML 检视工具，产物可随时删除，也不参与
生产验收。需要表格文件时，应从数据库按指定运行版本临时导出，不维护第二份结果。

## 复用、勾稽与发布

`ingest` 回执中的 `requested_run_id` 来自请求快照，`run_id` 是实际落库的运行。复用身份包含估值日、信息截止、模型与验证协议、配置及输入版本、前序状态、冻结范围和产品范围。产品范围的摘要由主产品代码、代表份额、分类组成。旧逻辑键的运行仍可复用，条件是能核对到相同身份与范围。每次复用前比对个基估算、个基敞口、组合估算、组合敞口和情景敞口的键与值。有差异时保留原记录并报错。

`reconcile --run <目录> --run-id <实际落库ID>` 用已登记的请求证据找到实际运行，并核对调用方传入的 ID。生产编排将两种 ID 同时写入回执，日更观察账本使用实际运行 ID。`publish --run <目录> --run-id <实际落库ID>` 可发布已经入库的结果，以独立只读勾稽复查身份和产品范围。

发布要求验证与结果属于同一个模型版本和范围。发布和撤销使用同一个发布键的事务锁，包括该键尚无任何记录的首次发布。同一运行和验证重复提交通常返回 `reused`，`is_current` 表示本次事务观察到的指针。较早的估值与信息截止不会覆盖较新发布；同日同截止按运行生成时间和 ID 排序。历史运行重试保留历史状态，正式回退走已存在的撤销流程。并发未取得日更进程锁的尝试单独留存回执，`latest.json` 由持锁进程更新。

发布键的模型族和范围绑定保留至撤销之后。所有历史版本均撤销时，新模型或新范围仍需另用发布键。组合汇总的日期须与运行一致，组合键须与运行日期和分类一致。发布和撤销回退都会检查已落库的数据。

固收+和转债主导的情景文件按主产品、代表份额、估值日和主情景核对。模型输出含完整资产向量时，逐情景检查模型定义的资产集合、有限数值和声明数量，并核对主情景与估算及内部权重。旧版精简情景须包含可识别的核心敞口。没有原始文件时保留证据缺口，不能仅凭产品数和日期匹配移用其他运行的结果。

部署时按现有验收流程重建 FundPos wheel，并核对发布的运行清单和 Git 版本。此前冻结版本的同 ID 影子运行仍可走原勾稽接口，跨 ID 复用和生产发布依赖新版回执。代码更新不自动切换生产解释器或运行计划。

隔离验收从 AlphaHome 根目录运行，下列入口使用一次性本机 PostgreSQL 和 FundPos 独立解释器。

```powershell
$env:ALPHAHOME_TEST_TEMP_PG = "1"
python -m pytest tests/integration/test_fundpos_publication_isolated.py -q
```
