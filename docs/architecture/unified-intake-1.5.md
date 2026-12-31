# AlphaHome 1.5 采集切换前的核验

当前代码支持登记、预览、隔离回放与回执核对。任何一项检查都没有变更生产主库、赋予写权限、安装排程或触发正式发布的能力。切库前保留已部署的观察版本和首报结果。新候选的文件、配置、数据和回执单独存放。

## 1. 固定旧端责任

在干净代码和锁定环境中使用 v1.4 的只读盘点入口。`$inventory` 是新的本机证据目录，`$periods` 是已登记观察程序的周期定义文件，`$logs` 来自真实运行目录。治理入口检查本机正式库身份，不能把候选库冒充正式库。

```powershell
python -m alphahome.governance inventory --windows --logs $logs --observation $periods --released docs/architecture/entrypoint-inventory.json --out $inventory
python -m alphahome.governance intake --evidence $inventory --observation $periods --out $baseline
python -m alphahome.governance intake-plan pit --baseline $baseline --day $day
python -m alphahome.governance intake-plan overseas --baseline $baseline --day $day --ledger $ledger
```

`$day` 取北京时间自然日，格式为 YYYY-MM-DD。`$ledger` 指向已验收的海外 last_success.json。采集目录按数据集、业务任务及触发阶段分别统计。观察清单只解析字面量，依赖顺序来自经过验证的计划。收盘和次日复核分别计数。基金 3 个窗口会访问同一目标，须按目标串行。基金池只把上个交易日作为 SMART 写入范围上限，源程序可以读取相邻交易日做对照。美国基线和 French 扩展分开，RF_1M 只在整包发布分支中登记，教学样本保持固定，JKP 维持独立许可范围。

`intake.json` 中的 baseline 绑定配置、任务入口、分支清单、时间规则与产品元数据。跨机对账另核实际入口文件与解释器、目标角色、库身份、权限、交易日历、数据和版本。任务登记不等于部署成功，旧程序直接执行时仍须核查是否存在旁路写入。未识别的启用任务、缺少的常设入口、重复目标或观察范围漂移均需处置，不能据此直接安装任务。

## 2. 隔离核验

第一批使用 Kenneth French 14 份原件。脚本 `scripts.validation.intake_rehearsal.rehearse` 只接受专用测试集群、库名和端口，拒绝自动提交。调用者在本机注入连接工厂、清单和单独的归档目录。测试覆盖缺件、完整回读、锁竞争、旧 RF 日期和单位、单个历史月份修订、FRED 旧时点可见性与事务回滚。生产环境不使用此入口。

旧镜像的表标识和跟踪触发器依赖原集群。迁移预演保留完整归档，恢复至独立测试库时单独排除经核对的旧跟踪对象。正式换源需在旧端停止写入、在途事务完成和末次全量核验后，在台式机重新建立跟踪基线。严禁用隔离回放结果代替真实镜像核验。

## 3. 验收回执

```powershell
python -m alphahome.governance intake-report --baseline $baseline --records $receipts --day $day --out $reports
```

由调度与验收端提供独立于结果的计划清单。下列字段用于对账，详见 [测试样例](../../tests/unit/test_intake_handover.py)。本工具只做核对，不签发生产许可。

| 输入 | 含义 |
|---|---|
| baseline、deployment | 冻结清单摘要和部署标识。每条绑定及执行回执必须属于同一部署 |
| bindings | 按分支 ID 提供 bound、single_writer、legacy_guard、compared、recovery 和 evidence。每项都要有独立验证证据 |
| calendar | 预期应运行的 id、business_date、due_at、deadline。每个分支和业务日期一项 |
| runs | 分支 id、deployment、mode、business_date、finished_at、status、evidence。时间须带时区。生产和回放分别用 production 和 replay |
| not_due | 本期无义务的分支登记 reason、next_check 和 evidence。仅允许 not_due 与 condition_absent |
| release_day | 正式发布当日。未发布时留空，禁止用预演日替代 |

1. 运营方在开放生产前逐一核对证据。采集和下游分别报告已绑定数与总数。预演结果不得写入生产回执。未提交、提交未核对或状态不明均阻止通过。
2. 同一义务多次尝试只计一次。首次是否准时、最后状态与补跑时间分别记录。无变化检查不增加发布版本数。零到期时完成率为空。
3. 发布日为第 0 天。上线前应将命令绑定到台式机的独立核验调度，并确认计划覆盖日历、离线恢复和自然到期的回执采集。第 35 天或其后首次执行保留 day35.json，之后复核只追加历史和更新 latest.json。离线补报保留延迟天数。未自然触发的分支进入月检。

## 4. 正式切换的人工确认点

报告中需列明两套原观察结果、旧端与候选端最后成功批次、未解决差异、目标环境独立运行证明、恢复点、NAS 源身份、预计停写时长和最迟撤回时刻。用户确认后方可封住旧写入。首笔前撤回时保留原端独占写入，首笔后撤回须先封住新端、反向补差、核对唯一写入和镜像。确认新端按原逻辑走通一个业务周期后才能分批切换统一采集入口。

## 5. 定期核查与争议字段的研究口径

将以下只读步骤接入候选版月度审查脚本 `scripts/validation/governance_review.py`。沿用该脚本的基线验证、运行锁和月度回执。部署时按实际生产端重新核实连接身份与对象清单。本次不改在运行的观察程序和计划任务。

| 产物 | 核查范围 | 解释 |
|---|---|---|
| quality-coverage.json | 根据当期目录逐对象检查责任、注册键列、日期列和唯一索引，列出缺失目标 | 完成清点不代表数据正确 |
| quality-sample.json | 对有小数或浮点列、非基础设施的普通表和物化视图做每月轮换的页抽样，每个对象最多 256 行。逐列计数 NaN 和正负无穷，常规 NULL 不计入 | 每条查询最多 2 秒，60 秒后停止发起新抽检。空样本、失败和延期分别列示。抽样受物理布局影响，不能外推全表异常率 |
| review.json | 汇总上述两项及原有回执 | completed.json 仅表示该月审查程序执行结束。待核对象需继续核查业务日期、单位、版本和对下游的影响 |

对同一业务键的争议数值调用 `alphahome.governance.quality_review.field_decision`。证据提供者应先核对原件、时间、独立来源身份、单位和精度。传入同一供应商至少两份不同回执及同口径的外部证据，按精确十进制数比较。别名、同源转载和独立回执由调用端辨别。重复的回执号只计一次，出现冲突或缺少可比证据时返回空研究值和原因。保留来源、原始回执、旧值快照、差异及审核结论。任何数据改写须另走有明确范围和回退点的修订流程，月检无写入权限。

研究取数须绑定已审核的业务键和内容版本。未决字段留空并附原因，依赖这些字段的计算暂停，其他字段照常可用。内容再次变化后，原结论失效。财报按可知时间保留各有效版本，不以最新重述回写历史时点。低频数据按披露周期核查。交易日行情先区分市场尚未结算、上游未返回和真实缺口，严禁以前值补空。

## 6. 财务收盘故障隔离

v2 交接清单把执行顺序和实际取数分开。`upstream_phases` 保留调度顺序，`upstream_obligations` 列出本轮真正需要成功的前置任务。按同一个收盘业务日核对前置回执，周五因子截面日另由因子入口确定。每个任务保留外部依赖的原有准入检查，例如 P 因子的证券信息和历史行业分类。旧清单继续作为历史证据，候选验收需在新目录用第一节的 intake 命令生成 v2 清单。

### 日常更新如何处理失败

采集器仍如实记录所有必需任务的失败。候选版日常更新只对清单内的 9 项财务采集和有完整计划回执的本组 PIT 计算缩小阻断范围。核对运行 ID、目标库标识、终态回执、当次选定任务、失败清单、注册实现、数据库视图来源及依赖图摘要。任务不全、重复、取消、提交不明、路由变化或无法判断原因时保留原有阻断。其他尚未核准的领域沿用原规则。

注册任务的依赖来自 registry 的 inputs、requires、输出表生产者和 rawdata 视图的物理来源。日常更新在原计划选定的范围内提交可执行子集，结果分别列出 isolated_failures、eligible_task_names 和 blocked_tasks。未到期任务不会因此提前启动。任何失败均不计整批成功，也不会触发仅限全成功的即时镜像请求。

| 发生故障的来源 | 收盘暂停任务 | 仍须注意 |
|---|---|---|
| 天软财务扩展 | 暂停两源对照和依赖天软证据的晚修订确认 | 当期 10 项计算没有直接或传递读取该表，今后新增消费者按登记依赖重新判定 |
| 利润表或业绩预告 | 利润 PIT、财务指标、P、G、利润视图 | 业绩预告与正式报告由同一个利润 PIT 任务处理 |
| 资产负债表 | 资产负债 PIT、财务指标、P、G、资产负债视图 | 快报同时影响利润及资产负债两条路径 |
| 现金流量表 | 现金流 PIT 和现金流视图 | 现有 P/G 所用指标不读现金流量表 |
| 股东增减持 | 股东增减持周视图 | 保留独立三表更新 |

终态校验与日常更新分开运行。若上游补跑晚于下游最后一份回执，交接验收保留其原始状态，同时把下游有效状态标为 blocked，直到补齐下游复核。重放不得当作自然运行，不能用不完整的批次通过切库验收。

### 可重复验收

在候选工作树中，使用原财务收盘终态 JSON、北京时间业务日和新的输出目录。第一条命令只输出候选判断，第二条按独立预期穷举 512 种采集结果，并比对代码声明。加上 `--check-local` 还将校验回执目标与本机 AlphaDB 身份，以只读事务核对数据库对象来源。两条命令均不执行采集、计算、发布或计分。

```powershell
python -m alphahome.governance intake-replay --receipt $receipt --day $day
python -m scripts.validation.financial_isolation --baseline $baseline --receipt $receipt --day $day --out $newFolder --check-local
```

清单与图摘要变更后需重新验收。上线前继续使用冻结观察版本，不改写既有回执。
