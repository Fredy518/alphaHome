# v1.5.0 采集责任与运行核验

本版本处在生产交接前。这里只定义候选执行方式。笔记本的正式写入、两套观察、NAS 镜像、旧任务时间和评分继续沿用。上线顺序见[交接计划](unified-intake-1.5.md)。切库需人工批准，台式机原业务逻辑验证完整周期后才允许绑定候选任务。

## 责任如何分配

[JST Macrohistory](jst-macrohistory.md) 由海外版本组 `overseas/edition.jst` 每 30 天核验。沿用笔记本海外调度入口，限个人非商业使用。候选清单包含 451 个海外产品，JST 计作一个产品，不额外占用 237 个采集任务的名额。

[既有计划](../../alphahome/governance/plans.json)提供 52 个常规或专项任务的负责人。其余 185 个在[责任清单](../../alphahome/governance/ownership.json)中逐个列名。生成 v3 清单时按实际工厂注册表、目标和键核对，未分配、重名、越过手工或按需范围、无声明的同表写入都会失败。共享交易日历按内地七个交易所与 HKEX 划分。采集任务与触发分支分开统计，同一基金任务可能按多个时间窗口核对。

| 类别 | 任务数 | 边界 |
|---|---:|---|
| 已有安排 | 52 | 保留常设、专项、限期观察的区别。专项整包完成后方可确认其中的 RF |
| 新增候选自动 | 39 | 海外旧清单 37 项、发行方估值、美国 CPI 同比 |
| 批量 | 50 | 复用既有批量入口，未新开常设任务 |
| 条件触发 | 46 | 按证券变动、公告、交易日历或实际发布安排补采 |
| 周期维护 | 27 | 非交易日维护，独立核对是否需要刷新 |
| 按需 | 10 | 6 个 Wind、4 个本地文件任务，不自动消耗额度 |
| 仅手工 | 5 | 分钟线不自动全抓，MSCI 净收益日线暂停，保留旧数据 |
| 隔离 | 6 | 旧事件数据未通过时效核验，保留历史，恢复前复查来源 |
| 固定历史 | 2 | 停更 TED 和历史就业发布日期，仅供回溯 |

自动化责任分类不会把 237 项全部设为每日强制更新。港股日线没有对应注册任务，仍单列权限和覆盖缺口。港股基本资料不能代替行情。JKP 保留独立权限，固定教学样本不参与到期计算。

## 两种执行路径，共用一套运行记录

- 旧控制器通过 `Runner.phase` 使用已核对的原计划和专用处理函数。处理函数接收任务描述与业务日，遵守各自的交易日、授权、整包、数据版本和写后核查规则。原控制器尚未换绑时用 `intake-status` 只读解析已有回执，不重复采集。不能把收到的国内终态或美国版探测当成新发布。
- 新增 39 项通过 `Runner.poll` 和 `FactoryAdapter` 调用同一个 UnifiedTaskFactory。此轮新任务不会代替任何旧计划。两个入口都检查清单、部署、来源窗口、排他锁、尝试次数和完成状态。执行时只给一个部署指定一个本地状态目录。跨目录、跨主机、旧程序的互斥依赖正式交接时的唯一写入核验。
- 每次执行先登记 running，再保留逐次回执并原子更新最新状态。失败与成功分别留存。日内普通失败至少间隔 45 分钟再尝试一次，供应商内部已有的单请求重试不计入该次数。进程打断、提交不明和部分提交进入待核对，禁止自动推进。MSCI 六条净收益日线已经退出计划，其他来源的访问拒绝按各自契约处理。恢复时核对数据库、权限、缺口、回执和最后完整日期，归档旧状态，按批准的新绑定恢复，保留原失败记录。
- 未取得可信回读证据不得报为已核验。无拆股事件、发行方尚无新月报必须有对应程序明确说明。常规成功仅表示本轮覆盖检查完成，不能当作新增版本数。回放状态目录与生产目录隔离，离线回放不计入任何真实观察。
- 跨日天软财务按 D+1 上午执行、业务截止 D 日。天软自动使用限北京时间上午。金融收盘下游按登记的真实上游判断，重试后拒绝继续使用旧下游完成记录。

## 候选时钟与质量界限

| 上海时间 | 范围 | 判断依据 |
|---|---|---|
| 05:35 | 全球交易日历 | 前一自然日，15 个市场分别看日期 |
| 06:05 | CBOE、全球 ETF、标普全收益 | 最近完成的纽约交易日 |
| 06:15、06:30 | 全球指数、外汇、收益率和信用 | 截至前一自然日，各序列分开核验 |
| 07:15、07:20、07:25、07:30 | 政策及宏观发布、发行方估值、港股资料 | 按原始发布周期、上月末或本次快照，无新月报需有凭据 |
| 08:10 | 两条比特币价格 | UTC 已结束的整日 |
| 13:15 | Massive 行情、证券资料和拆并股 | 纽约自然日已跨日后的上一交易日。08:30 应列出待核的最新业务日 |
| 14:20、14:35 | 季度资料、年度回报 | 上次成功后分别间隔 7、30 天探测 |

时钟是最早检查时间。安装模板有额外补查时间，睡眠错过后允许追赶。日期计算不依赖沪市开市。具备纽约交易日或 UTC 自然日约束的日频表复核近 14 个自然日内逐日覆盖，拆股按事件处理。Massive 全市场快照低于 1,000 条或当期较前期异常缩减需核查。已有最大日期中间缺日时可在该窗口内按原有行情接口补采。跨窗口历史缺口不能仅靠 SMART 消除。

笔记本的 [三只美元 ETF 日更](etf-close.md) 只覆盖 URTH、PBUS、IDEV。交接时先停旧任务并核对末次回执，由 world_close 的同一项任务统一接管 45 只，禁止两端同时写入。

[17 张多序列表的 185 个标识](../../alphahome/governance/world_series.json)由已核实的证券及指标范围冻结，新增或消失的标识单列。其他来源的容许滞后天数见责任清单 lag 和 [时效判断](../../alphahome/governance/world.py)，FRED 经济面板按月、季、日分别处理。容许滞后是首轮告警阈值，不保证供应商准时，也不能替代逐值复核或历史可知日证明。

## 复跑和正式绑定

在候选环境执行，使用新的本地证据目录。只读盘点需要笔记本当前正式库的访问权。

```powershell
python -B -m alphahome.governance inventory --windows --logs $logs --observation $periods --released docs/architecture/entrypoint-inventory.json --out $evidence
python -B -m alphahome.governance intake --evidence $evidence --observation $periods --out "$state/intake.json"
python -B -m alphahome.governance intake-tick --baseline "$state/intake.json" --at "2026-12-31T08:30:00+08:00"
python -B -m scripts.validation.collection_acceptance --baseline "$state/intake.json" --evidence $evidence --out $audit
python -B -m scripts.validation.collection_replay --baseline "$state/intake.json" --out $replay
python -B -m alphahome.governance intake-status --baseline "$state/intake.json" --day $day --factory "close=$markets" --factory "financial=$finance" --us $french --overseas $scheduler --ledger $lastSuccess --out $result
```

上面最后一步可选传入 `--journal` 关联新生产任务。新旧来源分别核验，缺少的回执列为 unseen，是否到期由独立计划判定。只有正式交接后的绑定核实、独立预期与真实回执均齐全，才使用 `intake-report` 验收。

测试用 `AH_INTAKE_TEST_MANIFEST` 指向 v3 清单，运行 `tests/integration/test_collection_isolated.py`。公开源测试另需 `AH_INTAKE_PUBLIC_TASKS` 显式指定逗号分隔的允许任务和 `AH_INTAKE_PUBLIC_PROBE` 新输出文件；ETF 还需 `AH_INTAKE_ETF_SEED` 指向真实重叠日的 day、values 映射，每个标识包含收盘和复权收盘。临时 PostgreSQL 仅监听回环，按次生成凭据。不得自动重试被供应商明确拒绝的访问。

历史补缺测试使用 `python -B -m scripts.validation.collection_recovery --baseline "$state/intake.json" --out $newFile`。脚本通过只读快照把美股的固定历史区间和港股基本资料导出到本机临时目录，随后仅在临时集群内移除部分键。测试替换供应商响应与纽约截止日，其余环节走采集器、写入和回读。按业务字段双向差集验收，排除系统写入时间，临时样本在退出时清理。历史回放不能证明上游今日授权和当期覆盖。

[安装模板](../../scripts/production/register_collection.ps1)默认仅打印时间，不注册。正式交接后由操作者在台式机生成并核准 collection-binding.json，包含 root、deployment、baseline、identity、handover_receipt、recovery_point，以及 handover_approved、prior_cycle_verified、single_writer 三项真实证明。identity 采用当前项目 `host_binding(project, scope="collection")`，另传整份绑定的 fingerprint。生产模板校验 DeskPC-2110、解释器、代码、数据库身份和已验收的本地 alphadb 连接，拒绝覆盖旧任务。目前模板使用已登录用户上下文，尚须实测重启、未登录场景和错过窗口。未提供 `-Install` 不写入系统。
