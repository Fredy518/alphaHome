# AlphaHome 1.4 数据管理与运行手册

## 先判断哪份结果可用

1. 打开受控运行目录的 `last/report.html`。先看业务截止日、报告完成时间、各组状态与实际可用日期。日历只使用上交所日历，休市日保留上次报告。
2. 对照 `last/settle.html` 与 `history/YYYY-MM-DD/report.json`。晨报首份存档保留。日间复验不把补齐的数据当作早晨已经到达。未生成、误日、迟到、校验未通过和未到发布期要区分。
3. 通过本机离线目录搜索任务、字段、单位、表和视图上游。库内已有且口径相同的范围从 AlphaDB 取。查询示例用于核对实库，包含占位符，按驱动参数传日期。原表直读不会自动过滤未通过质量验收的修订。
4. 需要固定版本时保存数据组、业务日期、版本号与 release 摘要。用 `load_release` 验证目录、内容哈希和分片完整性，再用 `release_sql` 在只读 AlphaDB 会话中按表定义回放已归档字段。必须固定同一个依赖组的版本，不能分别挑选 P 和 G 的最大日期。
5. 处于 blocked、error 或未获得回执时，不将新值当作通过。上次可信结果仍可按指定版本读取。若无可用旧版，应显示缺口。历史公开日重建与系统首收回放是两种能力。

## 内部设计

- `alphahome/governance/registry.json` 固定任务标识、目标、主键、日期、频率和依赖。工厂和配方注册表是执行事实。每次候选发布校验清单与注册结果。
- `plans.json` 管理命名计划和核心字段投影。GUI 的“生产计划”、命令行预览和 Windows 运行入口都调用同一解析函数。原手工入口保留，尚未交接的计划只做预览，禁止把整个 GUI 列表设为无人值守任务。
- `docs/architecture/field-semantics.csv` 维护人工审核的业务含义、单位和边界。实库列定义、索引和视图依赖由 PostgreSQL 读取。语义为空的列不推断为已核实。
- `inventory.py`、`coverage.py`、`precision.py` 核对实库、执行证据和精度。`catalog.py` 输出离线页面、CSV 和 JSON。`lifecycle.py` 导出责任、更新类别、待核项和结构差异。
- `verification.py`、`acceptance.py` 核对当天关键样本、近 90 天财务投影、周五 P/G 回执和宏观及海外版本。现有领域程序继续负责完整计算。通过此处的投影复核不能外推至任意字段、任意历史时点。
- `vault.py` 按键分块保存内容。相同数据复用旧块。已验收发布按组切换指针，文件写入与数据库提交分别留证。首次留存以前被覆盖的值不能通过新建档案追回。独立备份责任不变。
- `morning.py` 组织只读核验、补缺和回执。`operation.py` 绑定代码、解释器、主机、配置和数据库身份。运行目录保存专用证据，不向 Git 传送配置、业务原件、个人路径或生产回执。

## 可复现入口

从完整源码目录和匹配的锁定环境运行。部署时须保留 scripts、docs、pyproject.toml 和 uv.lock。以下日期仅作演示。最初两条命令离线验证计划，其余命令按已有本机数据或验收回执执行。

```powershell
python -m alphahome.governance plan preopen --cutoff 2026-12-30 --out plan.json
python -m alphahome.governance verify-plan plan.json
$base = Join-Path $HOME '.alphahome\governance'
$baseline = Join-Path $base ("inventory-" + (Get-Date -Format yyyyMMdd-HHmmss))
$rehearsal = Join-Path $base 'isolated-audit'
python -m alphahome.governance inventory --out $baseline --windows
python -m alphahome.governance catalog --evidence $baseline --out "$baseline\catalog"
python -m alphahome.governance lifecycle --evidence $baseline --catalog "$baseline\catalog" --out "$baseline\lifecycle"
python -m alphahome.governance audit --cutoff 2026-12-30 --out $rehearsal
python -m alphahome.governance replay --vault "$rehearsal\vault" --group pg --period 2026-12-25
## 已绑定的晨报状态目录由本机维护者指定
python -m alphahome.governance observe --state $state --start 2026-12-31 --end 2027-01-07
```

`inventory` 适用于已有 AlphaDB 和历史回执的本机环境。它读取 PostgreSQL 目录、业务表统计、特征检查点和任务回执，使用一个新的输出目录。默认不读取 Windows 任务。已有日志保存在别处时用 `--logs` 传入日志根目录。限时计划可通过 `--observation` 提供包含任务名的本地列表文件。输出的 `catalog/index.html` 可离线检索。缺少海外目录或相应读取权限时查看 `inventory/summary.json` 中的 `unavailable_inventories`。输出仅供本机使用。

字典中的财务三表查询按 `greatest(ann_date, f_ann_date)` 和合并报表 `report_type = 1` 限定。日历只取 SSE，美国短债只取 RF_1M。查询指定日的可见事件与查询某日以前各报告期的最后版本需要不同的 SQL。公开日与系统收到时间分别核对。

`audit` 按本地当前保留数据重建核验，不改业务库。演练目录与正式排程的绑定目录必须分开。未提供同日停牌证据、缺少历史批次或其他硬检查失败时，相关组会被阻断并返回非零状态。仅回放已发布的组和日期。观察命令只接受已到日期，必须包含完整交易日历。用 `--prior` 指向旧的 lifecycle 输出复核结构变更。

## 绑定与预检

先在独立源码副本中安装锁定环境，保留旧版本和原排程。日常配置仅支持本机 5432 端口的 alphadb 主库。绑定会记录运行身份、源码与数据库摘要，凭据仍由现有配置管理。以下示例只创建本机绑定和预览，既不注册任务也不采集。

```powershell
$root = (Get-Location).Path
$runtime = Split-Path (Split-Path (Get-Command python).Source)
$state = Join-Path $HOME '.alphahome\governance\morning-1.4'
$launch = Join-Path $root 'scripts\governance\launch.py'
$digest = (& "$runtime\Scripts\python.exe" -B -I -X utf8 $launch --state $state --bind | Select-Object -Last 1)
if ($LASTEXITCODE -ne 0 -or $digest -notmatch '^[a-f0-9]{64}$') { throw 'Binding failed' }
& .\scripts\governance\register.ps1 -Runtime $runtime -StateRoot $state -Binding $digest -Mode Preview
```

首次绑定后应保留摘要。已有绑定不能通过重复执行 `--bind` 覆盖。先排查并移交同范围的旧任务，确认只读演练、恢复测试和供应商权限满足要求，再使用 `-Mode Install`。宏观需单独的状态目录，在绑定和预演时指定 `--scope macro`，并在登记时指定 `-Scope macro`。若任何现有排程依赖旧代码，只升级源码不会替换它的绑定。

## 排程和恢复

| 时间 | 任务 | 处理边界 |
|---|---|---|
| 03:35 | macro | 对上一自然日及近期窗口核对中美国债、DR007 和 CPI，国债补缺与利差视图原子更新 |
| 04:40 | early | 上个交易日基金行情、复权、份额和净值，仅补缺 |
| 05:25 | repair | 缺失范围再查，双次分页核对迟到净值 |
| 08:15 | report | 开始晨检，目标 08:30 前完成 |
| 08:32 | heartbeat | 复核本次晨报是否存在和准时 |
| 09:05 | 现有基金池专项 | 独立执行原流程，保留原有专项回执 |
| 11:32 | settle | 复核各组及基金池执行与入库日期 |

清晨计划 preopen 包括四项基金补缺和一项只读停牌核对。按有效上市日、退市日与换码日核对沪深北集合。只对当日缺日线的证券查询天软 127 表，最多 64 只。停牌需覆盖开盘至收盘。已核实的同一日、同一证券集合复用原件。源不可用或不能解释的缺口会阻断日线及天软对照。不会向行情表补造停牌记录。早报和日间复验只读取本机档案。

宏观使用包含 akshare 可选依赖的独立锁定环境、独立目录与专用绑定。先以 launch.py 的 --scope macro --bind 建立身份，再以 --action macro-preview 只读预演。核对三组版本后，register.ps1 的 -Scope macro 仅管理该任务。原五个任务仍由各自的原构建管理。宏观写入窗口为 03:30 至 04:10，使用自然日，保留银行间市场工作周末。CPI 仅比对近期 116 天，利率比对 21 天。每组独立双次核对、登记原件、留存改前快照，遇到历史差异、缺期限或不稳定结果即隔离该组。国债新增与刷新同一事务，先后核对日期、两国十年期限、利差和缺值。若需撤回，先停止对应排程，对比当前分区与 verified.json 的摘要，保留后续新修订。原始修订不能以新值覆盖旧值，须另行复核。

验收期用 scripts.validation.governance_scorecard 在独立运行目录冻结每个交易日预期范围。首次晨报和日间补验单独记账。scripts.validation.governance_fault_matrix 只在临时目录演练发布协议，不能用作交易日回执。

基金净值缺项逐只显示历史公告滞后、定期开放、跨境等核查方向。过去一个月的披露规律和产品名称均不足以豁免缺失。净值公告日不得早于净值日或晚于数据库核查日。停牌、基金、指数的明细留在各次 runs 下，不能把晚间或事后补验写回首次晨报。

清晨处理每组前，逐条检查该组未决的 pending 回执。以独立快照核对目标身份、交易日与完整候选内容。只有完全匹配才补记 recovered_by_readback，同时保留原回执。不能确认时隔离该组，暂不执行下一次写入。

新增任务使用有限权限交互账户，依赖本机已登录且可运行。清晨写入窗口外不补跑写任务。只读检查可在错过触发后补做。时限按实际完成时间判断。早间增量与 09:05 原程序共用基金池互斥标识，09:05 原有 SMART 仍可执行其复查与修订。不得同时启用第二套同范围排程。

**异常处理。** 先看 `attempts`、`errors`、`runs` 和专项原始回执。补缺任务只处理已存在的表，遇到错误日期、重复键、版本冲突或异常规模即保留证据。净值两种分页必须一致。相同日期原记录有差异时列入核对，不批准用新空值冲掉有效值。近期稳定产品清单是异常筛查依据，定开、FOF、QDII 等迟披露产品需逐项复核，不按缺数填零。

**接管和回退。** `scripts/governance/register.ps1` 默认只预览。安装只创建固定名称且作用域、路径和版本一致的本机任务。回退使用相同的 Runtime、StateRoot、Binding 和 `-Mode Rollback`，限定只撤销本次登记的任务，运行中的动作不会被强杀。已有基金池、期权、两融、天软、海外和临时观察排程不得被批量禁用。

**数据恢复。** 检查补缺计划的 before、candidate 或 additions、业务日期与实际提交状态。pending 可能表示已经提交，先校验目标和键值再决定补记。若数据有后续变更，禁止覆盖。版本撤回须提供当前 release 和直接前版，作用于验收指针。源表修复另按键审查，在隔离库复原并核对后再处理。禁止把回退排程当作还原数据库。

## 长期维护

新增、变更或停更一个数据集时，检查生产者与目标范围、源权限、业务键、时间口径、依赖、字段精度、历史版本、验收、恢复和成本。手工、终端受限、冻结、临时和自动更新分开登记。未知对象和缺少周期证据的对象保留待核，不会被自动启用、改表或删除。结构检查覆盖视图、约束、索引、触发器与函数，涉及既有镜像的变更仅在隔离环境验证。

实跑观察至少连续 5 个交易日且覆盖完整周末。每个交易日检查按时出报与各组状态，另核周末计算、基金池、海外到期和恢复演练证据。迟到数据不回填准时标记。月末和长假历史回放只验证规则，不能代替真实排程。
