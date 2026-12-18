# 场内、场外基金池统一维护

AlphaHome 自身拥有计算、配置、导出、校验与落库流程。场外实现位于
`alphahome/curation/offfund/`，由原研究流水线迁入，运行不读取或调用旧研究项目。
场内继续使用 `etf_usable_pool` 与 `etf_usable_pool_monthly`。

## 运行入口

```powershell
python -m alphahome.curation.fund_pools
python -m alphahome.curation.fund_pools --execute
python -m alphahome.curation.fund_pools --verify
```

不带 `--execute` 只生成清单并读取维护状态。执行时先固定上海日期及此前最后一个
交易日，保存任务清单，再采集基金日频数据、刷新 ETF/LOF 产品事实、更新日常池、
补齐月度池、计算场外样本及分类、聚类、评分、份额优选、池层映射与监控。
`--skip-collection` 仅用于上游已经完成的操作；后续新鲜度门槛仍然有效。
过程和最终回执默认位于用户目录 `.alphahome/fund_pool_runs/`。
周末额外调用 AlphaHome 既有持仓、基金概况、费率及申赎状态采集任务，沿用这些
任务自身的智能增量和当月缺口恢复规则。旧雪球补充来源保留为历史费率参考，
不重新启用被采集界面隐藏的端点。

场外也可单独生成和执行冻结计划：

```powershell
python -m alphahome.curation.offfund plan --plan-file <plan.json>
python -m alphahome.curation.offfund refresh --plan-file <plan.json> --expected-plan-hash <hash>
python -m alphahome.curation.offfund monitor --snapshot-id <已提交的快照ID>
```

场外计划包括目标库摘要、统一截止日、代码/配置摘要、源表计数及更新标记。
计算目录按计划隔离；发布前再次核对来源与代码，变化时拒绝发布并要求重新计划。
原始文件、份额、评分和快照日期全部显式传递，不使用旧研究脚本的固定日期。
主键空值、重复键、空结果、日期错配、列结构及记录数检查通过后，八张结果表整批提交。
重复计划可安全重试；并发维护通过数据库锁互斥。
若数据已提交但监控失败，可以单独补跑监控，保留原计算计划，并记录监控修复时间与代码摘要。

界面“一键日常更新”包含基金专用事实、场内日常/月度池和场外池。
基金专用事实依赖采集，不依赖股票 PIT 或因子是否成功。场内客观产品资格
不依赖 AI 分类维护成功；保留候选档案和分类待核验状态，不制造新的分类确认。

## 时间与查询

- 场内日常结果：`fund_pool_on.etf_usable_pool_current`。
- 场内月度历史：`fund_pool_on.etf_usable_pool_monthly_membership`。
- 场内当前有效月度结果：`fund_pool_on.etf_usable_pool_monthly_current`。
- 场外成员：`fund_pool_off.pool_membership_current`，须同时检查 `snapshot_date`。
- 场外母基金评分和份额推荐：`master_fund_score_current`、`share_class_recommendation_current`。

已有连续月度基线之后漏跑的月份会自动补算。过期月份标为
`HISTORICAL_RECONSTRUCTION`；尚在有效期内的实际发布标为 `OBSERVED`，晚发布
最早从下一次开盘生效。历史基线内部缺口、版本不兼容及缺表仍须独立修复。
两次正式发布之间沿用上一期名单。下一期实际生效时整批切换，单只基金自退市日起退出。
日更验收按已生效批次逐只核对当前月池成员。

场外日频重算的是研究选择池，包含观察池和重叠的分层池；不是所有记录都可直接买入。
渠道可售范围、限购与公司正式准入不是本计算链自动授予的权限。
公开费率及申赎状态采用现存来源快照，持仓采用已披露数据；不是完整历史点时数据。
来源更新标记用于漂移检查，不宣称为逐行消费谱系认证。

## 2026-11-05 排查记录

1. 原场外计算位于外部研究项目，AlphaHome 日常更新没有场外维护域。
   旧入口的收益和评分默认截止日固定为 2026-05-29。
2. 原场内月度流程仅允许补最后一个月，漏过月份会持续要求手工回补。
3. 月度发布先设置 REPEATABLE READ，再调用只接受 READ COMMITTED 的候选写锁，
   实跑可复现发布前异常。现在先取得跨事务的候选会话锁，再建立一致性快照，最终释放。
4. AI 候选分类依赖包含单产品事实门槛及每月新产品数量上限；本次实查存在 20 只
   LOF 的成交历史不完整，以及 76 只新增目标超过默认 50 只上限。
   这些研究维护阻断不再连带阻断已有候选的客观可用池筛选。
5. Windows 中旧 `AlphaHome-ETF-Candidate-AI-Monthly` 任务处于 Disabled；
   此状态本身不能证明停用原因，也未重新启用该旧入口。

这些是已观察到的结构问题及复现故障，不声称恢复了每一次历史漏跑的完整因果日志。

本次迁移实跑另修复了监控差异表的分类类型兼容错误：新增 `status_changed`
状态前将合并指示字段转为普通字符串容器。场外组内相关性现在每组计算一次矩阵，
保持逐基金计算时的缺失值和均值规则，并通过数值等价测试。

## 本次更新结果

2026-11-05 核验：场内日常事实截止 2026-11-04，238 只主选、89 只备选；
9 月末月度池补算 337 只，10 月末月度池 336 只，后者实际生效时间为
2026-11-06 09:30。没有把本次发布追溯标成 11 月初已知。

场外截止 2026-11-04：优选池 810、核心配置池 227、卫星增强池 583、
备份替代池 445、观察池 4,543 条；合计 6,608 条分层成员记录，池之间存在重叠。
原现金管理池的 `000353.OF`、`37001B.OF` 净值均只到 2026-06-12，按数据完整性
规则进入观察，现金管理池暂为空。监控生成 7 条告警及 1,077 条待复核记录；
这些状态予以保留，没有以更新计算代替研究复核。

当前成员主键空值、重复键均为零，八张场外结果表导出与落库记录数一致；
保留旧场外成员历史 98,123 行。独立验收入口 `--verify` 返回全部检查通过。

## 本机定时运行

`scripts/curation/install_fund_pool_schedule.ps1` 默认只显示任务定义，带 `-Install`
才创建 `AlphaHome-Fund-Pools-Daily`，已有同名任务时拒绝覆盖。任务直接运行
AlphaHome 模块，不调用 Codex 或外部研究项目。默认每日上海本地时间 09:05，
失败后每隔 30 分钟最多重试两次，最长 6 小时，同名任务不重叠。
采用当前用户交互登录，无需保存密码；电脑关闭或未登录时无法执行，登录后补跑。
`pythonw.exe` 使任务后台运行不弹出控制台窗口；过程状态以回执和任务退出码为准。

本机自 2026-12-01 起使用专用解释器
`E:\AlphaHomeRuntimes\fund-pools-20261201\Scripts\pythonw.exe`。重建时在仓库根目录
将 `UV_PROJECT_ENVIRONMENT` 指向新的专用目录，运行
`uv sync --locked --python 3.12 --extra akshare --extra tinysoft --extra massive`。先用新环境执行
`python -m alphahome.curation.fund_pools`，核对生成的任务清单及数据截止日，再切换计划任务。
