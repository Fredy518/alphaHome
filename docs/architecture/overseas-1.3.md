# AlphaHome 1.3.0 · 笔记本海外数据

上线日为 2026-12-30。本轮只建设笔记本正式库。NAS 和台式机未部署新增数据，原有美国 Ken French 任务、双机观察任务和旧表的调度保持原样。两端迁移尚未启动。

## 研究查询

2027-01-01 新增 [JST Macrohistory 年度面板、研究视图与版本查询](jst-macrohistory.md)。下列 1.3.0 上线记录保持原始口径。

| 数据对象 | 查询入口 | 限制 |
|---|---|---|
| 原有美国 FF3、FF5、Mom、规模、30/49 行业及 SIC | [主表使用手册](kenfrench-p0.md) | 继续使用已有 kenfrench 和 rawdata，12 个数据集及 2 个 SIC 文件 |
| 其余 285 项 French 产品 | overseas_local.series、panels | 以 product、section、slot 和 period_end 唯一定位。官方 CSV 多区块和原单位保留，按 frequency 过滤 |
| 反转、海外区域 FF3/5、动量、q5 | overseas_local.factor_return | 收益已转十进制。周频和日频不能靠日期格式判断 |
| FRED-MD、FRED-QD | overseas_local.fred_vintages、macro_latest | 前者保留原始版本，后者只供最新修订分析。版本月不代表公开日 |
| 政策不确定性、流动性、情绪、预测变量、OSAP 组合收益等 | overseas_local.market_reference | source_value 沿用提供方单位。rp_div 只留在归档，不能作为当期特征 |
| OSAP 文档 | overseas_local.osap_signals | Predictor、Placebo、Drop 分开。不要只按缩写猜测跨库同义关系 |
| 组合规格和成本 | overseas_local.portfolio_grid、portfolio_returns_costs | 完整规格目录，抽取六组 ID 的收益及成本。原始月标签是月初。零值可能代表不可计算 |
| 行业资本成本 | overseas_local.capital_cost | 年、地区和行业为键，WACC 及本币 WACC 分开。缺年不外推 |
| 20 个指数成分代理 | overseas_local.index_holdings | 采集时间是知识边界。保留名称、地区及交易所，不能只按代码去重。部分来源为 ETF 持仓 |
| SPY 五秒样本 | overseas_local.records，family='teaching' | 固定教学窗口，保留原 ts 标签。核清时区前不要与盘中成交连接 |
| JKP 行业和特征 | jkp_personal.industry_monthly、factor_monthly、records | [JKP](https://jkpfactors.com/data) CC BY-NC 4.0。仅供非商业研究，独立命名空间，不向通用研究视图和业务端分发。数据库超级用户仍可访问 |
| 存量及扩展覆盖 | overseas_local.source_coverage、legacy_current、inventory、quality_notes | 旧表是检查快照，行数单位按对象解释，不宜跨频率直接相加。JKP 单独查 jkp_personal.inventory |

示例查询均在笔记本 alphadb 执行。产品编号见[目录](tidyfinance-catalog-1.1.0.csv)。先查相应分组频率和标题。断点或规模单位不得除以 100。日、周、月、季、年以 D/W/M/Q/Y 标识，月季年末是业务标签。

```sql
SELECT product, section, frequency, measure, first_date, last_date, rows, nulls
FROM overseas_local.inventory
WHERE family='french' AND product LIKE '%reversal_factor%';

SELECT period_end, code, return_decimal
FROM overseas_local.factor_return
WHERE product='factors_ff_developed_ex_us_5_monthly' AND frequency='M'
ORDER BY period_end DESC,code LIMIT 12;

SELECT period_end, vals[array_position(labels,'CPIAUCSL')] AS cpi
FROM overseas_local.fred_vintages
WHERE dataset='FRED-MD' AND vintage='2024-10'
ORDER BY period_end DESC LIMIT 12;

SELECT object_name, last_period, flags, policy
FROM overseas_local.legacy_current WHERE flags<>'[]'::jsonb;

SELECT id, sorting_variable, min(period_label), max(period_label), count(*)
FROM overseas_local.portfolio_returns_costs GROUP BY 1,2;
```

### 时间和版本

系统区分 period_end、原始版本 source_version、整包收到时间 observed_at 和事务内登记时间 accepted_at。历史批次不能证明当时系统已收到。没有足够的官方发布时间信息时，严格实收回测应从实际观测后开始，不能按版本月份自动回溯使用。跨时区和同日执行还需留足发布、提交和成交延迟。

每个产品的 edition 指向原件 asset（SHA-256 校验），section 保存列序、单位和定义，member 引用不可覆盖的 segment。数值面板按十年切片，同内容复用。资料记录以 JSON 保存，规格网格为字典编码。原件类型在 descriptor 中可查，French、q5、FRED 留存提供方文件，其他来源为适配器首次取得的 Parquet，无法当作供应商原始网页。新增版本不覆盖旧版。latest 是每个产品已接收的最新版本，跨来源比较需另行选取共同截止日。

```sql
WITH v AS (
  SELECT edition_id FROM overseas_local.edition
  WHERE family='french' AND product='factors_ff_emerging_5_monthly'
    AND accepted_at <= TIMESTAMPTZ '2026-12-31 00:00:00+08'
  ORDER BY edition_id DESC LIMIT 1
)
SELECT v.edition_id,s.section,p.period_end,s.labels,p.vals
FROM v JOIN overseas_local.section s USING(edition_id)
JOIN overseas_local.member m USING(edition_id,section)
JOIN overseas_local.point p USING(segment_id)
WHERE s.frequency='M' ORDER BY p.period_end DESC LIMIT 2;
```

## 架构与调度

- [sources.py](../../alphahome/overseas/sources.py) 获取官方文件并验证 ZIP 和摘要。[panels.py](../../alphahome/overseas/panels.py) 解析所有区块、缺失编码、宏观变换码及日历。FRED 使用联储发布目录，涵盖 rev 修订文件，禁用未经检验的 QD 自动变换。
- [worker.py](../../alphahome/overseas/worker.py) 和 [frames.py](../../alphahome/overseas/frames.py) 在独立环境运行。子进程不传数据库或行情凭据。包依赖固定在 tidyfinance.txt。主环境沿用项目 uv.lock。目录在项目根目录以可编辑模式安装。
- [warehouse.py](../../alphahome/overseas/warehouse.py) 只使用已登记本机 AlphaDB 身份。计划摘要、事务锁、前后覆盖、键和归档校验通过后提交。不同来源分组独立。单组失败保留旧版，成功组可独立运行。脚本不修改现有供数表。
- [governance.py](../../alphahome/overseas/governance.py) 管理旧表清单与已知限制。[verify.py](../../alphahome/overseas/verify.py) 扫描已提交数据和原件，检查重复、缺失编码、非有限值、成本配对、方向性标签和 JKP 访问边界。
- Windows 用户任务 AlphaHome-Overseas-Laptop 每天 13:40 检查到期组。French 扩展、FRED、宏观与持仓每 7 天检查，q5、WACC、组合库和 JKP 每 30 天检查。失败在 45 分钟后重试一次。成功日是采集检查日，并不代表上游已经更新。需要笔记本开机和当前用户处于登录状态，支持锁屏与错过后补跑。
- 组合库固定收益和目录两个修订号；OSAP 固定 2026.10。不能自动漂移到其他方法版本。升级须另做定义、样本和费用口径复核。q5 按年份选择可用版本，遇到仅部分频率先发布时停止，不拼接不同年。新增字段、旧日期被删除、频率变更或目录收缩须审查。
- 定时器只负责八个新增常规组。教学样本固定留存。旧库不在本任务中触发全量重抓或外发。存储路径依次取 ALPHAHOME_OVERSEAS_ROOT、用户目录 .alphahome/overseas.json 的 root 绝对路径、用户目录 .alphahome/overseas。升级前已有外置目录时先将原路径写入用户配置，并用下面的命令确认。last_success.json 只在整体验收通过后更新，scheduler.json 是最后一次巡检，run-* 保存每次明细。

## 维护命令

在仓库根目录的 PowerShell 使用。无参数只读查看，preview 只下载和校验到本地，refresh 才写入本机数据库。

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -I -B -m alphahome.overseas --root
& $py -I -B -m alphahome.overseas
& $py -I -B -m alphahome.overseas --verify
& $py -I -B -m alphahome.overseas --preview q5
& $py -I -B -m alphahome.overseas --refresh q5
Get-ScheduledTaskInfo -TaskName 'AlphaHome-Overseas-Laptop'
```

首次部署的 DDL 及回放工具保留在项目中。已有实例禁止重复初始化。注册脚本仅用于恢复丢失的同名任务。维护时首先停止本机海外计划，再检查任务是否已退出。发现异常版本先按 edition_id 使用已核实版本，保存失败原件和回执，核实后追加更正版本。

## 存量问题及边界

1. 四张 AkShare 海外事件表已在既有字典登记滞后，保留为历史事件，不能当作最新观测。利率水平优先查 BIS、FRED 或对应央行。费城联储的历史发布日期及停止更新的 TED 单列。
2. tushare.hk_daily 截止 2025-12-31，现有任务未发现完整港股日更入口。单股样本可取，全市场试读返回 40203。未更换凭据、购买权限或将样本当作全市场修复。hk_basic 的上市日只说明上市时间。
3. French 原件中净发行分组的应计附表 2011-07 至 2012-06 少一项，官方 TXT 同样短列。原件保存，12 行不进入数值视图。印度 2021 年 Utility (Water) 的零公司冲突项和 MSCI ACWI 的一条完全重复持仓保留在归档，服务层各排除一条。
4. 未纳入 WRDS 订阅数据、模拟数据及没有明确需求的海量个股特征和组合明细。股票行情、普通 FRED 和历史 RF 复用已接入源。未向其他机器推送或开放权限。

## 本地隔离策略

本机镜像客户端仅在已验证源连接上设置专用会话标识。只有精确名称 overseas_local、jkp_personal 且带指定本机标记的命名空间不参与镜像登记。名称或标记不匹配仍按常规结构漂移处理。目标端及旧表保持完整检查。现有 568 个对象、447 个键跟踪对象和 19 条序列未改变。此机制仅适用于当前应用镜像，不能代替数据库授权或对其他逻辑复制、物理备份实施访问控制。未来变更前要单独审查 JKP 用途，并按两端基线迁移手册办理。
