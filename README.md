# AlphaHome

当前候选版本为 **v1.5.0-rc.2**（Python 包版本为 1.5.0rc2）。[候选版本说明](docs/architecture/release-1.5-rc2.md)列出升级范围、隔离验收和生产交接条件。安装候选包不会更改生产数据库、切换镜像源或登记定时任务。

AlphaHome 是一个面向个人和内部投研环境的量化数据与离线特征生产平台。当前重点是稳定地采集多源金融数据、写入 PostgreSQL/AlphaDB、生成离线特征和 PIT 数据，并通过生产脚本支持日常更新、修复和因子补算。

## 当前能力

| 模块 | 状态 | 说明 |
| --- | --- | --- |
| [`alphahome.governance`](docs/architecture/governance-1.4.md) | 1.4 本机治理 | 只读盘点、数据字典、命名计划、晨报、版本回放与按组核验。安装不会自动登记排程 |
| `alphahome.fetchers` | 可用 | 统一任务框架，已覆盖 Tushare、AkShare、Tinysoft、Excel 等数据源任务 |
| [`alphahome.overseas`](docs/architecture/overseas-1.3.md) | 1.3 本机生产 | 海外研究数据分版本采集与质量检查。笔记本专用，JKP 非商业数据单独隔离 |
| [`wind_excel`](alphahome/fetchers/sources/wind/README.md) | 可独立安装 | 通过本机 Wind Excel 插件获取 WSS 截面、WSD 时间序列和 EDB 日频、月频数据，直接返回 DataFrame |
| `alphahome.common` | 可用 | 配置、数据库、日志、任务生命周期、批处理规划等基础设施 |
| `alphahome.features` | 可用 | 离线特征和物化视图，当前有 46 个注册配方，详见生成清单 |
| `alphahome.factors` | 可用 | P/G 因子任务契约、FactorCoordinator、审计、诊断与可回滚修复 |
| `alphahome.pit` | 可用 | PIT 财务表 manager、财务指标 calculator 和 PIT 更新协调器 |
| `alphahome.providers` | 部分可用 | 面向研究脚本的简化数据访问工具 `AlphaDataTool` |
| `alphahome.integrations.fundpos` | 影子生产接入 | 维护并调用仓库内冻结的 Python 3.12 引擎，严格串联仓位估算、事务入库和数据库勾稽 |
| `alphahome.gui` | 可用 | 面向日常使用的一键智能更新，并保留采集、PIT、因子、Features、FundPos 专业管理页 |
| `alphahome.cli` | 已下线 | 仅保留空壳包兼容导入；不再安装 `ah` / `alphahome-cli` / `refresh-materialized-view` |
| `alphahome.processors` | 已删除 | 历史 processors 能力已迁移到 `features`、`scripts` 或 research 侧 |

## 快速开始

```powershell
# 在新环境安装锁定依赖；现有共享 Python 和 fundpos 环境单独维护
$env:UV_PROJECT_ENVIRONMENT = 'E:\AlphaHomeRuntimes\candidate-20260914'
uv sync --locked --python 3.12 --extra test --extra akshare
uv lock --check --offline
& "$env:UV_PROJECT_ENVIRONMENT\Scripts\python.exe" scripts/verify_runtime.py
```

后续命令中的 `python` 指上述候选环境解释器。完整环境和最低版本验证见[可复现运行环境](docs/development/reproducible-runtime.md)。

### 首次使用

在仓库根目录预览清晨计划，无需访问数据库或供应商。

```powershell
python -m alphahome.governance plan preopen --cutoff 2026-12-30
```

需要核对 AlphaDB 本机目录时，参阅[治理操作说明](docs/architecture/governance-1.4.md)和[生产入口清单](docs/architecture/production-entrypoints.md)。两融与基金申报专项见[采集及校验说明](docs/tasks/tushare_margin_funds.md)。已在运行的实例应保留各自的代码、解释器和回执目录，版本升级不会自动切换任务。


Tinysoft 的 pyTSL 后端通过 `tspytsl` 安装包提供 `import pyTSL`；OPI 后端使用已包含的 `aiohttp`，无需安装该可选依赖。平台要求及验证方法见[安装指南](docs/setup/installation.md#tinysoftpytsl)。

复制配置模板到用户配置目录并编辑：

```powershell
New-Item -ItemType Directory -Force $HOME\.alphahome
Copy-Item config.example.json $HOME\.alphahome\config.json
notepad $HOME\.alphahome\config.json
```

至少需要配置：

```json
{
  "database": {
    "url": "postgresql://username:password@localhost:5432/alphadb"
  },
  "api": {
    "tushare_token": "your_tushare_token_here"
  }
}
```

也可以用环境变量兜底：`DATABASE_URL`、`TUSHARE_TOKEN`、`TINYSOFT_*`。

## 常用入口

```bash
# GUI
python run.py
# 或安装后
alphahome

# 数据采集生产更新
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --workers 3

# PIT 数据更新
python scripts/production/data_updaters/pit/pit_data_update_production.py --target all --mode incremental

# Features 只读发现、SQL 生成与帮助
python -m alphahome.features list
python -m alphahome.features schema
python -m alphahome.features --help
python scripts/features_validate_pit.py --help

# P/G 因子补算
python scripts/production/factor_calculators/p_factor/calculate_p_factor_for_specific_dates.py --dates 2026-05-08
python scripts/production/factor_calculators/g_factor/calculate_g_factor_for_specific_dates.py --dates 2026-05-08

# P/G 统一治理入口（预览必须加 --dry-run；去掉会执行）
python -m alphahome.factors run --tasks p g --mode smart --dry-run
python -m alphahome.factors audit --tasks p g
python -m alphahome.factors repair

# 公募基金仓位测算：默认影子入库，不更新正式发布指针或生成文件报表
python scripts/production/fundpos/run_fundpos_daily.py --mode check
python scripts/production/fundpos/run_fundpos_daily.py --mode shadow
```

公募基金仓位结果、诊断和标准化证据统一维护在 AlphaDB 的 `fundpos` schema；本地
Parquet 仅作入库事务的不可变审计与恢复输入，下游不读取 Excel 或项目文件目录。

部署边界、冻结版本和影子运行证据见
[公募基金仓位测算 AlphaHome 生产接入记录](docs/tasks/fundpos_production_integration_20260914.md)。

正式入口、运行状态与退役条件见[生产入口矩阵](docs/architecture/production-entrypoints.md)，240 个任务与 46 个配方详见[生成清单](docs/architecture/entrypoint-inventory.json)。生产迁移、角色、凭据、备份恢复和服务更新见[切换手册](docs/setup/production-cutover-runbook.md)。

## 项目结构

```text
alphahome/
├── common/          # 配置、数据库、日志、任务系统、批处理规划
├── fetchers/        # 数据源基类与具体采集任务
├── factors/         # P/G 因子计算器与统一执行引擎
├── features/        # feature cards、MV recipes、存储/刷新/校验工具
├── integrations/    # 外部系统集成预留
├── pit/             # PIT 财务表更新与财务指标计算
├── providers/       # 研究侧简化数据访问
└── gui/             # Tkinter GUI

scripts/
├── production/      # 生产数据更新、PIT、因子兼容入口
└── database/        # 本地/NAS 同步脚本

research/
├── pgs_factor/      # P/G 因子研究入口，计算实现引用 alphahome.factors
├── pit_data/        # PIT 研究入口，计算实现引用 alphahome.pit
└── tools/           # ResearchContext / ResearchPipeline
```

## 测试

```bash
pytest tests/unit/ -v -m "not requires_db and not requires_api"
```

数据库测试只接受显式 `ALPHAHOME_TEST_DATABASE_URL`：literal loopback、非 5432 端口、`alphahome_test_` 库名前缀。未设置时数据库测试跳过，不读取生产配置作为测试目标。外部 API 测试另需 `ALPHAHOME_TEST_ALLOW_API=1`；日常验证保持未设置。

## 文档

- [文档中心](docs/README.md)
- [安装指南](docs/setup/installation.md)
- [配置指南](docs/setup/configuration.md)
- [用户指南](docs/user/user_guide.md)
- [任务开发指南](docs/new_task_development_guide.md)
- [系统架构](docs/architecture/system_overview.md)
- [PIT 增量更新](docs/pit_incremental_update_guide.md)
- [CLI 下线说明](docs/CLI_USAGE_GUIDE.md)

## 许可证

项目代码许可证见 [LICENSE](LICENSE)。第三方资料与冻结数据种子的再分发范围单独核实，见[资料登记](docs/architecture/asset-redistribution-ledger.md)。
