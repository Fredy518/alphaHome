# 生产脚本说明

> 当前入口、计划契约和退役条件以 [生产入口矩阵](../../docs/architecture/production-entrypoints.md) 为准。调度切换与生产迁移见 [切换手册](../../docs/setup/production-cutover-runbook.md)。

`scripts/production/` 保存日常可运行的生产脚本。所有命令默认在仓库根目录执行。

## 目录

```text
scripts/production/
├── refresh_market_timing_dependencies.py
├── fundpos/
│   ├── run_fundpos_daily.py
│   └── install_fundpos_schedule.ps1
├── config/
│   └── tushare_update_config.yaml
├── data_updaters/
│   ├── tushare/
│   │   └── data_collection_smart_update_production.py
│   └── pit/
│       ├── pit_data_update_production.py
│       ├── pit_balance_quarterly_manager.py
│       ├── pit_cashflow_quarterly_manager.py
│       ├── pit_income_quarterly_manager.py
│       ├── pit_financial_indicators_manager.py
│       ├── pit_industry_classification_manager.py
│       ├── base/
│       └── calculators/
├── factor_calculators/
│   ├── batch_calculate_missing_factors.py
│   ├── batch_calculate_recent_missing_factors.py
│   ├── p_factor/
│   └── g_factor/
└── shared/
    └── verify_stats.py
```

## 数据采集更新

海外扩展走 [AlphaHome 1.3 本机入口](../../docs/architecture/overseas-1.3.md)。`python -m alphahome.overseas` 查看版本和覆盖，[定时任务](register_overseas.ps1)独立检查到期组。

Kenneth French 美国研究数据使用[独立的月更、回填与版本复验入口](../../docs/architecture/kenfrench-p0.md)。下列 Tushare 任务不负责这批数据。

```bash
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --workers 3
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --workers 3 --max_retries 5 --retry_delay 10
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --workers 2 --dry-run
python scripts/production/data_updaters/tushare/data_collection_smart_update_production.py --log_level DEBUG
```

参数：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--workers` | 3 | 脚本级并发任务数 |
| `--max_retries` | 3 | 任务失败后的脚本级重试次数 |
| `--retry_delay` | 5 | 脚本级重试等待秒数 |
| `--log_level` | INFO | 日志级别 |
| `--dry-run` | false | 只分析将执行的任务，不实际运行 |

脚本会发现所有 `task_type="fetch"` 的注册任务，覆盖 Tushare、AkShare、Tinysoft、Excel 等数据源。具体 API 并发仍受任务级 `concurrent_limit` 和数据源自身限制约束。

## PIT 更新

PIT 业务实现位于 `alphahome.pit`；本目录文件保留为兼容入口。

```bash
python scripts/production/data_updaters/pit/pit_data_update_production.py --target all --mode incremental
python scripts/production/data_updaters/pit/pit_data_update_production.py --target balance income --mode incremental
python scripts/production/data_updaters/pit/pit_data_update_production.py --target income balance cashflow --mode incremental
python scripts/production/data_updaters/pit/pit_data_update_production.py --target financial_indicators --mode full
python scripts/production/data_updaters/pit/pit_data_update_production.py --target stock_fttm --mode incremental
python scripts/production/data_updaters/pit/pit_data_update_production.py --target industry_fttm --mode incremental
python scripts/production/data_updaters/pit/pit_data_update_production.py --target stock_fttm industry_fttm --mode incremental --parallel --workers 2
python scripts/production/data_updaters/pit/pit_data_update_production.py --target all --log-level DEBUG
```

参数：

| 参数 | 说明 |
| --- | --- |
| `--target` | `income`、`balance`、`cashflow`、`financial_indicators`、`industry_classification`、`stock_fttm`、`industry_fttm`、`all` |
| `--mode` | `incremental` 或 `full` |
| `--parallel` | 允许无依赖冲突任务并行 |
| `--workers` | 最大并发进程数 |
| `--log-level` | 日志级别 |

`industry_fttm` 会从任务合同自动展开 `stock_fttm` 和 `industry_classification` 依赖；`--parallel` 只并行同一拓扑层。两个 FTTM 任务的 incremental 至少重放最近 8 个完整月，月级写入采用 staging 后删除并重写，不是只做 upsert。

直接运行单表管理器：

```bash
python scripts/production/data_updaters/pit/pit_income_quarterly_manager.py --mode incremental --days 30
python scripts/production/data_updaters/pit/pit_balance_quarterly_manager.py --mode incremental --days 30
python scripts/production/data_updaters/pit/pit_cashflow_quarterly_manager.py --mode incremental --days 30
python scripts/production/data_updaters/pit/pit_financial_indicators_manager.py --mode incremental --days 30
python scripts/production/data_updaters/pit/pit_industry_classification_manager.py --mode incremental --months 3
```

## P/G 因子

P/G 因子业务实现位于 `alphahome.factors`；本目录文件保留为兼容入口。

### 单日或指定日期补算

```bash
python scripts/production/factor_calculators/p_factor/calculate_p_factor_for_specific_dates.py --dates 2026-05-08
python scripts/production/factor_calculators/g_factor/calculate_g_factor_for_specific_dates.py --dates 2026-05-08
```

可一次传多个日期：

```bash
python scripts/production/factor_calculators/p_factor/calculate_p_factor_for_specific_dates.py --dates 2026-05-08 2026-05-15
```

### 缺失日期批量补算

```bash
python scripts/production/factor_calculators/batch_calculate_missing_factors.py --start-date 2024-01-01 --end-date 2024-12-31 --dry-run
python scripts/production/factor_calculators/batch_calculate_recent_missing_factors.py --months 3
```

### 年度/季度并行

```bash
python scripts/production/factor_calculators/p_factor/start_parallel_p_factor_calculation.py --start_year 2020 --end_year 2024 --workers 10
python scripts/production/factor_calculators/p_factor/start_parallel_p_factor_calculation_quarterly.py --start_year 2020 --end_year 2024 --workers 16

python scripts/production/factor_calculators/g_factor/start_parallel_g_factor_calculation.py --start_year 2020 --end_year 2024 --workers 10
python scripts/production/factor_calculators/g_factor/start_parallel_g_factor_calculation_quarterly.py --start_year 2020 --end_year 2024 --workers 16
```

G 因子依赖同日期已有 P 因子数据。

## 数据库迁移

使用清单和迁移入口预览依赖、执行迁移及登记手工安装的存量结构。见[数据库迁移顺序](migrations/README.md)。

## 生产采集的重试和续跑

生产采集器采用一次初始执行加 `--max_retries` 次重试，等待 `--retry_delay` 秒。临时网络故障、限流或服务端故障进入有上限的重试。认证和业务验证失败直接保留失败。取消信号会结束退避等待。保存结果不明时先核对数据和回执。

允许继续处理单批失败的流式任务会保留已保存的数据，在当前进程内仅重取明确未保存且可重试的失败批次。最终回执累计各轮已保存行数和剩余缺口。基金概况和费率跨进程继续使用本月业务键和源站证据定位缺项。其他任务重启后按任务、日期或业务键核查缺口，再执行定向补采。

## 市场择时依赖刷新

```bash
python scripts/production/refresh_market_timing_dependencies.py --profile alphasniper --mode check
python scripts/production/refresh_market_timing_dependencies.py --profile betanavigator --mode refresh
python scripts/production/refresh_market_timing_dependencies.py --profile betanavigator --mode check --json
```

`refresh` 根据任务结果和刷新后的水位判定退出码。关键任务失败、部分成功或水位仍落后时返回 `1`，JSON 同时列出 `failed_tasks` 与 `stale_tasks`。`check` 通过 `needs_refresh` 报告是否需要刷新。

当前 profile：

- `alphasniper`
- `betanavigator`

## 公募基金仓位测算

基金仓位计算使用独立、冻结的 Python 3.12 fundpos wheel。AlphaHome 负责数据更新、
生产编排和运行状态；算法、版本化迁移及 `fundpos` schema 仍保持自己的审计身份。
默认 `shadow` 模式依次执行版本/迁移预检、三类估算、事务入库和跨载体勾稽，任何
一步失败即返回非零退出码，不更新正式发布指针。

```powershell
python scripts/production/fundpos/run_fundpos_daily.py --mode check
python scripts/production/fundpos/run_fundpos_daily.py --mode shadow
powershell -File scripts/production/fundpos/install_fundpos_schedule.ps1
powershell -File scripts/production/fundpos/install_fundpos_schedule.ps1 -Apply
```

默认配置文件为 `~/.alphahome/fundpos_production.json`，模板在
`config/fundpos_production.example.json`。`publish` 模式必须另外配置每个模型族的
日更批准文件；没有批准记录时协调器会失败并保留上一发布版本。通用 Tushare 更新器
的 80%总体成功口径不适用于本流水线。当前冻结版本与运行验收见
[`docs/tasks/fundpos_production_integration_20260914.md`](../../docs/tasks/fundpos_production_integration_20260914.md)。

## 运行建议

- 生产脚本都应从仓库根目录执行。
- 大规模更新先降低 `--workers` 验证，再逐步提高。
- 全量 PIT 和全量因子执行前先备份。
- 同一目标表不要并发运行多个写入脚本。
- 日志异常先保留命令、时间、配置和完整 traceback，便于复盘。
