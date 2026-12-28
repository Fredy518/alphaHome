# 天软一分钟行情独立存储

适用范围为 AlphaHome 的股票、场内基金和指数分钟任务。采集端负责请求天软，结果直接写入专用 PostgreSQL 库。部署时可以把采集端放在家庭台式机、分钟数据库放在 NAS。笔记本的 AlphaDB、NAS 日频镜像以及既有同步任务保持原有职责。

## 连接与初始化

在已有的空数据库中执行首次安装，例如 `alphadb_minute`。运行账户需要在该库中建立 schema、父表、视图和子分区，并能读写分钟表。不要给分钟账户日频库或镜像库写权限。按月创建分区需要拥有父表，建议用专用库的专用所有者运行本阶段命令。

- 连接地址通过当前用户环境变量 `ALPHAHOME_MINUTE_DATABASE_URL` 或用户配置文件 `~/.alphahome/config.json` 的 `minute_database.url` 提供。环境变量优先，包括显式空值。示例配置见 [config.example.json](../../config.example.json)。使用带主机和库名的 PostgreSQL URL，用户名和口令中的特殊字符需编码。本版不接受 URL 查询串或片段。不要把真实口令放入仓库或命令行。
- `database.url` 保留为日频连接。不允许系统库、`alphadb` 或与已配置日频库同名的库作为分钟目标。连接后再次确认库名、可写状态及不存在 `ah_mirror`。写入连接未配置或校验失败时停止，不会回落到日频库。
- [命令入口](../../scripts/production/tinysoft_minute.py) 的 `init` 仅在目标空库创建对象，不创建数据库本身。重复执行检查已有结构。旧普通表、非空且缺少安装标记的库、列或映射不匹配都会阻断安装和采集。没有表迁移、删除旧数据或修复旧值的隐式步骤。
- `check` 对目标库身份、三张父表的安装标记、主键、分区键、字段与 `rawdata` 视图做核对，不创建对象。月分区在对应月份第一次写入时创建和核对。
- 使用现有任务工厂时，日频连接供基金与指数的标的清单及交易日历查询。最新日期、保存结果及流式事务确认均走分钟库。独立命令用显式代码和自然日区间，无需连接日频库。该命令不改动 GUI 或一键日更的任务范围。

在未来部署机器的项目根目录中使用项目虚拟环境，先配置独立连接和天软 OPI 账号。下列 `run` 示例会发起供应商请求并写入专用库。

```powershell
$py = '.\.venv\Scripts\python.exe'
$entry = 'scripts\production\tinysoft_minute.py'
& $py -B $entry init
& $py -B $entry check
& $py -B $entry run stock --codes 000001.SZ 600000.SH --start 20261225 --end 20261225
& $py -B $entry run fund  --codes 510300.SH --start 20261225 --end 20261225
& $py -B $entry run index --codes 000300.SH 399001.SZ --start 20261225 --end 20261225
```

正常完成返回 0。参数错误、连接失败、无数据、部分失败或验证失败均返回非零。任务可能已经保存成功的分块，按相同范围重跑时使用主键更新。原有同一任务实例的流式失败续跑机制仍有效。跨进程的自动排程和历史缺口治理留到部署阶段。

## 存储约定

| 表 | 唯一键 | 分钟成交量转换 |
| --- | --- | --- |
| `tinysoft.stock_minute` | `ts_code, trade_time` | 原始股数乘 0.01 |
| `tinysoft.fund_minute` | `ts_code, trade_time` | 原始份数乘 0.01 |
| `tinysoft.index_minute` | `index_code_raw, trade_time` | 天软 SH 指数保留原值，SZ 及其他默认乘 0.01 |

成交量与日频的手数口径对齐，成交额从元转换为千元，保留六位小数。股票和基金使用同一个换算步骤。指数按每一行天软原始代码识别市场，混合批次也分别处理；标的别名不改变换算规则。指数配置 `tasks.tinysoft_index_minute.volume_scale_by_market` 可按市场覆盖默认值。新增市场应先核对量纲。原始数据可单独调用 API 查看，禁用单位标准化的任务不允许写入。旧库库存单位可能不同，不可直接拼接。

一分钟是这些表的唯一周期。5、15、30、60 分钟可由基础数据聚合，或直接调用 OPI 查询，禁止向同一主键写入多个周期。使用上海本地无时区时间戳 `trade_time` 按自然月分区，左闭右开。交易日期必须与时间一致，时间精确到分钟。父表索引和唯一键覆盖子分区。新分区按 `表名_YYYYMM` 命名。发现同名对象但不属于指定父表或月份不匹配时拒绝写入。应用记录与分区 DDL 的事务分开，避免误判流式数据是否已提交。

专用库内的 `rawdata.stock_minute`、`rawdata.fund_minute` 和 `rawdata.index_minute` 投影各自父表。查询时直接给 `trade_time` 上下界，便于分区裁剪。

```sql
SELECT ts_code, count(*) AS bars, sum(volume) AS lots, sum(amount) AS amount_thousand_cny
FROM rawdata.stock_minute
WHERE trade_time >= TIMESTAMP '2026-12-25'
  AND trade_time <  TIMESTAMP '2026-12-26'
GROUP BY ts_code;
```

独立分钟库不在现有日频镜像的同步和备份范围内。正式采集前需单独安排备份与容量管理。

## 第一阶段隔离验收

2026 年 12 月 28 日，在本机临时 PostgreSQL 17 集群中创建日频参考库和独立分钟库。使用回环地址、随机非标准端口和临时凭据。测试结束后停止临时实例。未连接家庭 NAS，未修改生产库，未请求新的天软数据。

| 验收项 | 结果 |
| --- | --- |
| 路由 | 从参考库读取基金和指数清单，数据仅写入分钟库，参考库已有普通表和样本未改变 |
| 初始化与保护 | 空库初始化、重复初始化、检查命令、模拟命令行采集通过。错误视图、旧普通表、镜像标记、未配置连接和错误周期被拒绝 |
| 分区与重跑 | 三类任务跨年写入，修订后覆盖原主键，校验闰年二月、跨月批次、并发创建和同名错误分区 |
| 中断恢复 | 第二个日期模拟超时，重连后仅请求失败的日期。另行覆盖流式写入超时及提交确认 |
| 单位 | 六只指数的留存成交量合计按市场转换后与当日日线对照一致。另测不同市场混合批次和请求别名 |

使用本地留存的 2026 年 12 月 25 日 OPI 原始样本，通过测试行情源回放，逐根检查时间、价格、量额及实际分区。每组连续写入两次，最终仍为 960 行。

| 代码 | 根数 | 成交量合计（手） | 成交额合计（千元） |
| --- | ---: | ---: | ---: |
| 000001.SZ | 240 | 801,412.99 | 968,800.855330 |
| 600000.SH | 240 | 401,391.71 | 438,780.477000 |
| 510300.SH | 240 | 9,371,843.32 | 3,746,465.797000 |
| 000300.SH | 240 | 129,401,374.00 | 305,480,977.366300 |

这次核验针对单位和存储正确性。不同供应商日线之间已有的成交量差异未做调平。历史库存未回填。测试使用的真实样本和运行回执只保存在本机，仓库内的回归测试可用合成数据独立运行。

本机已运行的回归范围共 242 项通过。以下命令要求本地 PATH 含 PostgreSQL 17 命令行工具。

```powershell
$env:ALPHAHOME_TEST_TEMP_PG = '1'
$suite = @(Get-ChildItem tests/unit -Filter 'test_tinysoft*.py' | Select-Object -ExpandProperty FullName)
$suite += @(
    'tests/unit/test_calendar_db_context.py',
    'tests/unit/test_fetcher_task_failures.py',
    'tests/unit/test_daily_update_service.py',
    'tests/integration/test_tinysoft_minute_isolated.py',
    'tests/integration/test_streaming_save_commit_isolated.py'
)
& .\.venv\Scripts\python.exe -B -m pytest -q --tb=short @suite
```
