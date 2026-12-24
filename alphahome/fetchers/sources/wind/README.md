# Wind Excel 取数工具

在有 Wind Excel 插件的 Windows 电脑上，直接从 Python 获取截面、历史序列和宏观数据。单独安装仅需 Python 3.10+、pandas 和 openpyxl。运行时需要 Windows PowerShell、桌面版 Excel 以及已登录且有相应权限的 Wind 插件。无需连接 AlphaDB，也无需配置 WindPy。

## 在新项目使用

在目标项目的 Python 环境中执行一次。以下路径适用于本机的 AlphaHome 仓库。

```powershell
python -m pip install "E:\CodePrograms\alphaHome\alphahome\fetchers\sources\wind"
```

使用 uv 的项目可以在项目根目录执行 `uv add "E:\CodePrograms\alphaHome\alphahome\fetchers\sources\wind"`。需要固定版本时，安装构建好的 `.whl` 文件。安装后可以从任意目录导入。AlphaHome 内部也可以直接用 `from alphahome.fetchers.sources.wind import wind_excel as wind`。

下面的示例会使用当前登录账号实际取数。第一次运行可以只试第一条。

```python
import wind_excel as wind

# 交易日截面，同时获取数值和文本
quotes = wind.wss(["159915.SZ", "159895.SZ"], ["close", "volume", "trade_status"], "2026-12-18")
print(quotes)

# 每个代码、字段取一条序列，按实际返回的日期展开
history = wind.wsd(
    ["159915.SZ", "159895.SZ"], "close,volume",
    "2026-12-16", "2026-12-18", options="TradingCalendar=SSE",
)
close = history.query("field == 'close'").pivot(index="date", columns="code", values="value")

# 在岸、离岸即期汇率和中国 M1 同比要分频率请求
fx = wind.edb(["M0067855", "G8322317"], "2026-12-14", "2026-12-18", zero_policy="raise")
m1 = wind.edb("M0001383", "2026-08-01", "2026-10-31", frequency="M")
```

## 0.3.0 债券指数、海外估值和宏观金融条件

本版在现有 WSS、WSD 和 EDB 之上增加低用量快照。可在任意目录安装 wheel。原四组字段均有实际返回记录。当前 AlphaHome 源码另增两组海外估值，旧版 wheel 不含新增分组。单值数量用于预估请求规模，实际计量以 Wind 为准。

| 组名 | 每次 | 字段与代码 |
|---|---:|---|
| `bond_risk` | 4 | CBA00101.CS、CBA00601.CS 的 duration、convexity |
| `global_value` | 6 | SPX.GI、HSI.HI 的 pe_ttm、pb_lf、dividendyield2 |
| `global_value_ext` | 9 | NDX.GI、HSTECH.HI、HSCEI.HI 的 pe_ttm、pb_lf、dividendyield2 |
| `global_value_jp` | 3 | N225.GI 的 pe_ttm、pb_lf、dividendyield2，采用东京月末 |
| `credit_curve` | 6 | 中债国开债 1、10 年及 AAA 企业债 1、3、5、10 年到期收益率 |
| `macro_month` | 5 | 美国 ISM 制造业与服务业 PMI、人民币财政性存款、社融政府债券当月值和初值 |

在交付包根目录执行以下示例。它们只读取本地文件，查询不会打开 Excel。

```python
from pathlib import Path
import wind_excel as wind

base = Path("P0采集")
db = base / "Wind_P0.sqlite"
print(wind.search("P0采集", include_unverified=True)[["title", "code", "status"]])
print(wind.snapshot_plan("bond_risk", "2026-12-18"))
print(wind.read_archive(db, "credit_curve", start="2026-11-23"))
print(wind.snapshot("global_value", "2026-12-18", cache_dir=base/"cache", archive=db))
```

- `read_archive` 从 SQLite 只读查询历史原值。`complete` 表示该日整组字段齐全，不能用于判断时间连续性。原始工作簿没有逐笔采集时间时，`observed_at` 留空。新快照写入共享的 cache 目录，保留首次读取时间，SQLite 是交付时的固定版本。
- `snapshot` 依次检查缓存和显式传入的历史库。默认 `max_values=0`，缓存未命中时直接停止。仅在确认需要新增日期时传入该组单次预算，如 `max_values=4` 对应债券指数。使用同一目录可跨项目去重。若归档已有部分字段，整组请求会停止，可从 `read_archive` 确认缺口。插件失败后保留 .sent 凭据，禁止自动重发。检查原始结果和账户记录后再决定如何处理。通用 wss、wsd、edb 调用仍会直接取数，不受快照预算约束。
- WSS 日期须自行选择相关市场均已收盘的共同交易日。历史 WSS 日期为传给插件的参数。EDB 日频用对应工作日，月频用已经公布的自然月末，校验实际日期、名称、频率和单位。受控快照遇到零值会停下核对，政府债券净融资允许负数。历史查询可能受修订影响。
- Wind 上述两只指数的久期、凸性在核验时点与中债现金流法数值吻合。插件的指数到期收益率、待偿期和海外预测估值仍未取得可用样本，均排除在受控快照之外。曲线节点和指数收益率应分别使用。

## 0.2.5 FTM 盈利修正

用 `wind.search("盈利修正", api="WSS")` 离线查看 11 条 Wind 事件查询。不限定接口时还会显示前期的 WSD 复核记录。已保存数据可直接调用 `ftm_revision`。下例为假设数值，计算不消耗 Wind 额度。

```python
import wind_excel as wind

result = wind.ftm_revision(
    "2025-12-31", "2026-01-05",
    start_ftm=365, end_ftm=370,
    current_year_profit=365, next_year_profit=730,
    added_at_start_weight=0, removed_at_start_weight=0,
)
print(result["raw"], result["time"], result["ex_time"], result["common_rate"])
# 预测未调整，全部增长来自时间滚动，共同成分变化为零
```

输入依次为期初与期末 FTM、期末观察到的当年和下一年预测总额。先按实际年度映射 FY 标签。两日期须在同一自然年内，跨年可从上年 12 月 31 日开始，其他情形需要更多年度数据。期末 FTM 和两年预测须能以自然日规则复算，保留原始精度。

- `raw` 是利润总额变化率，`time` 是固定期末预测、仅改变日期权重的贡献，`ex_time` 为两者之差。各项均以小数表示。
- `added_at_start_weight` 用期末调入股的预测，`removed_at_start_weight` 用期初移出股的预测，**两者都按期初日历权重计算**。金额应与指数同源、同单位，且已核实可相加。两者都不填时，`composition` 和 `common_rate` 返回 `None`。确认名单不变才同时填零。
- `composition` 为净调入额除以期初总额。`common_rate` 的分母是期初扣除移出股的利润，不能直接用 `ex_time - composition` 代替。该值仍可能含预测覆盖变化。
- 研究目录中的月度 `revision_1m` 单独使用 AlphaDB 研报和历史成分重建，要求同一股票至少有三家相同机构在两期都覆盖两个目标年度。该序列与 Wind 指数总量的剩余变化应分开使用。只能进行探索性回测，按实际可得时间滞后。

## 0.2.4 FTM 预测利润与估值

沪深 300 与申万食品饮料的样本支持用 FTM 预测 PE 做探索性估值回测。可直接取 `west_netprofit_ftm`，再用同指数、同日、同一预测年度的 PE 和利润还原市值。若已存 FY1 数据，只需补 FTM 利润。以下示例使用假设数值，检索和计算均不连接 Wind。

```python
import wind_excel as wind

print(wind.search("FTM核验"))  # 23 条查询的参数和调用示例
profit = wind.ftm_netprofit("2024-07-01", current_year_profit=100, next_year_profit=120)
print(profit)  # 110，闰年第 183 天
pe = wind.ftm_pe(fy_pe=12, fy_profit=100, ftm_profit=120)
print(pe)  # 10 倍
```

- **复算 FTM 利润**。本年、次年预测净利润的权重分别为 (D−d)/D、d/D，d 是含当日的自然日序号，D 为 365 或 366。13 个样本的复算误差均小于 1 元。2026 年 1 月 5 日和 4 月 30 日用 FY2、FY3，5 月 6 日用 FY1、FY2。函数要求显式传入两个公历年度的利润，不按日期猜测 FY1 的对应年度。
- **构造 FTM 预测 PE**。同日 `estpe_fy1 × west_netprofit_fy1 ÷ west_netprofit_ftm`。利润单位须一致，函数限定正值，缺值保留为空。也可以成对换用 FY2 做复核。此为自行构造的倍数，尚未验证 Wind 直接提供同口径字段。申万食品饮料的本地总市值与 Wind 隐含市值有差异，不要交替使用。
- **回测限制**。仅核验了有限日期。FTM 可减轻年报换年带来的跳变，仍受时间推移、预测覆盖及成分变化影响。预期修正须另行拆分。按实际可得时间使用滞后信号，历史回查无法排除后续修订。

## 0.2.3 年报期 FY1 切换

通过 `wind.search("FY1切换")` 离线查看本轮 24 条实测记录。用 `wind.search("FY1切换 食品饮料 预测市盈率")` 可只看申万食品饮料的 3 条估值记录。查询目录不连接 Wind。

沪深 300 和申万食品饮料在 2025 和 2026 年的四组样本中，都在 4 月 30 日到五一后首个交易日 5 月 6 日之间出现 FY1 换年特征。节前 FY1 更接近上一财年实际利润，节后 FY1 更接近节前 FY2。2026 年的预测市盈率也符合这一现象。不能由这两个年度确定固定日历日、后台更新时间或推广到其他指数。

跨越这个窗口计算预测变化时，可先将节前 FY2 与节后 FY1 作为同财年候选配对。先核财年、成分和预测覆盖，再做剔除跨界窗口的对照。不要把原序列的换年跳变当作预期上调或估值下降。本轮没有当时留存的 Wind 版本，仍限探索性回测。

## 0.2.2 历史有效性

`wind.search("历史有效性")` 可离线检查 24 条样本的代码、日期、字段、调用方法与适用限制。进一步筛选可用 `wind.search("历史有效性 食品饮料 变更")` 或 `wind.search("历史有效性 沪深300 跨年")`。检索不会调用 Wind。

2026 年 12 月 23 日回查的沪深 300 和申万食品饮料样本支持探索性估值回测，未验证当时可见的历史版本。估值分位的比较应保持同一指数和字段定义，使用过去窗口，避免收盘前读取当日收盘后的数据。交易信号滞后一天不能消除数据回填。

- 两次跨年 FY1 净利润相邻变化都很小。2026 年首个交易日的 FY1 明显更接近上年末的 FY1。不要按公历自动设定 FY1 指向哪一年。
- 调样或行业转换会改变预测利润合计。按固定组合和目标年度计算盈利修正，并保持预测机构覆盖可比。无法对齐时，剔除跨事件的比较区间做敏感性检查。
- 按日保存未来取得的数据、查询参数和实际取得时间，再与随后回查的同日值比较，才能检验历史版本稳定性。本轮未开启定时取数。

## 0.2.1 指数专题

使用 `wind.search("指数专题")` 离线查看本轮 20 条有效查询，包括 17 条数值和 3 条简称。加 `include_unverified=True` 可同时查看 4 条报错记录。原有指标也可用 `wind.search("沪深300 预测市盈率")` 或 `wind.search("中债国债总财富 久期")` 这样的关键词检索。

沪深 300 的 FY1、FY2、FY3 和申万食品饮料的 FY1、FY2 预测市盈率通过了与同日预测净利润的交叉复算。跨期要另核成分、覆盖范围和预测财年。国债总财富、净价、全价三种口径应按各自代码计算区间收益。债券指数的最新核对结论见 0.3.0。

检索不消耗 Wind 额度。实际取数时先选单个指数、单个时点，已有样本可以本地计算。账号实际扣量不能从返回值个数直接推算。

## 离线检索和批量取数

```python
import wind_excel as wind

# 只查已安装的实测索引，多个关键词同时匹配，不会打开 Excel
print(wind.search("FY1 净利润", api="WSD")[["field", "code", "python"]])
print(wind.search("久期", include_unverified=True)[["title", "status", "note"]])

# 报告期字段不必强加交易日。不同参数可在一批中执行
items = wind.wss_jobs([
    dict(code="110011.OF", field="prt_stocktonav", options="rptDate=2026-06-30"),
    dict(code="600519.SH", field="industry_sw", trade_date="2026-12-18", options="industryType=1"),
    dict(code="600519.SH", field="np_belongto_parcomsh", options="rptDate=2025-12-31;rptType=1;unit=1"),
])
print(items[["code", "field", "status", "value", "error"]])
```

检索默认只列“样本可取”。这是 2026 年 12 月 23 日的本机样本，安装包仅收录字段、参数、结论和使用提示，不含行情数值。不同代码、时间和权限需按实际返回判断。每行都有实测日和可复制的 Python 示例。未封装的探索性查询可能没有示例。

WSS、WSD 仍使用分号分隔 Python 参数，传入 Excel 时每个选项单独占一个参数。0.1.0 将这些选项合并，插件有时返回无数据或采用默认值，旧结果建议用新版复核。明确写出所需日历、复权和报告期。日期字段只表示请求口径。

`wss_jobs` 每项给出 `value`、`blank`、`error` 或 `ambiguous_zero`。无效的 `prt_` 字段也可能返回零。严格版 `wss` 会拒绝此类零值。停牌成交量允许为零。普通经理字段可能只给当前名单，历史经理请用 `fund_fundmanageroftradedate`。

## 成分、分钟、交易日与快照

```python
members = wind.wset("sectorconstituent", "000016.SH", "2026-12-18")
weights = wind.wset("indexconstituent", "000016.SH", "2026-11-30")
partial = wind.wset("indexconstituent", "000016.SH", "2026-12-18", allow_partial=True)
bars = wind.wsi("159915.SZ", "close", "2026-12-18 09:30", "2026-12-18 10:00", minutes=5)
days = wind.tdays("2026-12-21", "2026-12-25", calendar="HKEX")
n = wind.tdays_count("2026-12-21", "2026-12-25", calendar="HKEX")
snap = wind.rtd_snapshot("159915.SZ")
```

- WSET 仅封装上述两个数据集，校验数量、重复代码和日期。上证 50、沪深 300、创业板指已实测。另设中证 500、中证 1000、科创 50、深证成指、中证 100 的数量规则，未逐只验证。其他指数及基金持仓专题不在支持范围。成分数量匹配不能独自证明身份。
- 成分看 `request_date` 和 `date`。权重看 `weight_date`、`weight_pct` 和 `weight_complete`。完整权重也可能早于请求日。缺失、混合日期、权重和异常时默认报错。显式允许部分结果时保留空值和原始日期，不做归一化。
- WSI 一次一只证券和一个数值字段，返回市场本地时间。允许 1、5、15、30、60 分钟，实测 1、5 分钟。保留源端点，未补停盘时段。交易日列表和计数已测 SSE、HKEX、NYSE。
- RTD 只取单次价格和更新时间，`read_at` 是本机读取时刻，`update_time` 缺少交易日期。未验证连续行情推送。
- WSET 和 WSI 在部分插件版本中会留下后台进程。工具记录新建实例的窗口归属，关闭工作簿并执行 Quit 后，仅在确认为该次新建、隐藏、工作簿清空且仍未退出的情况下回收专用进程。不会批量结束 Excel。

## 数据口径

| 函数 | 返回的 pandas DataFrame | 每批默认规模 |
| --- | --- | --- |
| `wss(codes, fields, trade_date, options="")` | 每个代码一行，列为 `code, date` 和所选字段。date 是请求日 | 100 个代码 |
| `wsd(codes, fields, start, end, options="")` | 每个观测一行，列为 `code, field, date, value` | 不超过 90 天时 12 条序列，长区间 5 条 |
| `edb(indicators, start, end, frequency="D", zero_policy="keep")` | 每个观测一行，列为 `date, series_id, value` | 10 个指标 |

代码和字段可传单个字符串、逗号分隔的字符串或字符串列表。日期可传 `YYYYMMDD`、`YYYY-MM-DD` 或 Python 日期，返回的日期为 `datetime.date`。起止日均包含在内。WSS 和 WSD 的插件选项用分号分隔，如 `TradingCalendar=NYSE;PriceAdj=U`。WSS 的 `tradeDate` 由第三个参数生成。

- **WSS** 适合每个代码、字段返回一个值的查询。保留文本和数字。空白、Excel 错误和已识别的 Wind 报错会使整批失败。
- **WSD** 每条序列使用一对日期和数值列。工具不做前值填充或额外交易日过滤。空白值跳过，零值、负数保留。复权和交易日历按传入选项与插件口径执行。避免改变返回表格布局的选项。
- **EDB** 默认日频 `D`，月频用 `M`。请按指标本身的频率分开请求。实测月度 M1 按日请求会多出大量零值。日期表示观测期，不能据此推断当时已公布。EDB 依赖插件的批注格式和中文表头，升级插件后宜先复测。
- **零值** 可能是真实观测，也可能是插件补出的缺失值。EDB 会跳过空白和指定的缺失标识 `-999999`，其余零值由 `zero_policy` 决定。`keep` 保留，`drop` 删除，`raise` 遇零报错。利率等可能为零的指标请结合来源核实。AlphaHome 的原有任务另行执行各自的过滤规则。

不同资产用不同日历或日期窗口时，可在一个批次中提交多组请求。返回的列表与输入顺序一一对应。

```python
us_nav, cn_price = wind.wsd_jobs([
    dict(code="SPY.P", field="nav", start="2026-12-14", end="2026-12-18", options="TradingCalendar=NYSE"),
    dict(code="159915.SZ", field="close", start="2026-12-16", end="2026-12-18", options="TradingCalendar=SSE"),
])
```

## 运行与排错

每批使用独立后台 Excel 和临时工作簿，关闭后清理。同一 Windows 会话中的请求会排队。可传 `batch_size` 和 `timeout` 调整每批数量和等候秒数。默认 180 秒，包含排队时间，进程启动和退出另有超时保护。部分忙碌的 COM 调用会重试，不会自动重发整个失败批次。查询仍受账号权限和用量限制。

参数错误抛出 `ValueError`，插件返回异常、无法启动或超时抛出 `wind.WindExcelError`。排查时先在 Excel 中试 `=WSS("159915.SZ","close","tradeDate=2026-12-18")`，再用同一账号尝试单个代码、单个字段，检查插件登录、权限、日期、指标和弹窗。建议在已登录的桌面会话中运行。

## 维护

在此目录执行 `uv build --wheel` 生成独立安装包。Python 包和 PowerShell 脚本共用一份实现。AlphaHome 外层保留原有的资产筛选、交易日历和写库逻辑。独立工具只返回数据，不持久化研究结果。

在 AlphaHome 仓库根目录运行离线测试，无需连接 Wind 或数据库。

```powershell
python -m pytest tests/unit/test_wind_excel.py tests/unit/test_global_allocation_daily.py tests/unit/test_global_allocation_expansion.py
```
