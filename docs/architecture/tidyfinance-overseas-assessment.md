# AlphaDB 海外数据接入评估 · tidyfinance 1.1.0

后续落地见 [AlphaHome 1.3 笔记本验收与使用说明](overseas-1.3.md)。下文保留方案评估时点的范围和测试结果。

核查日 2026-12-30。范围是数据供给、采集质量和接入方案。未启动投资策略研究，未写入生产库、改变 NAS 或修改调度。

## 结论

建议在 AlphaHome 增加独立的 Python tidyfinance 采集进程，先做目录发现、标准化和不同来源的核对。数据按原提供方和产品分表。继续运行[现有 Kenneth French 直采](kenfrench-p0.md)，优先补海外区域因子、反转与有发布日期版本的美国宏观面板。保留原文件、版本证据和原始单位，只有通过逐值核验的产品才能纳入现有月更。

- [完整目录](tidyfinance-catalog-1.1.0.csv)共 338 个类型键、17 个数据域。12 项已有 French 数据，20 项为 P0，156 项列入 P1 候选，另有 1 项 P1 限用，134 项为 P2 候选，3 项优先复用，7 项需授权，5 项模拟数据排除。候选仅供按需挑选。
- 比对 [Python 发布包](https://pypi.org/project/tidyfinance/1.1.0/)实际函数输出和 [R 发布包](https://cran.r-project.org/web/packages/tidyfinance/index.html)源码列表，338 个类型键相同。只在 Python 端做了下载。R 端未运行，不能据此推断解析结果相同。
- 59 次参数化试取覆盖 45 个目录键，57 次非空，2 次失败。成功指有返回，并非满足入库条件。不同发布年份、地区、频率和参数组合会增加调用次数。目录中 FF 的 297 项按键后缀分为月 191、日 104、周 2，断点数据仍以原文件实际频率为准。非 FF 的单个键有时可代表上百条序列。
- 时点快照、入库前预演、真实生产回填是三个状态。当前 20 项新增 P0 已有本地预演文件，生产表仍维持原有范围。

## 17 个数据域的取舍

下表的覆盖来自指定版本和参数，日期指观测期。未列到的参数不推定可用。接口说明见 [Python 目录](https://python.tidy-finance.org/reference/) 和 [R 调用说明](https://r.tidy-finance.org/reference/download_data.html)。

| 数据域 | 条目 | 实际内容和本次证据 | 建议 |
|---|---:|---|---|
| Fama-French | 297 | 美国及国际市场因子、单项特征、交叉分组、行业、不含分红、断点。已覆盖的 12 份主文件另有两份 SIC 分类 | P0 补区域与反转。P1 补分组与断点。多区块用原文件 |
| FRED | 3 | 自选序列、MD 月度、QD 季度。取到 2026-11 两张面板和 2024-10 月度历史版 | P0 先建版本层。普通序列复用现有 FRED |
| Global Factor Data | 1 | JKP 的特征收益、底层分组、行业、NYSE 断点、极端收益处理阈值。已取美、日、中国内地、中国香港及全球因子样本 | P1 限非商业，单独隔离，行业可用性按产品查 |
| Open Source Asset Pricing | 1 | 2026.10 发布版的文档 331 条，212 个 Predictor、114 个 Placebo、5 个 Drop。多空表 1,200 月 × 212 列，最晚 2025-12 | P1 先收说明与多空收益，实证、安慰剂和弃用信号分开。个股特征另评授权、容量 |
| Tidy Finance | 6 | 组合规格、收益、成本、变量时效、拼接 RF、短期标普高频样本。规格总数 4,105,728，179 个排序变量 | P1 取规格目录和少量指定 ID。高频只作教学样本，RF 与库内区分 |
| Global Q | 6 | 日、两种周、月、季、年。月频默认到 2024-12，指定 2025 文件到 2025-12，共 708 月 | P1 增长预期等风格基准，按年份探测新版 |
| Economic Policy Uncertainty | 2 | 美国新闻版 1900-01 起，三分项版 1985-01 起，均至 2026-11 | P1 两版分存。不是全部国家 EPU |
| Ludvigson | 1 | 宏观、金融、实体三类不确定性。默认样本 1960-07 至 2026-06 | P1 保留期限及发布滞后，不外推 |
| Pastor-Stambaugh | 1 | 流动性水平、变化和组合收益相关字段。1962-08 至 2025-12 | P1 分清状态量与可交易收益 |
| Baker-Wurgler | 1 | 1958-01 至 2025-12。原始及正交情绪指标和相关输入 | P1 区分全样本估计和当时可知，部分字段缺失 |
| Damodaran | 1 | 行业资本成本 WACC。美国 2025 参数返回 96 行，含行业公司数、贝塔、股债成本等 | P2，核实年份、币种及总计行。此入口不含 NYU 全库 |
| Goyal-Welch | 3 | 月、季、年预测变量。月频 1926-12 至 2023-11。返回的 rp_div 使用下一期收益 | P2 历史基准。未来收益只能作为标签，禁止进入当期特征 |
| Stambaugh-Yuan | 1 | 错误定价组合，月频 1963-01 至 2016-12 | P2 历史对照，不能假设可日更 |
| Index Constituents | 1 | 20 个指数入口。S&P 500 返回 504 个不重复代码，来源含 ETF 持仓 | P2 从首次观察起留快照，不作为历史官方成分表 |
| Stock Prices | 1 | Yahoo 样本 MSFT，限定日期得到 22 行 | 复用 Massive 和 Yahoo，核对调整价、币种、分红和退市 |
| WRDS | 7 | CRSP 日月、Compustat 季年、CCM、FISD、TRACE Enhanced | 需要对应授权，未登录、未下载。没有订阅时不构成免费个股历史 |
| Pseudo Data | 5 | 模拟 CRSP、Compustat 和映射 | 仅隔离单测，禁止进入真实行情、回测及生产数据 |

### 最值得单列的增量

1. **跨国行业和因子**。[JKP 官方](https://jkpfactors.com/data)公布 153 项特征和 13 个主题，数据采用 CC BY-NC 4.0。库内的可选列表与不同产品的实际覆盖要分开。本次行业清单有 78 个地区代码，世界市场动量可取，world 行业调用失败。以下全为默认 vw_cap 月度样本，保留 n、地区、频率、分类与加权方式。不得与本地股价指数、ETF 净值或 French 等权收益直接互换。个人研究数据和部门业务应独立存放，未取得相应许可前不转作业务使用。
2. **交易摩擦与方法选择**。[Factor Library](https://huggingface.co/datasets/tidy-finance/factor-library) 与[规格网格](https://huggingface.co/datasets/tidy-finance/factor-library-grid)能按形成滞后、调仓周期、交易所断点、权重和微盘过滤检索。同一个变量对应多套规则。实际取到 ID 1 的收益和成本，1960-01 至 2025-12，792 个月逐键对齐。成本包含换手、多种价差估计、价格冲击、微盘占比。估计成本不能原样代替真实费率。[接口文档](https://python.tidy-finance.org/reference/download_tidy_finance.download_factor_library_ids.html)提示，缺少有效多空收益的月份可能记为 0。先存目录和版本，只拉目标 ID，避免整库下载。
3. **可追溯的信号字典**。[OSAP](https://www.openassetpricing.com/data/)可连接论文定义、信号分类、样本期、复现质量与多空收益。保留发布分支，按信号核对起止月份。未批量下载个股预测变量。与 JKP、Factor Library 之间需要按变量定义、筛选、滞后、加权及币种做映射，不能按名字去重。

| JKP 行业样本 | 观测月份 | 行数 | 覆盖 |
|---|---|---:|---|
| 美国 GICS | 1999-07 至 2025-12 | 3,291 | 11 类 |
| 中国内地 GICS | 同上 | 2,840 | 11 类 |
| 中国香港 GICS | 同上 | 3,177 | 11 类 |
| 日本 GICS | 同上 | 3,258 | 11 类 |
| 美国 FF49 | 1926-01 至 2025-12 | 44,469 | 49 类 |

每个市场的行业面板都有缺口。11 类指全样本出现过的分类数。不同国家行业数量、交易货币和权重不可凭字段名推断。

## 接入前必须处理的实测差异

### French

[Python 实现说明](https://python.tidy-finance.org/reference/download_open_source.download_data_factors_ff.html)明确只返回第一张表。49 行业因此仅有市值加权；等权、公司数、平均规模及分类不能靠此返回重建。月标签是月初，AlphaDB 使用月末。两边先按年月和行业对齐，再统一单位比较。

| 核验范围 | 有效数值一致 | 源缺失被误当收益 |
|---|---:|---:|
| FF3、FF5、Mom 月 | 10,574 | 0 |
| 49 行业月 VW | 56,128 | 2,868 |
| 49 行业日 VW | 1,224,390 | 67,250 |

共 1,291,092 个有效值，绝对差超过 1e-12 的为零。缺失编码 -99.99 除以 100 后成为约 -0.9999，不能用浮点数精确等号处理。先在原始百分数中按十进制识别 -99.99 和 -999，恢复为 NULL，再校验非空返回。不同数据源不得套用同一缺失填充规则。

### 美国宏观面板

[圣路易斯联储发布页](https://www.stlouisfed.org/research/economists/mccracken/fred-databases)有按月份命名的文件和历史版本包。本机在 2026-12-30 访问默认 latest，两张表的最后观测都为 2025-09。显式指定 2026-11 后，月度为 1959-01 至 2026-10，814 个月、126 项；季度为 1959Q1 至 2026Q3，271 季、245 项。版本标签不是发布日期，月底也不能冒充系统收件日。

- MD 两版对比以 2024-10 和 2026-11 交集为准，126 个同名字段、789 个共同月。97,391 对两边非空，24,050 对绝对差超过 1e-9，约 24.7%。可能包含修订、重新定基和定义调整，不直接归为录入错误。
- QD 的第二行是 factors，第三行才是 transform。1.1.0 的自动转换在该版本将 0 当转换码并报错。试装使用 transform=False，保留官方原值，另按行标签定位 1 至 7 的变换码。未将自动变换结果入库。
- 实库 fred.global_economic_indicators 已有 26 个序列，按代码与本次 MD 和 QD 分别直接重合 4、6 项。另有专项利率表、Wind 和费城联储发布值。这只反映同名重合，不能用列数减法推断净新增。
- [Tidy Finance RF](https://python.tidy-finance.org/reference/download_tidy_finance.download_data_risk_free.html)拼接不同期限国库券。与 FF3 月 RF 共同的 1,114 个月中，有 821 个月差异超过 0.5 个基点，禁止覆盖既有 RF。

## 首批建议及本地验收

| 建议的 P0 | 对象 | 验证结果 |
|---|---|---|
| A | 七个区域各自的五因子和动量，月频共 14 份。发达、发达除美国、欧洲、日本、亚太除日本、北美、新兴 | 14 份逐项与官网 ZIP 核对。新兴 RMW 自 1991-07、CMA 自 1992-07 才有效，先前 24 和 36 项空值已保留 |
| B | 美国短期反转和长期反转，日、月共 4 份 | 日频分别从 1926-01-26、1930-03-20 起。月频分别从 1926-02、1931-01 起 |
| C | FRED-MD、FRED-QD | 两份指定版逐值核对。入库前另做历史发布版全量回填与时间映射 |

20 份本地预演共 244,484 个数据位置，241,325 个有效，3,159 个空值。按官方文件逐格比对、按日或自然期末建标签。60 个 French 缺失和 3,099 个宏观缺失保留为空。尚未接入正式库。建议 A 与 B 新建独立的 French 扩展发布批次，C 按版本独立发布，不扩大现有美国 14 文件任务的失败范围。

## AlphaHome 接入约定

- Python 工程以独立 venv 调用，锁定 1.1.0 和依赖。本次环境解析出 pandas 3.1.2 与 NumPy 2.6.0，超出现有 AlphaHome 主环境约束，不改主环境。R 保留为第二实现的候选。
- 按上游归属设置源名，如 kenfrench、fred、jkp、osap。tidyfinance 作为适配器和版本元数据。分开保存 observation_period、source_vintage、release_time、first_observed_at 和 accepted_at。无证据的发布日期留空。
- 原件层保留 URL、请求参数、来源、获取时点、文件摘要和许可状态。校验层负责价格或收益口径、键、币种、时间、缺失、重复、最小覆盖和与上一版的变化。收件失败、空返回、历史日期退步、列含义或缺失编码变化均不发布。
- 不在现有日更里增加大批外网依赖。建议每周探测 French 扩展与宏观文件目录，按实际版本触发。季度或年度型数据按新发布批次触发，批量因子仅按白名单 ID 和修订号拉取。新的建表动作先完成双端变更回滚预演和镜像登记，再由正式库发布。
- 限用来源须独立准入。WRDS 未做凭证验证；不因目录可见而判定拥有访问权。公共可下载仅证明本次能取，外部分发、业务使用和许可范围另核。

## 复核路径

以下命令从项目根目录执行，使用全新的隔离目录。原样复跑时外部源可能已经修订。原样本和 manifest 必须冻结，跨批比较需检查原件摘要。

```powershell
$d = 'artifacts/tidyfinance_review_new'
uv venv --python .venv/Scripts/python.exe "$d/venv"
$p = "$d/venv/Scripts/python.exe"
uv pip install --python $p 'tidyfinance[excel,scraping,pandas]==1.1.0'
$env:PYTHON_DOTENV_DISABLED = '1'
& $p -I -B scripts/validation/tidyfinance_probe.py --out "$d/trial" --samples --probe all
curl.exe -fsSL 'https://cran.r-project.org/src/contrib/tidyfinance_1.1.0.tar.gz' -o "$d/r.tar.gz"
& $p -I -B scripts/validation/tidyfinance_catalog.py $d "$d/catalog.csv"
& $p -I -B scripts/validation/tidyfinance_stage.py $d --fetch
```

[试取](../../scripts/validation/tidyfinance_probe.py)含两个边界用例，任何失败或空结果退出 2，须审阅 checks.jsonl。[目录](../../scripts/validation/tidyfinance_catalog.py)只解析 R 源码中的注册项。[暂存](../../scripts/validation/tidyfinance_stage.py)限定 2026-11 宏观批次及 18 份 French 扩展，移除 --fetch 可对已保存原件本地复验。版本升级时重审。仓库中不附原数据。

[对账脚本](../../scripts/validation/tidyfinance_reconcile.py)读取同一目录下的 alpha.csv 和 codes.json。使用本地只读连接，在同一版本导出行业与因子面板（CSV 表头 panel_id、obs_date、vals，vals 为逗号连接文本、空值写 NULL）及字段映射（panel_id 到按 slot 排序的 code 列表）。首次对账针对 release_id=1。脚本返回 2 表示未经修正的库输出不适合直接发布。

```sql
SELECT panel_id,obs_date,array_to_string(vals,',','NULL') AS vals
FROM kenfrench.panel_at(1)
WHERE panel_id IN ('ff3.M.F','ff5.M.F','mom.M.F','ind49.M.VW','ind49.D.VW')
ORDER BY panel_id,obs_date;

SELECT json_object_agg(panel_id,codes) FROM (
  SELECT panel_id,array_agg(code ORDER BY slot) AS codes
  FROM kenfrench.p0_field WHERE release_id=1 GROUP BY panel_id
) t;
```
