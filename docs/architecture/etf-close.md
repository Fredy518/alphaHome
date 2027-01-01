# 三只美国上市 ETF 的复权行情与日更

2027-01-01 验收，行情截止美东 2026-12-31。笔记本沿用本地 AlphaDB，台式机和 NAS 未切换。三只证券与原有 42 只共用 `yahoo_global_etf_returns`，不新增同义表或采集任务。

## 研究口径

| 代码 | 基金及当前基准范围 | 成立日 | 首条交易日 | 行数 | 分配次数 |
|---|---|---|---|---:|---:|
| [URTH](https://www.ishares.com/us/products/239696/URTH) | iShares MSCI World，含美国的发达市场大中盘 | 2012-01-10 | 2012-01-12 | 3,764 | 32 |
| [PBUS](https://www.invesco.com/us/en/financial-products/etfs/invesco-msci-usa-etf.html) | Invesco MSCI USA，美国大中盘 | 2017-09-22 | 2017-09-25 | 2,330 | 38 |
| [IDEV](https://www.ishares.com/us/products/286762/IDEV) | iShares Core MSCI International Developed Markets，美国以外发达市场 IMI，含小盘 | 2017-03-21 | 2017-03-27 | 2,456 | 21 |

取数使用美国当地交易日。成立日至首个交易日不填值，节假日不补零。三只共同的价格样本从 2017-09-25 开始。URTH 不含新兴市场，PBUS 与 IDEV 的加权组合和 URTH 在市值范围、费用与跟踪误差方面均有差异。研究时使用 ETF 市场价格回报，不能标成指数官方净回报、基金净值或个人税后实收。没有下载 MSCI 指数。

| 入口 | 字段与用途 |
|---|---|
| `rawdata.global_etf_returns` | 主键为 `series_id,date`。美元每份收盘价 `value` 已按拆股口径处理。含分配复权价用 `adjusted_close`。除息日的每份分配为 `distribution`，另列 `capital_gain` 与 `split_ratio`。无事件时为空。 |
| `features.global_allocation_levels` | 以 `ETF:URTH`、`ETF:PBUS`、`ETF:IDEV` 为资产标识，USD 的 `level` 为复权价。 |
| `features.global_allocation_rmb_returns` | 显式选 CNY 或 CNH，按美股与该汇率共同有值日期对齐，使用 `previous_date` 确认区间。首条为基准行，回报为空。 |
| `features.global_allocation_source_coverage` | 按来源和证券检查覆盖期与观测行数。 |

```sql
WITH x AS (
    SELECT series_id, date, value, adjusted_close, distribution,
           adjusted_close / lag(adjusted_close) OVER (PARTITION BY series_id ORDER BY date) - 1 AS usd_return
    FROM rawdata.global_etf_returns
    WHERE series_id IN ('URTH','PBUS','IDEV')
)
SELECT * FROM x WHERE date >= DATE '2026-12-01' ORDER BY date, series_id;
```

勿再向复权收益追加分红。累计收益研究用两端的复权价之比。分红日会改写此前的复权水平，历史下载只能证明本次观测版本。盘中策略应在实际收到并验收行情后使用，不能将美东交易日视作北京时间当日开盘可知。

## 运行与保护

- `alphahome/fetchers/sources/yahoo/etf_quality.py` 与原采集适配器供定时和统一任务共用。校验代码、ETF 身份、USD、时区、首日、收盘及复权价格、分配和连续交易日。交易日沿用美股 XNYS 公共日历并与库内日历复核。PBUS 主交易所在 BATS，另两只在 ARCX，遇交易所特有停市需单独复核。
- 每只抓取同一份完整日线，避免跨分红混用两次报价。缺行或缺复权价时可改取同一供应商另一入口的整条序列。缺口仍在、重复、非正值、错标的或复权不一致均失败。绝不将盘中报价或昨收填进空日线。
- 含分配当日复权价格比应等于当日收盘价除以昨日收盘价扣除当日现金分配及资本利得后的余额。相对残差限 0.000003，最新复权锚与收盘价也按此阈值核对。Massive 逐只至少匹配 500 次，重叠收盘价容差一美分，另留极小浮点余量。发生新拆股、原始收盘或既有分配修订时，如历史口径发生冲突，交由人工核查。
- 笔记本任务 `AlphaHome-ETF-Close-Laptop` 于北京时间 06:35 日更，07:45 和 13:30 重试。使用美东 17 时以后的最近交易日，夏令时和节假日按美东日期计算。需当前用户已登录，允许锁屏，错过触发后由 Windows 补跑。同一交易日验收指纹未变时跳过。仅负责这三只，原有标的和后台观察不改。
- `scripts/production/etf_close.py` 只允许固定的本机目标和三只代码。先完成取数再持有短期写锁，事务内核对原始层和研究视图。新增分配触发完整历史复权重算，未发生实质变化的旧行保持不动。失败保留上次通过的数据和错误回执。同次三只整批验收，独立于国内生产链。
- 本地运行目录由注册参数 `-Store` 指定。`target.json` 保存本机目标指纹和三只代码，勿复制到另一主机。`latest.json` 是最近尝试，`accepted.json` 是最近成功版。`runs/<时间>/` 保存执行回执、下载后的标准化序列和改前快照，后两者为 gzip JSON。快照顺序按 `COLUMNS`，改前额外含最后更新时间。回退先停这一个任务，确认当前三只全量指纹等于该批 after，校验备份 before，再在事务内按三只键恢复并复验。若指纹改变，先比较后续批次。
- 发生未识别的历史修订时，先比较两次完整下载、独立行情和发行人事件。不可直接删除旧记录重试。错误触发条件清除后可手动重跑。以下命令在仓库根目录运行，首次无写入提交，第二条为已授权的受限写入。任务已注册时不要重复注册。

```powershell
$store = 'E:\ResearchHub\AlphaHome\v1.5.0\etf-close-laptop'
& .\.venv\Scripts\python.exe -E -s -B -m scripts.production.etf_close --root $store
& .\.venv\Scripts\python.exe -E -s -B -m scripts.production.etf_close --root $store --apply --force
Get-ScheduledTaskInfo -TaskName AlphaHome-ETF-Close-Laptop
```

## 交接

候选版已将三只列入统一 `world_close/yahoo_global_etf_returns` 的 45 只标的。待正式切换获准后，冻结末次成功回执，停用笔记本该项，确认在途进程退出，核对目标端水位和历史一致性，再启用统一任务。若需回退，先确保台式机停止写入。本轮未执行交接。
