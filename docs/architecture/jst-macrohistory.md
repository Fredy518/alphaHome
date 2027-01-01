# JST Macrohistory 年度历史数据

2027-01-01 在笔记本 AlphaDB 上接入。数据来自[官方发布页](https://www.macrohistory.net/database)，首个入库版本为 R6，覆盖 1870–2020 年。数据限个人非商业研究，按 [CC BY-NC-SA 4.0](https://www.macrohistory.net/database/licence-terms/) 及作者要求署名和共享。机构业务、客户材料、对外产品与授权范围以外的用途需先解决许可。本次没有开通远端访问。

## 取数

统一从 AlphaDB 的 `overseas_local` 查询。年度键是 `(iso, year)`，按版本查询须再加 `edition_id`。原始 59 列中只有 `crisisJST`、`crisisJST_old`、`JSTtrilemmaIV` 映射为 `crisis_jst`、`crisis_jst_old`、`jst_trilemma_iv`。其余名称沿用原文件。精确映射、中文释义与单位见 `jst_dictionary`。

| 视图 | 内容和使用边界 |
|---|---|
| `jst_country_year` | 最新通过验收的完整国年面板，首版 2,718 行。 |
| `jst_returns` | 股票、国债、短票、住房的本币名义总回报和 CPI 平减后实际回报，均为小数。保留缺测网格。 |
| `jst_crises` | 新旧口径起点并集，选用现口径须过滤 `crisis_start=1`。空值不代表无危机。 |
| `jst_versions` | 数据版本、接收时间、验收时间、有效区间、原件摘要、许可和引用。 |
| `jst_history` | 各版完整面板，可指定版本或按系统已验收时间查询。 |
| `jst_changes` | 相邻版本的字段差异。标记新增年度、修订、补值、变缺。首版为空。 |
| `jst_dictionary` | 每个字段一行，包含原名、数据库名、类型含义及使用提示。 |

```sql
SELECT iso, year, tloans/nullif(gdp,0) AS credit_gdp, debtgdp, crisis_jst
FROM overseas_local.jst_country_year
WHERE iso IN ('USA','GBR','JPN') ORDER BY iso, year;

SELECT iso, year, asset, nominal_return, inflation, real_return, interpolation_flag
FROM overseas_local.jst_returns
WHERE nominal_return IS NOT NULL AND year >= 1950
ORDER BY iso, year, asset;

SELECT iso, year, crisis_start, old_start
FROM overseas_local.jst_crises WHERE crisis_start=1 ORDER BY year, iso;
```

跨国使用贷款/GDP 前先核对两者币种、金额倍率和货币单位变更。原始名义金额不能直接跨国相加。利率 `stir` 和 `ltrate` 为年百分数，不能当作债券持有期回报。实际回报计算为 `(1+名义回报) × 上年CPI / 当年CPI − 1`，缺相邻年不跨年填充。住房总回报包含租金。股票总回报保留原值，不能用股息加价差强制覆盖。空插补标记不保证该值来自直接观测。文本代码 `NA` 保留为字符串。

R6 的 18 国中没有中国。加拿大、爱尔兰缺四类资产回报。以四类齐全为条件得到 1,846 个国年。JST 和美国 Kenneth French 的覆盖市场和计算口径不同，禁止直接把两者首尾拼接。详见[数据字典](https://www.macrohistory.net/app/download/9834516169/JST_documentationR6.pdf?t=1676279836)、[更新说明](https://www.macrohistory.net/app/download/9918957869/JST_RORE_Documentation_R6.pdf?t=1658254098)和[危机年表](https://www.macrohistory.net/app/download/9844625569/JSTcrisis_chronology.pdf?t=1616702593)。

## 版本与回退

`year` 是统计年。`observed_at` 是本版收件时间。`accepted_at` 是本库发布验收时间。首次接入前没有系统时点版本。历史研究只能称为按所选版本重建，不能当作年末已经掌握的数据。首版可用时间以实际数据库为准。用下列方式固定当时已验收的版本，避免自动取到后来修订值。

```sql
SELECT edition_id, source_version, observed_at, accepted_at, valid_until, raw_sha
FROM overseas_local.jst_versions ORDER BY edition_id DESC;

WITH cutoff AS (SELECT timestamptz '2027-01-01 12:00:00+08' AS as_of)
SELECT h.iso,h.year,h.eq_tr,h.housing_tr,h.edition_id
FROM overseas_local.jst_history h CROSS JOIN cutoff
WHERE h.accepted_at <= cutoff.as_of
  AND (h.valid_until IS NULL OR cutoff.as_of < h.valid_until)
ORDER BY h.iso,h.year;
```

原文件、Excel 对照件、下载页和许可快照由 `asset` 保留。按 `edition → section → member → segment → item` 保留版本与原始字段。材料路径及核验摘要在 `edition.descriptor`。源版本号相同但数据文件内容修订时追加完整版本，已见的过期版本不能回写。单纯网页变化不产生新数据版。失败事务整体回滚。已发布后发现问题时，研究查询可立即用 `jst_history WHERE edition_id = 已核准的历史编号` 固定上一版，再按证据处理更正，避免删除已发布记录。

## 自动更新及人工复核

沿用 `AlphaHome-Overseas-Laptop` 每日北京时间 13:40 检查。需要 Windows 用户登录，支持锁屏和错过触发后补跑。JST 组每隔 30 天到期一次，到期核对官方许可文本、同一发布版本的两种文件和完整内容。未到期跳过，失败保留上一次成功日期，下次再试。官网如更改交付域名、许可、字段、国家范围，或删除已有键及核心数据，将停止该组发布，检查后再更新约束。不得把下载失败标记成无变化。

```powershell
& .\.venv\Scripts\python.exe -I -B -m alphahome.overseas
& .\.venv\Scripts\python.exe -I -B -m alphahome.overseas --preview jst
& .\.venv\Scripts\python.exe -I -B -m alphahome.overseas --refresh jst
& .\.venv\Scripts\python.exe -I -B -m alphahome.overseas --verify
```

首条只读显示覆盖范围，第二条取回原件并校验，第三条会写入明确指定的 JST 组，末条检查整套海外版本库。运行目录通过 `--root` 查询，关注 `last_success.json`、`scheduler.json`、单次目录的 `job.json`、`jst_quality.json` 和 `acceptance.json`。日常任务与候选统一入口共用同一份注册表。向其他主机部署前重新核验非商业访问控制、复制和备份范围。不可直接启用全表逻辑复制。

## 引用

按[作者说明](https://www.macrohistory.net/database)记录取数日期、版本及用途对应文献。本次取证于 2027-01-01。

- Jordà, Schularick & Taylor (2017). Macrofinancial History and the New Business Cycle Facts. NBER Macroeconomics Annual 31.
- Jordà, Knoll, Kuvshinov, Schularick & Taylor (2019). The Rate of Return on Everything, 1870–2015. Quarterly Journal of Economics 134(3), 1225–1298.
- Jordà, Richter, Schularick & Taylor (2021). Bank Capital Redux: Solvency, Liquidity, and Crisis. Review of Economic Studies 88(1), 260–286.
