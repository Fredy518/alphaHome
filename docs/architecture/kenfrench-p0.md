# Kenneth French 美国研究组合 P0

## 使用范围

数据来自 [Kenneth French Data Library](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html)。保留 [30 行业](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/det_30_ind_port.html)、[49 行业](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/det_49_ind_port.html)、[规模组合](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/det_port_form_sz.html)、FF3、FF5 及 Mom 的日、月文件和两份 SIC 分类。14 份 ZIP 位于正式库及 NAS 镜像。本地研究使用，未把文件提交到代码仓库。遵守源文件的版权声明。

组合收益使用官方普通收益文件。数据反映美国市场，未换算人民币，不能当作可成交价格或基金净值。日频使用文件交易日，月频用自然月末标记报告期。月度分析使用原生月收益。不要对等权日收益复利后替代月文件，也不要把同名行业、因子跨分类或模型拼接。

| 当前查询入口 | 业务键及字段 |
|---|---|
| `rawdata.kenfrench_industry_return_daily` | trade_date、n_industries、industry、weighting |
| `rawdata.kenfrench_industry_return_monthly` | month_end、n_industries、industry、weighting |
| `rawdata.kenfrench_industry_characteristics` | month_end、n_industries、industry，返回 n_firms、avg_firm_size（官方 Average Firm Size 原值） |
| `kenfrench.industry_definition` | n_industries、industry，返回 description、sic_ranges。剩余类别须参照全部定义 |
| `rawdata.kenfrench_factor_return_daily`、`rawdata.kenfrench_factor_return_monthly` | trade_date 或 month_end、model、factor。model 取 ff3、ff5、mom。RF 在两个模型中保留 |
| `rawdata.kenfrench_size_return` | obs_date、freq（D/M）、portfolio、weighting。规模分组为 3、5、10 档三套，不能合并成互斥的 18 档 |
| `kenfrench.portfolio_characteristics` | family='size' 时给出规模组合的月度公司数、平均规模 |
| `rawdata.us_bill_monthly_return` | series_id='RF_1M'，date 为自然月末，value 为 FF3 的月 RF 百分数，保留原入口 |

VW 为市值加权，EW 为等权。return_pct 的 1 表示 1%，return_decimal 的 0.01 表示 1%。缺失为 SQL NULL，单独保留 0。规模原文件的非正市值占位列不进入研究视图。月度 2-Dec 至 9-Dec 对应日频 Dec 2 至 Dec 9，p0_field.original_label 留存原名。行业 Chips 是电子设备组合。公司数量随时间变化，不能解释为当日开盘已知的成分清单。

```sql
SELECT r.month_end,r.industry,r.return_decimal,c.n_firms
FROM rawdata.kenfrench_industry_return_monthly r
JOIN rawdata.kenfrench_industry_characteristics c
  USING (month_end,n_industries,industry,release_id)
WHERE r.n_industries=49 AND r.weighting='VW' AND r.industry='Softw'
ORDER BY r.month_end DESC LIMIT 12;
```

## 版本与可知时间

- `kenfrench.p0_vintage` 按 release_id 标识整批，包含 crsp_month、observed_at（整包下载完成）、accepted_at（事务内登记时间）、manifest、quality。时间戳均带时区。采用可见的已提交事务。盘内严格回放还要给提交和策略执行留出延迟。
- `kenfrench.p0_archive` 按 SHA-256 保存原始 ZIP、首次入库时的整包接收时间和官网 URL。每次下载均由官网重新核对。完整清单摘要相同则不增加版本。不同 ZIP 即使属于同一 CRSP 月也能记录，未变化的文件复用。
- `kenfrench.p0_panel` 按 panel_id、obs_date、release_id 只追加新增或有值变化的向量。面板键由数据组、频率和指标组成，N 为公司数，AVG 为平均规模，F 为因子。当前视图的 release_id 表示整批，changed_in 表示该日期整个向量最后发生变化的批次。列的业务含义按对应整批的 `kenfrench.p0_field` 解释。
- 历史回填是此次取得的修订版。首版前的系统实收历史不可证明。发布月份、报告日期、系统第一次看到、最终入库四者不可混用。官网可能重建整个历史，详见[CRSP 变化](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/changes_crsp.html)。首版前做按接收时间查询应为空。
- 回测固定已存在的 release_id，并将其与清单摘要写入研究底稿。下面查询第 1 批。按可知时间选版时，将 chosen 的条件改为 accepted_at 不晚于决策时间，按 release_id 降序取第一条。函数参数是含边界的版本上限。

```sql
WITH chosen AS (
    SELECT release_id FROM kenfrench.p0_vintage WHERE release_id=1
)
SELECT p.obs_date,f.code,p.vals[f.slot]/100 AS return_decimal,
       v.release_id,p.release_id AS changed_in
FROM chosen v
CROSS JOIN LATERAL kenfrench.panel_at(v.release_id) p
JOIN kenfrench.p0_field f ON f.release_id=v.release_id AND f.panel_id=p.panel_id
WHERE p.panel_id='ind49.M.VW' AND f.code='Softw'
ORDER BY p.obs_date DESC LIMIT 12;
```

## 运行

笔记本为唯一正式发布端。使用已登记的本机 AlphaDB 集群和库标识，普通采集不做 DDL。NAS 按原有镜像任务接收，台式机可用只读账户访问。观察期候选库及其任务不做变动。

```powershell
# 无参数为在线预览，--apply 读取官网整包并原子提交，--verify 不联网且只读数据库
.\.venv\Scripts\python.exe -I -B -X utf8 scripts/production/kenfrench_p0.py
.\.venv\Scripts\python.exe -I -B -X utf8 scripts/production/kenfrench_p0.py --verify 1
.\.venv\Scripts\python.exe -I -B -X utf8 scripts/production/kenfrench_p0.py --apply
Get-ScheduledTaskInfo -TaskName AlphaHome-KenFrench-P0-Monthly
Get-Content "$HOME/.alphahome/kenfrench/last.json"
```

首次部署需先核验已存在的 kenfrench.us_bill_monthly_return、备份和两端登记。结构见 [SQL](../../scripts/database/kenfrench_p0.sql)。镜像环境须先做空表双端登记、源端增量触发器和 NAS 独立写保护，再用预览的 manifest_sha256 运行 `--apply --expect <摘要>`。在已部署环境不要重跑 DDL。若丢失本机计划任务，可用 [注册入口](../../scripts/production/register_kenfrench_p0.ps1) 恢复，拒绝覆盖已有同名任务。

计划在本机 12:55 检查 FF3 月文件是否改变。每周三强制全检一次，发现其他文件单独修订。下载中断、文件分批发布导致的 CRSP 月不一致、历史键丢失、列顺序变化、异常缺失、日期或 RF 校验失败都会令整批停止。已有发布版保留。超过或达到 65 天未更新则改为每日整包核对并返回 2 预警。0 为成功，1 为失败。任务失败每 45 分钟重试，最多两次。每次执行回执保存在用户目录 .alphahome/kenfrench。使用当前用户登录会话，可锁屏，错过触发时补跑，关机期间不执行。正常月更不依赖聊天窗口。

初版可重放 202610 快照。日期跨度、周六交易日、缺失值和同名因子差异见各批 quality。FF3 和 FF5 的 SMB 分别保留。两个模型月 Mkt-RF 的不同仅作为诊断，RF 不同会阻断整批。遇到历史修订疑点可冻结研究版本、对比相邻批次，后续经核验的新公开文件按新版本追加。不要直接回写旧版面板或在 NAS 上自行修数。
