# 两融市场、担保证券与公募基金申报

AlphaHome 以四个已注册任务维护三项数据。供应商原始口径位于 `tushare`，同名 `rawdata` 视图用于跨来源访问。筛查视图保留可用字段，无法证明历史数据最早何时送达系统。

| 任务与官方文档 | 数据入口 | 唯一键 | 主要数量与单位 |
| --- | --- | --- | --- |
| [tushare_stock_margin_mkt_d](https://tushare.pro/document/2?doc_id=539) | `features.stock_margin_mkt_d_checked` | trade_date | 余额和交易额为亿元，个人投资者为万名，负债人数为名 |
| [tushare_stock_margin_mkt_m](https://tushare.pro/document/2?doc_id=540) | `rawdata.stock_margin_mkt_m` | month | 保留原始 YYYYMM，month_end 为自然月末日期 |
| [tushare_stock_margin_coll](https://tushare.pro/document/2?doc_id=541) | `features.stock_margin_coll_checked` | trade_date、ts_code | 数量为万股，市值为亿元，guar_ratio 为百分数 |
| [tushare_fund_csrc_new](https://tushare.pro/document/2?doc_id=537) | `features.fund_csrc_new_checked` | report_date、title、status_date、status | 一行对应一个申报进度事件，统计申请数量应先按申报日与标题去重 |

## 使用边界

- 日报与月报的平均维持担保比例按实测均为百分数。2026-11 月末两者都返回 262.3，转为比值时除以 100。日报按官方说明在 T 日晚 20 点前更新前一交易日数据。交易日、月末日、申报日和进度日均不可充当系统实收时间。回测需单独约束可用时点。
- 日报原始入口为 `rawdata.stock_margin_mkt_d`。研究视图屏蔽 2014-01-20、21 对应的 10965.46、11023.13 亿元两个异常值。更正后金额变化时不再匹配屏蔽条件。2015 年部分日报未披露维持担保比例，保持空值。各交易所余额之和只作异常筛查，不用于覆盖市场日报，日末和月末数字也分别保留。
- 担保券原始入口为 `rawdata.stock_margin_coll`。源序号有重复和跳号。研究视图中当期数量减去上期数量和本期变动后，绝对差超过 1 万股时标记 `change_check='review'`，数量字段缺项时标记 `missing`。两类都将变动量置空，仍保留当日数量和市值。此阈值供质量筛查，未对公司行动作归因。跨期研究还需核对北交所等证券换码。
- 申报原始入口为 `rawdata.fund_csrc_new`。研究视图排除状态日早于申报日的事件，省去会随审批结果回写到旧行的 `has_license`。筛选历史进度先限定 `status_date`，再汇总申请。同日多状态均保留。供应商类型在视图中为 `vendor_type`，不宜直接依此认定 ETF。标题变化可能对应同一个产品。

## 日常运行

在仓库根目录使用本项目虚拟环境。数据库和令牌从 AlphaHome 当前配置读取。初次部署前运行预览，核对对象后添加四张来源表、四张映射和三张研究视图。已存在的研究视图不会被自动替换。

```powershell
.\.venv\Scripts\python.exe -m scripts.maintenance.install_tushare_margin_funds
.\.venv\Scripts\python.exe -m scripts.maintenance.install_tushare_margin_funds --apply
.\.venv\Scripts\python.exe -m scripts.production.data_updaters.tushare.margin_funds_daily
.\.venv\Scripts\python.exe -m scripts.production.data_updaters.tushare.margin_funds_daily --check-only
```

日更调用通用生产采集器，固定四个必需任务。首次运行从默认起点取数。日表回看 45 天，月表回看 125 天且仅取已结束月份，按最多 60 个月分段。担保券从 2015-04-28 开始，按沪市交易日逐日提取，日更回看 10 天并排除当日。日期窗口以库内最新日期为锚点。基金进度可能在最初申报数年后才更新，故每天按申报日分 60 天小段回扫，达到分页上限则对半拆分。单日饱和时报错。旧键消失时保留原记录并报告失败，需核对供应商撤回或更名。相同内容重复采集不会改写记录或更新时间。

Windows 任务为 `AlphaHome-Tushare-Margin-Funds-Daily`，每天本机 21:15，使用当前用户普通权限和登录会话，错过后可补跑，失败后每 30 分钟重试，最多两次。并发实例自动忽略。若以后改用另一套统一日程，先停用本项以免重复请求。

```powershell
# 新机器首次安装
.\scripts\production\data_updaters\tushare\install_margin_funds_schedule.ps1 -Install
# 核查及暂停
Get-ScheduledTaskInfo -TaskName AlphaHome-Tushare-Margin-Funds-Daily
Disable-ScheduledTask -TaskName AlphaHome-Tushare-Margin-Funds-Daily
# 仅在不再需要独立日程时注销，保留所有数据
Unregister-ScheduledTask -TaskName AlphaHome-Tushare-Margin-Funds-Daily
```

## 验收与故障处理

`logs/tushare_margin_funds/` 每次保存日志及 JSON 结果。按 `run_id` 在 `receipts/` 追查生产回执。采集成功、终态回执存在且质量硬检查全部通过，才返回退出码 0。只读模式仅检查数据库。日志和数据库更新时间不能反推供应商首发时刻。

- 依据 SSE 日历，晚间应至少覆盖最近一个开市日的前一交易日。逐日比对市场日报和担保券。已复查的源端空白单列，日报为 2014-12-10、16，担保券为 2018-12-25、2020-12-07、2024-03-29。其余缺口、非交易日、担保券数量较上个有数日期锐减超过 5% 或近期核心值越界均报错。
- 日月余额分项误差上限 0.1 亿元，兼容历史一位小数。日报与已有分交易所汇总偏差超过 5% 且未经隔离时报错。月报缺失在月末后 10 日内先提示等待，此后报错。近期月末差异、申报进度倒序数高于验收基线和连续 14 日无新进度单列提醒。阈值为本地运维选择。
- 如果出现意外缺口，先按日期复取并检查返回键。历史区间超出 SMART 回看时，通过 AlphaHome 手动采集指定表和受影响日期范围，然后执行只读复查。担保券手工重拉按交易日切片。申报的范围条件是申报日。不要将缺少的源行填零，也不要按交易所汇总拼成市场日报。
- 范围内变更是增量建表、可追溯写入和非物化筛查视图。如需暂停先停日程。仅在确认没有依赖后，按研究视图、映射、来源表的顺序另行处理数据库对象，保留回执。
