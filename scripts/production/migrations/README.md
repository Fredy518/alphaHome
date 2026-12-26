# 生产数据库迁移顺序

迁移校验使用原始 SQL 字节。主库及 FundPos 迁移默认用 LF 检出。已部署的 `20261224_g_factor_quality.sql` 有一行使用 CRLF，根目录 `.gitattributes` 将该文件按原始字节保存。请勿对已执行的文件批量改行尾。出现校验差异时先比较 Git 原始文件与迁移账本，不能修改账本来跳过校验。另见[本次生产迁移和验证记录](../../../docs/development/production-migration-verification-20261226.md)。

`manifest.json` 是本目录的执行清单。`depends_on` 指定本目录内的先决迁移，`requires` 列出其他数据域应先提供的关系和列，`creates` 用于阻断未登记对象，`touches` 记录会被后续步骤改变的关系。安装器按依赖拓扑排序，相互独立的步骤按清单顺序执行。只选择一个目标时，只加入该目标依赖的步骤。

## 依赖与检查

从 2026-12-26 起，计划生成、重复执行和迁移提交前均校验已生效的结构。结构基准保存在 [managed_shapes.json](managed_shapes.json)，独立于已登记 SQL 和原迁移校验和。按已登记步骤的依赖顺序叠加结构变化，同一对象采用最后生效的版本。不重复执行可能随业务数据改变的历史数据断言。

基准取自 PostgreSQL 17 隔离库。按清单顺序从基础结构逐步应用迁移，固定 `search_path = pg_catalog, public`，调用迁移器的 `managed_shape`，仅保存新增或发生变化的关系摘要。表检查列、类型、默认值及约束。四个投影外部字段的视图检查输出字段名称和类型类别，G 视图只检查新增的七个字段。其他受管视图还校验定义。PIT 代理列和天软主键按迁移负责的部分单独检查。

新增迁移时，在独立空库生成并复核这一阶段的变化，保留此前步骤的基准。遇到 `Recorded structure differs` 时，用隔离库与目标库的目录信息定位差异，不能将目标现场直接覆盖成新基准。

| 迁移 | 上游与前置检查 |
|---|---|
| Wind P0 表和基础字典 | P0 视图读取 `rawdata.macro_bond_rate`。字典步骤补齐 21 条定义，不覆盖现有同键定义。 |
| Wind 共享历史 | 先有 P0 表和视图，建立 P1、共享归档以及 `p0_source_time` 等约束。 |
| Wind 月末历史 | 依赖共享历史和 FTM 初始表，以及 A 股交易日历和全球交易日表。 |
| 海外估值扩展和 2010 年历史 | 海外扩展依赖月末历史及 P0 字典。先验证 SPX 的三项模板字段，再扩展估值字典，最后更新 2010 年起的视图。 |
| 信用利差与航运 | 依赖共享历史提供的来源约束、P1 观测和共享归档。 |
| Wind 指数 FTM | 顺序为初始表、47 指数范围、发布日覆盖。覆盖迁移需要 `rawdata.index_basic` 对每个指数提供唯一且非空的发布日期。`rawdata` 映射依赖初始 FTM 表，冲突的 Tushare 或未登记同名对象会阻断。 |
| Tinysoft 财务期次 | 先有 `tinysoft.fina_pit_ext`。检查主键及报告期非空，再增加报告期键。 |
| FTTM 一月质量 | 先有行业与指数 PIT FTTM 表及行业收益观察物化视图。核对旧版一月质量标记。 |
| G 因子质量视图 | 先有 G 因子表和周度运行账本。 |
| 发行人财务证据和估值 | 独立步骤。已核验财务证据种子包含 4 条记录；指数发行人估值的历史观察值由原有核验导入流程负责。 |

空库安装先建立相应数据域的基础表和视图，再执行本目录迁移。缺基础对象、缺必需列或缺 FTM 发布日时，预览会给出阻断原因。依赖当前待装对象的检查会在该对象建立后、对应 SQL 执行前完成。P0 字典是结构所需的定义元数据。Wind 或发行人的历史观察值仍由各自的已核验导入流程处理。

## 命令与验收

从 AlphaHome 项目根目录运行。通过 `ALPHAHOME_MIGRATION_DATABASE_URL` 配置明确的目标库，连接串放在会话环境中。省略 `--to` 预览全部步骤，重复使用该选项可以选多个目标。

```powershell
python -m scripts.production.migrate_database plan
python -m scripts.production.migrate_database plan --to credit_freight_monthly
python -m scripts.production.migrate_database apply --to credit_freight_monthly --expected-plan-hash <plan_hash>
```

预览使用只读连接。执行在事务内持有迁移锁，用同一目标和同一组参数复核计划，再写入 `alphahome_admin.production_migration`。记录包含步骤 ID、清单和 SQL 摘要、时间及执行方式。任一步发生错误时，本次待执行步骤的 DDL、数据变更和账本一起回滚。重复执行已登记且完整的范围返回 `no_op`。已登记脚本出现摘要变化时应新增迁移步骤，避免改写既有记录。

已有手工安装的库如存在未登记对象，普通执行会停在前置检查。先在独立参考库实际执行并验收相同的迁移范围。如果引用的是较早的存量检查点，参考库应停在该检查点，避免后续步骤改写共享对象。

```powershell
# 已验收的参考库
python -m scripts.production.migrate_database export --to wind_monthly_history --to wind_p0_dictionary > reference.json

# 切换连接目标到待登记的存量库
python -m scripts.production.migrate_database plan --to wind_monthly_history --to wind_p0_dictionary --reference reference.json
python -m scripts.production.migrate_database adopt --to wind_monthly_history --to wind_p0_dictionary --reference reference.json --expected-plan-hash <plan_hash>

# 重新检查后续迁移
python -m scripts.production.migrate_database plan
```

`adopt` 比对 PostgreSQL 主版本、注册脚本摘要、被管理的关系类型、列、约束、视图定义及关键业务种子检查。成功时只登记已安装步骤；随后另行预览升级。目录结构对比不验证全部历史数据。遇到结构差异时，应核对存量库已有发布历史和导入回执。

隔离验证命令启动一个仅监听本机的临时 PostgreSQL 实例，使用不同测试库覆盖空库的基础依赖检查、完整安装和存量升级。

```powershell
$env:ALPHAHOME_TEST_TEMP_PG = '1'
python -m pytest tests/integration/test_production_migration_order.py tests/unit/test_production_migration_manifest.py -q
```
