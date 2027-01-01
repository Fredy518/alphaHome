# AlphaDB 本机专用数据与跨机传输

2027-01-01 在笔记本正式库核查。生产角色未变，NAS 使用单向快照和增量日志，台式机仍为候选库。触发器、归档检查和脚本拦截共同生效。超级用户仍有能力修改配置，离线复制磁盘或人工导出不在自动化控制范围内。

## 数据范围

| 区域 | 策略 |
|---|---|
| `overseas_local` | 仅限本机，含 JST 源文件、年度数据、版本、字典和研究视图，以及其他海外版本数据 |
| `jkp_personal` | 仅限本机，JKP 个人研究数据 |
| 带 `alphahome:laptop-only:v1` 标记的新模式 | 拒绝整库逻辑复制。增加新模式时，现有共享镜像需先复核清单，禁止直接纳入 |
| 其他数据 | 按已登记镜像清单、库身份、结构和增量保护指纹放行。不能从数据源名称推断共享范围 |

## 已停用的旧配置

旧的 `alphadb_nas_pub` 发布会把这两个模式内的全部 17 张表纳入发布。清理前没有接收方订阅，旧 `alphadb_nas_slot` 已因 WAL 移除而失效。核对两端、专用账号和依赖后，移除旧发布及失效槽，将 `alphadb_sync` 设为 `NOLOGIN NOREPLICATION`，保留角色以便审计。仅移除 pg_hba.conf 中该角色专用的受管区块，未变更其他连接规则。旧状态文件在本机原目录改名封存，仍可能含旧凭据，禁止上传、转交或复制到工作树。

`bootstrap`、`sync-now` 和旧的并行全库重建会先检查源端。有本机专用模式或数据库保护触发器时，拒绝执行。不要清除专用标记来恢复旧工具。

## 数据库与镜像保护

1. [数据库保护定义](../../scripts/database/guard_private_publications.sql)安装在笔记本本地 AlphaDB，函数位于 `ah_mirror`。创建及修改发布时，禁止全表发布、直接发布受限表或将整个专用模式加入发布。该触发器不干预普通行情写入，不负责阻止操作系统层面的文件传输。允许与本机专用数据无关的显式表发布，仅用于兼容性验收。
2. [传输规则](../../scripts/database/alphadb_transfer_policy.py)检查受限模式及标记、镜像清单、续传清单、归档目录和旧同步入口。源端缺失标记或新增未经登记的专用模式时停止发布，先复核后再恢复。跨库和快照核对入口见 [NAS 镜像手册](../../scripts/database/README_NAS_MIRROR.md)。
3. 现用镜像以 `ah_mirror.dirty` 记录共享表变动，不使用旧逻辑复制槽。针对新数据需要同时核查依赖链，包括从专用数据物化或另存到共享表的情形。手工复制到别名表不在按模式过滤的识别范围内。
4. 恢复或迁库后，应重新验证数据库保护定义、原始表和研究视图权限。禁止将源库原始凭据或角色权限作为目标端配置直接复制。正式切换仍需单独批准。

## 备份与恢复

下次月度备份开始，按同一只读快照分开保管两个部分。

- `monthly/<批次>/dump` 排除两个本机专用模式、逻辑发布和订阅。继续保存共享物化视图结果，检查归档目录和样本恢复。共享备份保留防误发布函数及事件触发器。
- `local_only/<批次>/local-only.dump` 只在固定本地磁盘保存专用数据，独立于共享目录。以批次及 SHA-256 与同批次共享归档对应。恢复完整本机库需要两个部分。专用包不得用于 NAS 或台式机初始化。新生成的配套文件缺失时，月备任务会重新进入待处理状态。
- 2026-12-27 和 2027-01-01 的旧目录仍原封保留。两者都带旧发布定义，后者含本机专用数据。禁止直接跨机恢复。不得为了移交而修改旧备份清单或删减历史备份。恢复工具检查原始归档的实际目录，拒绝含本机专用数据、发布或订阅的包。
- 共享备份不等于可直接覆盖现用 NAS 的许可。全库恢复前先在隔离实例验证。不使用全库逻辑复制初始化目标。

## 只读核查

```sql
SELECT pubname, puballtables FROM pg_publication;
SELECT pubname, schemaname, count(*)
FROM pg_publication_tables
WHERE schemaname IN ('overseas_local','jkp_personal')
GROUP BY 1,2;
SELECT slot_name, database, active, wal_status
FROM pg_replication_slots WHERE database=current_database();
SELECT subname, subenabled FROM pg_subscription;
SELECT rolcanlogin, rolreplication FROM pg_roles WHERE rolname='alphadb_sync';
SELECT evtname, evtenabled, evttags FROM pg_event_trigger
WHERE evtname='alphahome_guard_private_publications';
```

当前源端应当没有上述发布、槽和订阅，旧账号两项能力均关闭，触发器状态为 A。接收端应无上述模式、旧订阅或在途受限数据。不要在检查报告中读取订阅连接串或密码。

参考 PostgreSQL 17 的[逻辑复制权限](https://www.postgresql.org/docs/17/logical-replication-security.html)、[事件触发器支持范围](https://www.postgresql.org/docs/17/event-trigger-matrix.html)、[归档选项](https://www.postgresql.org/docs/17/app-pgdump.html)与[访问规则](https://www.postgresql.org/docs/17/auth-pg-hba-conf.html)。
