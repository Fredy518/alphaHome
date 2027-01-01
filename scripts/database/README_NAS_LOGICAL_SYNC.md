# AlphaDB NAS 逻辑同步历史方案（现行生产停用）

2027-01-01 已清理笔记本旧全表发布、失效复制槽和专用访问规则。旧账号已禁用。受限数据区启用了数据库发布保护，旧初始化、续传及全库重建入口在该环境下拒绝执行。见[本机数据隔离与归档说明](../../docs/architecture/alphadb-local-only.md)。

2026-12-26 已建立[本地主库到家庭 NAS 的单向镜像](README_NAS_MIRROR.md)，原独立库封存。下文只记录旧拓扑，不用于镜像日常续传或恢复。

截至 2026-09-25，NAS 由另一台电脑直接维护，是独立生产库；本机到 NAS 的
publisher/subscriber 复制不是现行生产拓扑。NAS 没有订阅，本机旧复制槽已失效，
并且两库结构和部分现有数据不相同。**不得对当前 NAS 执行下文的 `bootstrap`
或 `sync-now`。** 本文保留为历史设计记录；现行迁移边界与验证见
`docs/architecture/nas-stage2-rehearsal-20260925.md`。

### 旧工具的维护窗口

`alphadb_nas_parallel_rebuild.py --preserve-nas-extra-objects` 在模板复制前暂停原订阅，禁止旧库新连接并清退旧会话。直到恢复、同步和切换完成，原库都不能接受业务写入。应预留完整停机窗口。切换前失败会对照 OID 恢复原库连接和原先开启的订阅。若切换后核验失败，或客户端在提交时断开，先从管理库核实新旧库 OID、连接状态、订阅和槽绑定，再处理保留的旧库。不要按名称直接删除或自动重跑。

以下是历史脚本入口，仅用于理解旧方案：

```bash
python scripts/database/alphadb_nas_logical_sync.py bootstrap
python scripts/database/alphadb_nas_logical_sync.py sync-now
python scripts/database/alphadb_nas_logical_sync.py status
```

## 设计

- 本机 `alphadb` 作为 publisher
- NAS `alphadb` 作为 subscriber
- 使用 PostgreSQL 原生 logical replication 精确同步表级 `INSERT / UPDATE / DELETE / TRUNCATE`
- 离线期间变更留在本机 WAL；恢复到能连 NAS 的网络后，用 `sync-now` 补齐

## bootstrap 做什么

- 检查并设置本机 PostgreSQL：
  - `wal_level = logical`
  - `max_replication_slots >= 16`
  - `max_wal_senders >= 16`
  - `listen_addresses = '*'`
- 创建或更新复制用户 `alphadb_sync`
- 在本机 `pg_hba.conf` 增加 NAS 到本机的复制访问规则
- 为无主键表设置 `REPLICA IDENTITY FULL`
- 创建本地 publication：`alphadb_nas_pub`
- 创建本地 logical replication slot：`alphadb_nas_slot`
- 在 NAS 上创建或更新 subscription：`alphadb_nas_sub`

注意：

- 如果脚本提示需要重启 PostgreSQL，这是正常的。`wal_level` 变更必须重启后才能生效。
- Windows 防火墙仍需允许 NAS `192.168.5.6` 访问本机 PostgreSQL `5432/tcp`。

## sync-now 做什么

- 发现当前本机对 NAS 可达的局域网 IP
- 更新 NAS subscription 的 publisher 连接串
- 启用 subscription 并等待 NAS 追平到本机当前 WAL LSN
- 补齐 NAS 上的 sequence 值
- 可选刷新 NAS 全部 materialized view

旧命令示例，现行生产不得执行：

```bash
python scripts/database/alphadb_nas_logical_sync.py sync-now
```

若需要把 NAS 上的 `features` 物化视图也重新算到最新：

```bash
python scripts/database/alphadb_nas_logical_sync.py sync-now --refresh-materialized-views
```

如果自动探测到的本机地址不是 NAS 能回连的 LAN IP，可以显式指定：

```bash
python scripts/database/alphadb_nas_logical_sync.py sync-now --publisher-host 192.168.5.x
```

## 限制

- PostgreSQL 逻辑复制不自动同步 DDL。若本机新增列、改列类型、改主键等，需要先让 NAS schema 对齐。
- PostgreSQL 逻辑复制不复制 sequence 对象本身，因此脚本会在追平后额外执行 `setval(...)`。
- PostgreSQL 逻辑复制不复制 materialized view，因此脚本只提供“在 NAS 端刷新”。
- 若本机离线时间太长且 WAL 保留策略不足，逻辑复制槽可能失效。2026-09-25 只读核对时，本机 `max_slot_wal_keep_size = 20GB`，旧槽 `wal_status = lost`；不能凭旧槽精确追平。
