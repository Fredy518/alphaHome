# 隔离 PostgreSQL 集成测试

测试不读取 `~/.alphahome/config.json`，也不接受 `DATABASE_URL` 或旧的因子专用测试变量
作为默认目标。未设置 `ALPHAHOME_TEST_DATABASE_URL` 时，`requires_db` 测试跳过。
同步 psycopg2 和异步 asyncpg 的连接在调用驱动前核验目标；配置缺失或目标不匹配时拒绝。

准备独立临时 PostgreSQL 实例后设置：

```powershell
# 仅示意：账号和口令应来自该临时实例；必须使用显式非 5432 端口。
$env:ALPHAHOME_TEST_DATABASE_URL = 'postgresql://test_owner:TEST_ONLY@127.0.0.1:55439/alphahome_test_local'
python -m pytest tests/integration -q
```

允许的主机只有 `127.0.0.1` / `::1`，库名必须以 `alphahome_test_` 开头；禁止 libpq
service/hostaddr 覆盖和不匹配的数据库/端口。不得指向生产服务上的影子 schema，也不得
重用生产账户。当前测试会在临时库中创建和删除自己的领域 schema；已有因子 schema 时
测试拒绝覆盖。需要更换到空临时库后重试。

无隔离实例时保留跳过结果，不允许连接生产库代替。外部 API 测试需要额外显式设置
`ALPHAHOME_TEST_ALLOW_API=1`；数据库授权不等于 API、付费服务或生产任务授权。

## 流式保存和 NAS 重建

以下用例通过 `ALPHAHOME_TEST_TEMP_PG` 自行创建一次性 PostgreSQL 17 集群。确保 PostgreSQL 的 bin 目录在 PATH 中，且没有设置 libpq 服务或主机地址覆盖项。

```powershell
$env:ALPHAHOME_TEST_TEMP_PG = '1'
.\.venv\Scripts\python.exe -B -m pytest -q --tb=short -p no:cacheprovider tests/integration/test_streaming_save_commit_isolated.py tests/integration/test_collection_rerun_isolated.py tests/integration/test_nas_security_isolated.py
```

NAS 用例固定使用两套本机回环端口，用临时库执行真实导出、恢复、交换库名及逻辑复制。故障测试用本机订阅驱动替代部署子进程，覆盖缺文件、内容变化、恢复失败、第二次改名失败、连续重建、保留独有表及保护无关槽。最后一次完整切换在测试进程中调用实际的 `bootstrap` 和 `sync-now` 入口，使用隔离账户、临时配置和回环地址。家庭 NAS 网络、账户权限和实际部署配置需单独验收。
