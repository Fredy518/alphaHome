# 第二阶段安全修复与验证

## 依赖与运行环境

[GitHub 告警 #102](https://github.com/Fredy518/alphaHome/security/dependabot/102) 对应 [GHSA-rr9w-vmjp-9cg9](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9)。2026-12-24 复核时，GitHub 标记 Pillow ≤ 13.0.0 为中危，未列出首个已修复版本。主项目生产路径不需要图像处理或绘图，已从直接依赖和锁定安装集合中移除 Pillow 和会引入它的 Matplotlib。uv 保留 Pillow > 13.0.0 的约束，约束本身不会安装软件包。若将来恢复绘图，应先核验公告、修复版本和依赖树，再更新锁文件及防回归测试。

主环境不再直接支持依赖 Matplotlib 的研究模板和归档绘图脚本。使用这些脚本前需要在单独的研究环境评估依赖安全性。项目以外的 Python、计划任务和独立子项目需按实际解释器核验。GitHub 收到默认分支更新并重新分析后才能确认告警关闭。

## 代码边界

- 任务构造、数据库初始化及配置重载不记录凭据或连接串。存储设置对用户名、密码和数据库名分别进行百分号编码和解码，校验主机与端口。调试日志和错误信息不回显供应商响应正文。
- Tushare 固定使用 https://api.tushare.pro，Tinysoft OPI 要求 HTTPS。两条路径都关闭自动重定向。自定义 OPI 服务地址仍须由可信管理员维护。验证真实端点时禁止在命令行、报告或日志中写入令牌。
- 股票池仅接受 ts_code、list_status、market、exchange 四个筛选键，按参数绑定值。未指定真实数据源或查询异常且无备用源时报告失败。空结果不生成演示证券。
- Tinysoft 的两种传输共用证券代码、字段和日期条件限制。只接受登记周期、日期比较和固定日期格式表达式。底层执行自定义 TSL 的接口仅供受信代码使用。PIT 清理参数按数组绑定，建表目标和收入证据来源限于内部约定。
- 本轮未改变 PIT、P/G 因子或特征公式，无生产数据迁移或重算步骤。

## NAS 使用变化

- 旧恢复脚本始终以退出码 2 停止。重新建立基线前先核验源、目标、备份及回退方式。并行重建会改变复制关系，默认会重建目标库。禁止把生产重建当作测试命令。
- 并行重建校验源与目标的集群标识，需要读取 pg_control_system() 的权限。数据库 URL 需明确指定用户、主机、数据库，使用标准单主机配置。命名与连接参数不受支持时应修正配置。bootstrap 不再自动扩大 PostgreSQL 监听范围，应预先按需配置网络访问。
- 状态查询和预演不保存复制配置。Windows 在下一次实际保存时将旧密码迁移至当前用户的 [DPAPI](https://learn.microsoft.com/en-us/dotnet/api/system.security.cryptography.protecteddata) 保护，解密需要原账户环境。轮换账户前先准备恢复方案。非 Windows 状态文件仅限所有者读写，其中密码为明文。旧状态、历史日志和已有备份不会因代码更新而自动清除。检查访问权限，若历史明文凭据仍在使用，应在维护窗口轮换并同步更新使用方。
- pg_dump 和 pg_restore 通过受限子进程环境及临时 [PGPASSFILE](https://www.postgresql.org/docs/current/libpq-pgpass.html) 传递配置，正常结束和异常返回都会清理文件。强行中断或断电后需要检查临时目录。元数据只记录不含密码的源标识及快照信息。复用时检查来源、槽名、插件、数据库、WAL 状态和确认位置。拒绝旧版元数据、已推进或丢失 WAL 的复制槽。来源标识无法证明备份未被篡改，只复用可信目录。

## 复验

使用新建的项目专属环境，按[运行环境说明](reproducible-runtime.md)安装 test 依赖。下列测试不需要生产配置或供应商凭据。集成测试要求 PATH 提供 PostgreSQL 17 的 postgres、initdb、pg_ctl、pg_dump、pg_restore，允许以普通用户启动两个临时本机实例。测试独立创建数据库并按步骤设置测试目标，退出时停止实例并清理临时目录。

```powershell
uv lock --check --offline
uv pip check --python "$env:UV_PROJECT_ENVIRONMENT\Scripts\python.exe"
& "$env:UV_PROJECT_ENVIRONMENT\Scripts\python.exe" scripts/verify_runtime.py
& "$env:UV_PROJECT_ENVIRONMENT\Scripts\python.exe" -m pytest tests/unit -m "not requires_db and not requires_api" -q
$env:ALPHAHOME_TEST_TEMP_PG = "1"
try {
    & "$env:UV_PROJECT_ENVIRONMENT\Scripts\python.exe" -m pytest tests/integration/test_nas_security_isolated.py -q
} finally {
    Remove-Item Env:ALPHAHOME_TEST_TEMP_PG
}
```

验证包括含特殊字符的临时密码、并行导出和恢复、快照位置不匹配时拒绝复用、自定义订阅传递增量及清理。测试无法覆盖实际 NAS 网络、生产权限与真实供应商账户。

## 2026-12-24 验证记录

- Python 3.12.7 新建锁定 test 环境，2,082 项离线单元测试通过，包含 18 项本阶段用例。第三方 tkcalendar 产生一条无效转义字符警告。
- PostgreSQL 17.4 双实例隔离集成测试通过 1 项。已验证恢复后的基线记录和随订阅到达的增量记录，临时实例已停止。未连接生产 NAS。
- 锁文件一致性、两套项目环境的依赖检查、全部可选依赖导出及 wheel 元数据检查通过。运行时验证覆盖 654 个文件的编译和核心服务、GUI 导入。
- Tushare HTTPS 无凭据探测通过证书校验并收到鉴权提示。供应商响应异常、重定向策略和字段限制通过离线测试。未使用真实账户拉取行情。
