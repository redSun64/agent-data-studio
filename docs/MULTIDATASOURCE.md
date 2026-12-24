# 多数据源接入说明（MySQL/MariaDB、SQL Server 与兼容家族）

本轮在保留 PostgreSQL 的基础上，将 MySQL/MariaDB、SQL Server 追加到生产链路，并对国产兼容数据库复用对应方言家族。所有外部连接仍只保存 `env:` / `secret://` 凭据引用，明文密码只用于瞬时测试或子进程环境变量，不落库、不写入临时 YAML。

## 生产能力矩阵

| kind | 方言家族 | 默认端口 | 默认 Schema | 保存/编辑 | 连接测试与元数据 | 只读查询/工具 | dlt 全量/水位增量 | 状态 |
|---|---|---|---:|---|---|---|---|---|
| `postgres` | `postgresql` | 5432 | `public` | 支持 | 支持 | 支持 | 支持 | 生产 |
| `kingbase` | `postgresql`（Kingbase PostgreSQL 兼容模式） | 54321 | `public` | 支持 | 支持 | 支持 | 支持 | 生产（兼容边界：仅 PostgreSQL 兼容模式） |
| `mysql` | `mysql`（MySQL / MariaDB） | 3306 | 数据库名 | 支持 | 支持 | 支持 | 支持 | 生产 |
| `oceanbase` | `mysql`（OceanBase MySQL 模式） | 2881 | 数据库名 | 支持 | 支持 | 支持 | 支持 | 生产（兼容边界：仅 MySQL 模式） |
| `sqlserver` | `sqlserver` | 1433 | `dbo` | 支持 | 支持 | 支持 | 支持（TLS 边界见下） | 生产 |
| `oracle` / `dm` | `oracle` | — | — | 仅原型目录 | 未接入 | 未接入 | 未接入 | 原型，生产隐藏 |
| `redis` / `valkey` | `redis` | — | — | 仅原型目录 | 未接入 | 未接入 | 未接入 | 原型，生产隐藏 |
| `http` | `http` | — | — | 仅原型目录 | 未接入 | 未接入 | 未接入 | 原型，生产隐藏 |

- API 响应中的 `connection.family` 明确返回 `postgresql` / `mysql` / `sqlserver`；`kind` 保留原始连接器身份（`kingbase` / `oceanbase` 等），便于 UI、审计与后续差异化。
- 前端生产模式的驱动目录只展示已接入家族；Oracle/达梦/Redis/HTTP 保留在非生产原型目录并标注“原型·未接入”，不产生假数据。

## 驱动与依赖

- Go 原生驱动：`github.com/jackc/pgx/v5/stdlib`（PostgreSQL）、`github.com/go-sql-driver/mysql`（MySQL/MariaDB/OceanBase MySQL 模式）、`github.com/microsoft/go-mssqldb`（SQL Server）。
- 直连查询与直连工具统一走 Go 原生驱动，不再拉起 Toolbox 子进程；占位符语义对齐 Toolbox 已支持方言：PostgreSQL `$n`、MySQL `?`、SQL Server `@pN`。
- dlt 继续复用 SQLAlchemy：
  - `postgresql+psycopg2`
  - `mysql+pymysql`（新增 `PyMySQL==1.1.2`）
  - `mssql+pymssql`（新增 `pymssql==2.4.8`）
- 不新增独立连接服务、不引入 JDBC 桥接。

## TLS 策略（真实映射，不静默降级）

| 模式 | PostgreSQL (pgx/psycopg2) | MySQL (go-sql-driver / PyMySQL) | SQL Server (go-mssqldb / pymssql) |
|---|---|---|---|
| `disable` | `sslmode=disable` | `tls=false` / `ssl_disabled=True` | `encrypt=disable` / `encryption=off` |
| `prefer` | `sslmode=prefer` | `tls=preferred`；dlt 先试 TLS 再回退明文 | SQL Server 不支持 prefer，API 拒绝 |
| `require` | `sslmode=require` | `tls=skip-verify`；dlt 使用不校验证书的 TLS | `encrypt=true` + `TrustServerCertificate=true`；dlt `encryption=require` |
| `verify-full` | `sslmode=verify-full` | `tls=true`；dlt `ssl.create_default_context()` 校验证书与主机名 | `encrypt=true` + `TrustServerCertificate=false` 校验证书与主机名；**dlt 同步阶段明确拒绝 verify-full**（SQLAlchemy pymssql 无法真实校验证书） |

SQL Server 的 `prefer` 未被伪装成其他模式：保存/测试会返回明确校验错误。

## 安全边界

- **SQL 校验**：继续使用 `engine.ValidateSQL`，要求单条 `SELECT`/`WITH`，拒绝多语句、DDL/DML、文件/系统函数（`LOAD_FILE`、`INTO OUTFILE`、`pg_read_file`、`OPENROWSET`、`xp_cmdshell` 等）与 MySQL 可执行版本注释 `/*! ... */`。
- **参数绑定**：`:name` 仅改写为方言占位符，值通过驱动参数传递；测试覆盖确保用户值不进入 SQL 文本。
- **只读执行**：
  - PostgreSQL / MySQL：在 `BEGIN ... READ ONLY` 只读事务中执行查询与元数据读取。
  - SQL Server：无会话级只读事务，连接与每次打开连接时校验账号只读权限（拒绝 `sysadmin`、`db_owner` 及数据库级 `INSERT/UPDATE/DELETE/ALTER/CONTROL` 权限），叠加 SQL 校验与只读账号要求；dlt 使用 `pymssql read_only=True`。
  - dlt：PostgreSQL/MySQL 在只读事务中读取；SQL 仅由校验后的标识符 + 方言引用符组装，水位值通过 SQLAlchemy 绑定参数传入。
- **凭据与路径**：`secret://` 拒绝路径分隔符与穿越，按 `secrets/` 目录边界解析并只读取常规文件；数据库密码仅经环境变量传给 dlt，日志执行脱敏；不再生成含密码环境变量的 Toolbox 临时配置。
- **外部文件路径**：SQL 守卫禁止 `INTO OUTFILE`、`LOAD_FILE`、`pg_read_file` 等；外部连接模型不接受文件路径字段。

## 小样本验收

| 来源 | 隔离环境 | 结果 |
| --- | --- | --- |
| MySQL / MariaDB | MariaDB 11.4 实例 | 测试连接、表字段、参数化查询、发布 MCP、dlt 入仓、同水位增量和同批次重放通过 |
| SQL Server | SQL Server 2022 Developer 实例 | 同一组检查通过，使用只读账号和 datetime2 水位 |
| PostgreSQL | PostgreSQL 18 实例 | 测试连接、元数据、参数化查询与工具调试、dlt 入仓通过 |
| OceanBase MySQL 模式 | MariaDB 协议夹具 | 方言路由、查询和入仓通过，OceanBase 实例待复核 |
| Kingbase PostgreSQL 兼容模式 | PostgreSQL 协议夹具 | 方言路由、查询和入仓通过，Kingbase 实例待复核 |

两种新增驱动的首次结果为 150，同水位追加低主键后为 175。重放后仍为四行，已发布 MCP 工具返回 175。DuckDB 定点小数用十进制文本返回以保留精度。SQL Server 按源列类型处理时间水位。Chrome 验证从同步向导新建 MariaDB 连接，测试、保存并自动选中。Linux 全量 Go 测试、前端构建、四项 SQL 模板测试及已有文件导入/MCP 回归通过。

本轮验证使用本地测试实例及明确配置的 TLS 模式。企业证书、OceanBase 和 Kingbase 实例、原生 CDC 及大规模压测待后续。SQL Server 同步由 pymssql 执行，当前仅提供 disable / require，不提供 verify-full。Oracle、达梦、Redis 与 HTTP 保留原型条目，正式连接适配另行开展。
