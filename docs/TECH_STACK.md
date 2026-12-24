# 技术栈与复用决策

本文定义后端实现基线与当前实际落地状态。[三期开发与验收方案](DEVELOPMENT.md) 规定交付顺序。依赖以 `go.mod`、`requirements-runtime.txt`、`web/pnpm-lock.yaml` 和镜像摘要锁定，组件变更同步记录原因、许可与验证结果。

## 交付方式

Go 模块化单体内嵌 Web。标准容器随附锁版的 Python 环境，Go 按任务启动 dlt、dbt 与 DuckLake 执行器，无常驻 Python API 服务。外部数据库直连查询与直连工具统一走 Go 原生驱动（不再打包或拉起 MCP Toolbox 子进程）。默认无需外置数据库、对象存储、消息队列、调度集群或 BI。用户只配置工作空间和数据连接。

| 层 | 默认选择 | 可选扩展与启用条件 | 状态 |
| --- | --- | --- | --- |
| 界面 | React 19、TypeScript、Vite 7、Tailwind v4、shadcn/ui、Radix、Lucide | Geist、MiSans VF、JetBrains Mono 本地打包 | 已使用 |
| 开发与运维 | Monaco、React Flow、TanStack Table、Recharts、YAML | 画布只管理节点和连线，运行语义归后端 | 已使用 |
| 样本执行 | Papa Parse、read-excel-file、sql.js Worker、localStorage | 仅无后端原型演示模式 | 已使用 |
| 服务与协议 | Go、chi、embed、OpenAPI 3.1、SSE、slog | 前端通过 REST + SSE 同步 | 已落地（一期） |
| 控制面 | SQLite（`modernc.org/sqlite`）、goose（0001–0004） | 多实例切 PostgreSQL（待做） | 已落地（一期–四期迁移） |
| 分析面 | go-duckdb/v2、DuckDB、Parquet、本地目录 | RustFS/S3 同一资产接口 | 已落地（一期–二期） |
| DuckLake 表格式 | 独立 SQLite catalog + 本地 Parquet | [正式接入方案](DUCKLAKE_INTEGRATION.md) | 默认启用（支持设置页切换/恢复） |
| 数据集成 | DuckDB 文件读取、Excelize、dlt（PG/MySQL/SQL Server） | Airbyte 只通过落地数据互通 | 已落地（二期 + 多数据源） |
| CDC | Go 微批、持久日志、DuckDB MERGE、分区快照 | 后续原生采集与 ClickHouse / PostgreSQL Sink | 一期压测已验收（`cmd/cdcbench`） |
| 转换与测试 | 临时 SQL 用 DuckDB，模型用 dbt Core + dbt-duckdb 和 dbt Tests | 锁定 Python venv | 已落地（二期） |
| 调度执行 | robfig/cron/v3 + go-workflows（SQLite backend） | Dagster 外部适配（待做） | 已落地（三期） |
| 数据服务 | Go 原生直连驱动（pgx/mysql/mssqldb）、官方 MCP Go SDK | Control MCP + 业务 Endpoint 隔离 | 已落地（一期–三期 + 多数据源） |
| BI | 表格、Recharts 和 MCP Apps | 外接已有 BI | 基础已落地 |

## 最短运行路径

```text
Web / Agent ──► Go 应用服务 ───► SQLite（定义、版本、实例、审计）
                    │
                    ├──► Toolbox 只读源 ────────────────────────► MCP 工具
                    │
                    └──► 单个调度所有者 ─► 执行计划
                                           ├── Go / DuckDB 基础执行
                                           ├── dlt 按需加载任务
                                           └── dbt 模型构建任务
                                                     │
                                      隔离输出 → 验证 → 切换资产版本
                                                     │
                                        MCP 工具 / 已有 BI 服务
```

### 加载与转换

- [dlt](https://github.com/dlt-hub/dlt) 主库为 Apache-2.0，运行在 Python。按需启动锁定依赖的 Worker，基于 [filesystem 目标](https://dlthub.com/docs/dlt-ecosystem/destinations/filesystem) 先写每次运行独立的 Parquet 前缀。连接配置只传密钥引用。位点由一个执行器维护，记录 dlt load ID 和已发布版本的对应关系。中断后优先恢复已落地批次，不能因发布失败跳过数据。
- [Airbyte 仓库根许可](https://github.com/airbytehq/airbyte/blob/master/LICENSE) 是 ELv2。按本项目既有许可约束，不打包平台或直接集成其代码。已有客户部署可通过约定的对象存储或目标库消费结果。单个连接器需独立核验对应源码、镜像和依赖，不能按平台名称推断许可。
- [dbt Core](https://github.com/dbt-labs/dbt-core) 与 [dbt-duckdb](https://github.com/duckdb/dbt-duckdb) 主仓库为 Apache-2.0。先验证相容的 dbt Core 1.x、适配器和 DuckDB 组合并锁版。临时查询直接运行。平台管理的模型生成独立项目并使用 dbt build，读取 manifest.json 和 run_results.json 关联资源、血缘、测试与状态。工作流把一次 dbt 选择集当成一个执行单元，内部 ref 依赖由 dbt 决定。
- [DuckDB Go 客户端](https://duckdb.org/docs/stable/clients/go) 接入 database/sql，构建需要 CGO 和原生库。Go 主语言可以单容器交付，不承诺 CGO_ENABLED=0。优先在 Linux amd64 验证静态链接和镜像大小，再测 Windows amd64 与 Linux arm64。
- 遵守 [DuckDB 本地文件的并发写约束](https://duckdb.org/docs/2.0/connect/concurrency)。默认仅 Go 所在进程拥有主库写权限。外部 dbt 使用独立临时库读取不可变输入，在运行专属目录输出 Parquet。不得让 dlt、dbt、Go、Toolbox 和 BI 并发打开主库写入。独立读服务消费只读快照或服务库。校验成功后事务切换版本指针，保留旧版本供在途查询完成，失败时清理临时输出。

### 调度、恢复和数据服务

- 使用 [go-workflows](https://github.com/cschleiden/go-workflows) 的 [SQLite 后端](https://pkg.go.dev/github.com/cschleiden/go-workflows/backend/sqlite) 与 [robfig/cron](https://github.com/robfig/cron)（两者主仓库为 MIT）。cron 只负责计算触发时间。持久运行、活动重试和恢复交给工作流库。平台提供业务日、依赖和资产就绪规则。若引擎回放、取消或版本迁移验证不过，先评估现有 Dagster，避免自行开发通用调度系统。
- [Dagster OSS](https://github.com/dagster-io/dagster) 主仓库为 Apache-2.0。[部署](https://dagster.io/docs/guides/operate/webserver) 需要考虑 Python 定义、webserver、daemon 等运维成本。适合已有 Dagster 运维能力、需要跨团队资产调度与补数据的环境。按工作流选择本地或外部调度，外部模式禁用本地定时器。保留外部 job、run、partition 标识，统一展示日志和状态。现有 Dagster 项目保持独立。
- [MCP Toolbox](https://github.com/googleapis/mcp-toolbox) 主仓库为 Apache-2.0。复用可支持的连接、参数 SQL、工具集和服务运行时，先验证目标源类型、参数类型、权限、配置热更新及本地 DuckDB 访问边界。对于仅进程内可读取的数据，由 Go 查询服务持有连接。控制端采用 [MCP Go SDK](https://github.com/modelcontextprotocol/go-sdk)。工具发布与表刷新独立，配置不可变快照中只保存凭据引用。
- [Metabase 开源版](https://www.metabase.com/license/) 为 AGPL，另有商业及嵌入条款。遵循项目现有约束，默认不分发、不嵌入。客户已有 BI 独立访问授权数据集，Studio 可提供跳转。未来若需嵌入先复核许可和多租户隔离。

## 需要自己实现的边界

一个工作空间使用一份资源 Spec。执行请求包含工作空间、定义版本、业务日、输入版本、执行器、幂等键、参数和密钥引用。执行结果包含外部运行标识、状态、日志引用、读写统计、输出文件清单、Schema 和检查结果。适配器负责提交、查询状态、取消及采集产物。资产发布由平台统一决定。

流程先固定输入与资源版本，再执行、校验、发布、确认位点。失败恢复要能区分计算失败、产物已经存在、发布已经成功和位点尚未确认。用运行键与输出分区做去重。不得把至少一次投递描述成跨库端到端恰好一次。

## 一期兼容性验证清单

1. 单容器 Go + DuckDB 验证文件导入、两表 JOIN、只读查询、工具消费和并发读取旧版本。记录冷启动、常驻内存、镜像大小和原生构建矩阵。
2. 用同一份四节点 DAG 验证嵌入式运行库。强制中断任务后重启，验证补跑、取消、重复触发去重、失败节点恢复和旧定义回放。
3. 增加一个 dlt 分页增量任务和一个 dbt 模型。验证缺列、重复批次、测试失败、位点恢复，确保主库无跨进程写竞争。记录 Python 冷启动与构建峰值内存。
4. 接通一个真实 Toolbox 客户端，验证查询参数、未授权访问、版本回滚和结构变更。已有 Dagster 或 BI 需求再启用外部集成。
5. 发版前锁定直接和间接依赖、镜像、字体、扩展和连接器版本，生成 SBOM 与许可证清单。上述许可记录只用于候选筛选。

## 一期实测记录（2026-12-23）

- 已用官方 Go SDK 跑通 MCP Streamable HTTP、客户端调用、令牌吊销与发布回滚；OpenAPI/SSE 同上。镜像/启动/空闲内存与样例验证见 `docs/reports/DEPS_REPORT.md`。
- **SQLite 访问方式调整**：一期控制面使用 `modernc.org/sqlite` + `goose` 迁移，SQL 采用 `database/sql` 显式语句而非 `sqlc` 生成代码，原因是早期表结构仍会随二期 dbt/dlt 资产模型演进，避免反复生成；待资源模型稳定后在二期评估引入 sqlc。
- **Toolbox 与 DuckDB 边界**：实测 Toolbox 1.21.0 源码树无 DuckDB source；一期本地 DuckDB/Parquet 资产查询由 Go 查询服务持有连接并执行参数绑定，Toolbox 最小样例改用其官方 SQLite source 验证参数绑定，二期改用 PostgreSQL 只读源复跑。
- **DuckDB Go 绑定**：`go-duckdb/v2 v2.4.3` + `duckdb-go-bindings v0.1.21` 在 Linux amd64 容器（Go 1.25，CGO）下通过构建、单测、CDC 压测与崩溃恢复；Windows 本机 MinGW GCC 16 静态库 TLS 符号不兼容，未作为一期交付构建路径。
- **go-workflows**：SQLite backend（v1.4.2）重启恢复样例通过；样例将 activity/workflow 锁超时设为 3s 以缩短演示等待，活动需按至少一次语义设计幂等。
