# 技术栈与复用决策

状态为原型阶段的选型建议。当前仓库只有 Web 实现，尚未引入 Go、Python、调度服务或 BI 服务。后端依赖以未来的 go.mod、Python 锁文件和镜像摘要为准。每次增删组件都应更新本表的状态、替代方案、许可和验收记录。

## 取舍

默认交付一个以 Go 为主的服务。它管理工作空间、连接授权、资产、任务定义、运行索引与 MCP 发布。把查询、加载、模型构建、运行恢复和协议实现交给已有组件。只有需要长尾连接器、已有 dbt 项目或共享调度设施时才引入独立执行器。单机安装不依赖 Python、JVM、独立调度集群或 BI。

| 层 | 默认选择 | 可选扩展与启用条件 | 状态 |
| --- | --- | --- | --- |
| 界面 | React 19、TypeScript、Vite 7、Tailwind v4、shadcn/ui、Radix、Lucide | Geist、MiSans VF、JetBrains Mono 本地打包 | 已使用 |
| 开发与运维 | Monaco、React Flow、TanStack Table、Recharts、YAML | 画布只管理节点和连线，运行语义归后端 | 已使用 |
| 样本执行 | Papa Parse、read-excel-file、sql.js Worker、localStorage | 保留为演示环境，正式导入和查询由服务端负责 | 已使用 |
| 服务与协议 | Go、net/http、embed、database/sql、结构化日志 | REST 与 Control MCP 共用应用服务。数据消费端与管理端使用不同授权 | 拟用 |
| 控制面 | SQLite 元数据和运行索引，版本化 SQL 迁移 | 多实例或已有中台时切 PostgreSQL | 拟用 |
| 分析面 | DuckDB、Parquet、本地目录 | RustFS/S3 对象存储。高并发服务另选共享查询引擎 | 拟用 |
| 数据集成 | DuckDB 文件读取、Go 数据库驱动，Excel 解析优先评估 Excelize | dlt 负责 API、分页、增量和难维护的数据源；现有 Airbyte 只通过落地数据互通 | 待验证 |
| 转换与测试 | 单条 SQL 使用 DuckDB 执行 | dbt Core + dbt-duckdb 负责已有项目、ref、增量模型和测试 | 待验证 |
| 调度执行 | Go 调度库 + 嵌入式持久工作流引擎候选 | 已部署 Dagster 的团队可切换为外部执行 | 待验证 |
| 数据服务 | 优先验证 MCP Toolbox 原生 SQL 工具与工具集，使用官方 Go SDK 处理管理协议 | 只有 Toolbox 无法满足的自定义语义才由 Go 适配 | 待验证 |
| BI | 表格预览、轻量图表与 MCP Apps | 已有 Metabase 等 BI 消费发布的数据集，按需提供外链 | 非默认 |

## 最短运行路径

```text
Web / Agent ──► Go 应用服务 ───► SQLite（定义、版本、实例、审计）
                    │
                    ├──► 直连只读源 ────────────────────────► MCP 工具
                    │
                    └──► 单个调度所有者 ─► 执行计划
                                           ├── Go / DuckDB 基础执行
                                           ├── dlt 独立加载任务（可选）
                                           └── dbt 独立构建任务（可选）
                                                     │
                                      隔离输出 → 验证 → 切换资产版本
                                                     │
                                        MCP 工具 / 已有 BI 服务
```

### 加载与转换

- [dlt](https://github.com/dlt-hub/dlt) 主库为 Apache-2.0，运行在 Python。按需启动锁定依赖的 Worker，基于 [filesystem 目标](https://dlthub.com/docs/dlt-ecosystem/destinations/filesystem) 先写每次运行独立的 Parquet 前缀。连接配置只传密钥引用。位点由一个执行器维护，记录 dlt load ID 和已发布版本的对应关系。中断后优先恢复已落地批次，不能因发布失败跳过数据。
- [Airbyte 仓库根许可](https://github.com/airbytehq/airbyte/blob/master/LICENSE) 是 ELv2。按本项目既有许可约束，不打包平台或直接集成其代码。已有客户部署可通过约定的对象存储或目标库消费结果。单个连接器需独立核验对应源码、镜像和依赖，不能按平台名称推断许可。
- [dbt Core](https://github.com/dbt-labs/dbt-core) 与 [dbt-duckdb](https://github.com/duckdb/dbt-duckdb) 主仓库为 Apache-2.0。先验证相容的 dbt Core 1.x、适配器和 DuckDB 组合并锁版。简单 SELECT 不生成 dbt 项目。对已有项目使用 dbt build，读取 manifest.json 和 run_results.json 关联资源、血缘、测试与状态。工作流把一次 dbt 选择集当成一个执行单元，内部 ref 依赖由 dbt 决定。
- [DuckDB Go 客户端](https://duckdb.org/docs/stable/clients/go) 接入 database/sql，构建需要 CGO 和原生库。Go 主语言可以单容器交付，不承诺 CGO_ENABLED=0。优先在 Linux amd64 验证静态链接和镜像大小，再测 Windows amd64 与 Linux arm64。
- 遵守 [DuckDB 本地文件的并发写约束](https://duckdb.org/docs/2.0/connect/concurrency)。默认仅 Go 所在进程拥有主库写权限。外部 dbt 使用独立临时库读取不可变输入，在运行专属目录输出 Parquet。不得让 dlt、dbt、Go、Toolbox 和 BI 并发打开主库写入。独立读服务消费只读快照或服务库。校验成功后事务切换版本指针，保留旧版本供在途查询完成，失败时清理临时输出。

### 调度、恢复和数据服务

- 先评估 [go-workflows](https://github.com/cschleiden/go-workflows) 的 [SQLite 后端](https://pkg.go.dev/github.com/cschleiden/go-workflows/backend/sqlite) 与 [robfig/cron](https://github.com/robfig/cron)（两者主仓库为 MIT）。cron 只负责计算触发时间。持久运行、活动重试和恢复交给工作流库。平台提供业务日、依赖和资产就绪规则。若引擎回放、取消或版本迁移验证不过，先评估现有 Dagster，避免自行开发通用调度系统。
- [Dagster OSS](https://github.com/dagster-io/dagster) 主仓库为 Apache-2.0。[部署](https://dagster.io/docs/guides/operate/webserver) 需要考虑 Python 定义、webserver、daemon 等运维成本。适合已有 Dagster 运维能力、需要跨团队资产调度与补数据的环境。按工作流选择本地或外部调度，外部模式禁用本地定时器。保留外部 job、run、partition 标识，统一展示日志和状态。现有 Dagster 项目保持独立。
- [MCP Toolbox](https://github.com/googleapis/mcp-toolbox) 主仓库为 Apache-2.0。优先复用可支持的连接、参数 SQL、工具集和服务运行时，先验证目标源类型、参数类型、权限、配置热更新及本地 DuckDB 访问边界。对于仅进程内可读取的数据，由 Go 查询服务持有连接。控制端评估 [MCP Go SDK](https://github.com/modelcontextprotocol/go-sdk)。工具发布与表刷新独立，配置不可变快照中只保存凭据引用。
- [Metabase 开源版](https://www.metabase.com/license/) 为 AGPL，另有商业及嵌入条款。遵循项目现有约束，默认不分发、不嵌入。客户已有 BI 独立访问授权数据集，Studio 可提供跳转。未来若需嵌入先复核许可和多租户隔离。

## 需要自己实现的边界

一个工作空间使用一份资源 Spec。执行请求包含工作空间、定义版本、业务日、输入版本、执行器、幂等键、参数和密钥引用。执行结果包含外部运行标识、状态、日志引用、读写统计、输出文件清单、Schema 和检查结果。适配器负责提交、查询状态、取消及采集产物。资产发布由平台统一决定。

流程先固定输入与资源版本，再执行、校验、发布、确认位点。失败恢复要能区分计算失败、产物已经存在、发布已经成功和位点尚未确认。用运行键与输出分区做去重。不得把至少一次投递描述成跨库端到端恰好一次。

## 选型验证顺序

1. 单容器 Go + DuckDB 验证文件导入、两表 JOIN、只读查询、工具消费和并发读取旧版本。记录冷启动、常驻内存、镜像大小和原生构建矩阵。
2. 用同一份四节点 DAG 验证嵌入式运行库。强制中断任务后重启，验证补跑、取消、重复触发去重、失败节点恢复和旧定义回放。
3. 增加一个 dlt 分页增量任务和一个 dbt 模型。验证缺列、重复批次、测试失败、位点恢复，确保主库无跨进程写竞争。对照纯 Go 路径的维护成本和资源开销。
4. 接通一个真实 Toolbox 客户端，验证查询参数、未授权访问、版本回滚和结构变更。已有 Dagster 或 BI 需求再启用外部集成。
5. 发版前锁定直接和间接依赖、镜像、字体、扩展和连接器版本，生成 SBOM 与许可证清单。上述许可记录只用于候选筛选。
