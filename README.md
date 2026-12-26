# Agent Data Studio

[调度复测与并发命令](docs/DAGSTER_ACCEPTANCE.md#并发复测) · [验收进度与缺口](docs/CURRENT_HANDOFF.md)

面向 **数据开发团队** 的轻量级、可扩展、Agent-First 一体化数据工作台。

**Docker Compose 一键启动**（`dagster-init` + `studio` + `dagster-code` + `dagster-webserver` + `dagster-daemon`）：集成 **数据源连接 → 离线/增量入仓（DuckLake） → dbt-duckdb 建模 → Dagster OSS 轻量 DAG 调度 → 参数化 SQL 工具 → 双面隔离 MCP 服务**，开发阶段使用 SQLite，正式上线前可切换 PostgreSQL。详见 [DAGSTER_ARCHITECTURE.md](docs/DAGSTER_ARCHITECTURE.md)。

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go&logoColor=white)
![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)
![DuckDB](https://img.shields.io/badge/DuckDB-Embedded-FFF000?logo=duckdb&logoColor=black)
![DuckLake](https://img.shields.io/badge/DuckLake-Default%20Enabled-0EA5E9)
![MCP](https://img.shields.io/badge/MCP-Streamable%20HTTP-10B981)

---

## 核心特性

- **零依赖单容器交付**：Go 模块化单体内嵌 React Web UI（`embedweb`），内置 SQLite（`goose` 迁移）控制面、DuckDB 只读查询沙箱与锁定版 Python 运行时（`dlt` / `dbt-duckdb` / `ducklake` 扩展），无常驻 Python 服务。
- **DuckLake 事务表格式（默认启用）**：每个工作空间默认启用独立的 SQLite catalog + 本地 Parquet，支持原始表与模型原子发布、提交账本对账（`publish_ledger`）、历史快照回读、崩溃后幂等恢复与 MCP 发布版本锁定。
- **多数据源直连与同步入仓**：
  - `direct`（分析直连，只读 SQL 与 MCP 工具）与 `sync`（同步入仓，dlt 批同步）用途严格互斥；
  - 数据库连接密码使用 **AES-256-GCM 静态加密存储**（API 永不回显，自动生成持久化 `/data/.master.key` 或读取 `ADS_MASTER_KEY`），表单即填即用；
  - 元数据浏览严格仅查 `information_schema` 系统表（无 N+1 业务表采样压力）；
  - 同步支持多表批量配置、字段映射（启用/丢弃、重命名、类型转换、手机/邮箱脱敏、`SHA256` 哈希）、实时 5 阶段 SSE 进度条、并发限流、一键中止子进程树、按 `runKey` 重放与位点重置。
- **文件导入与 SQL 建模**：
  - CSV / XLSX 上传预览与类型修正 → 不可变 Parquet（ZSTD）资产版本；
  - 集成 `dbt-duckdb` 隔离构建与 unique/not_null 质量测试，支持表/视图/增量模型、破坏性字段变更阻断与受影响工具提示；
  - 工作空间级「已保存查询」持久化与资产血缘目录。
- **轻量化 DAG 调度（Dagster OSS 唯一调度引擎）**：
  - 采用独立 `dagster/` 单镜像（一次性 `dagster-init` 迁移 + `code-server` / `webserver` / `daemon` 健康依赖链），默认仅对外暴露 Studio；
  - 声明式 Python 工厂按不可变发布快照生成资产（稳定 `outputId`）、分区（hourly/daily）、调度与依赖就绪传感器；
  - 两阶段候选加载校验、CAS 修订提交、幂等执行账本（`dagster_executions`）、只读未来计划叠加真实 Run 与资产血缘闭环；
  - 已移除 `internal/workflow` 与 `go-workflows` 依赖；旧工作流历史记录表保持只读可查。
  - 重启恢复：手动请求先持久化分组启动计划；Studio 在 Dagster 已创建 Run 后中断时，对账按真实 Run tags 找回原 Run 并恢复链接/响应，同键复用、异参 409，不重复派发；执行账本与真实 Run attempt 分表保存。
  - 试跑使用真实逻辑周期窗口：小时任务必须传 `logicalPeriod`，周期进入 dlt 过滤、RunContext 与 dbt vars；隔离试跑不污染正式资产与水位。
- **双面隔离 MCP 与声明式治理**：
  - **业务 MCP**（`/mcp/{wsSlug}/{endpointSlug}`）：官方 MCP Go SDK（Streamable HTTP），Endpoint Token 鉴权，发布快照固定工具与数据资产版本，支持一键回滚与令牌立即吊销；
  - **Control MCP**（`/control-mcp/{wsSlug}`）：独立工作空间 API Key（`ads_ctl_`），供 AI Agent 发现元数据、校验/dry-run、提交草稿至人工审核队列（Agent 不能直接发布或审批）；
  - 统一 `ads.io/v1` YAML 校验、应用与导出。

---

## 架构概览

```text
                       ┌────────────────────────────────────────────────────┐
                       │  Web UI (React 19 + Vite 7 + shadcn/ui + Monaco)  │
                       │  AI Agent (MCP Client / Control MCP)               │
                       └───────────────┬───────────────────┬────────────────┘
                                       │ REST / OpenAPI /  │ Streamable HTTP
                                       │ SSE (Last-Event-ID)│ (令牌/API Key 隔离)
                                       ▼                   ▼
┌───────────────────────────────────────────────────────────────────────────┐
│               Go 1.25 模块化单体 (cmd/ads, embed web/dist)                │
│                                                                           │
│  internal/api      chi 路由、OpenAPI 3.1、SSE 重放、业务 MCP、Control MCP  │
│  internal/policy   工作空间 API Key / Endpoint Token 隔离、scope 与鉴权    │
│  internal/wfspec   ads.io/v1 YAML 解析、DAG 拓扑/环检测、revision 冲突     │
│  internal/dagster  Dagster OSS GraphQL 客户端、两阶段发布与单节点回调执行  │
│  internal/direct   Go 原生只读直连 (pgx / mysql / mssqldb) + AES-GCM 加密  │
│  internal/sync     dlt 流式抽取、字段映射、SSE 阶段进度、限流与中止         │
│  internal/models   dbt-duckdb 隔离构建、质量测试与闭包事务发布              │
│  internal/ducklake catalog 锁、publish_ledger、快照导出缓存与崩溃恢复       │
│  internal/engine   DuckDB 只读查询沙箱 (memory_limit/threads/SQL 守卫)     │
└──┬───────────────────────┬──────────────────────────┬─────────────────────┘
   │                       │                          │ 按需子进程 (进程树取消
   ▼                       ▼                          ▼ + 输出脱敏 + 并发限流)
┌──────────────────┐  ┌─────────────────────────┐  ┌────────────────────────┐
│ 控制面 (SQLite)   │  │ 分析与存储面             │  │ Python 运行时 (/opt/   │
│ modernc.org/     │  │ - DuckLake (默认启用):   │  │ ads-venv, 无常驻服务)  │
│ sqlite + goose   │  │   catalog.sqlite + data/ │  │ - duckdb 2.0.1         │
│ (0001..0019 迁移)│  │   + export_cache/        │  │ - dbt-duckdb 1.12.0    │
│ workflows.db     │  │ - S3 兼容存储 (可选)      │  │ - dlt[parquet,s3] 1.34 │
└──────────────────┘  └─────────────────────────┘  └────────────────────────┘
```

---

## 数据源支持矩阵

| 数据源 | 方言家族 | 直连查询 / MCP 工具 | dlt 同步入仓 | 状态 |
| --- | --- | --- | --- | --- |
| PostgreSQL | `postgresql` | 支持 (`pgx/v5`) | 支持 (`psycopg2`) | 生产可用 |
| MySQL / MariaDB | `mysql` | 支持 (`go-sql-driver/mysql`) | 支持 (`PyMySQL`) | 生产可用 |
| SQL Server | `sqlserver` | 支持 (`go-mssqldb`) | 支持 (`pymssql`，无 `verify-full`) | 生产可用 |
| Kingbase（PG 兼容模式） | `postgresql` | 支持 | 支持 | 兼容路径（待实库复核） |
| OceanBase（MySQL 模式） | `mysql` | 支持 | 支持 | 兼容路径（待实库复核） |
| Oracle / 达梦 / Redis / HTTP | — | 规划中 | 规划中 | 原型目录，生产隐藏 |

- 直连查询在只读事务中执行（SQL Server 叠加只读账号权限校验），`:name` 占位符改写为方言参数绑定（`$n` / `?` / `@pN`），拒绝拼接用户值。
- `dlt` 同步采用流式游标（`stream_results=True` + `fetchmany(1000)`），全量抽取无 `ORDER BY` 排序，配置字段映射时按启用列裁剪查询，发布确认后自动清理暂存 Parquet。

---

## 快速启动

### Docker 单容器部署（推荐）

```bash
git clone https://github.com/redSun64/agent-data-studio.git
cd agent-data-studio

docker build --build-arg ADS_VERSION=0.1.0 \
  --build-arg ADS_BUILD_COMMIT=$(git rev-parse --short HEAD) \
  -t agent-data-studio:latest .

mkdir -p ./ads-data && chown -R 10001:10001 ./ads-data
docker run -d --name agent-data-studio \
  --cpus=2 --memory=2g \
  -v $(pwd)/ads-data:/data \
  -p 127.0.0.1:8080:8080 \
  agent-data-studio:latest
```

打开 `http://127.0.0.1:8080/` 即可使用：
- 健康检查：`GET /api/health`
- 系统信息与许可清单：`GET /api/system/info`
- OpenAPI 3.1 文档：`GET /api/openapi.yaml`
- 数据一致性备份：`GET /api/system/backup`（配合 `scripts/backup.sh` / `scripts/restore.sh`）

### 常用环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ADS_ADDR` | `:8080` | HTTP 监听地址 |
| `ADS_DATA_DIR` | `./data` | 持久化数据目录（SQLite、DuckLake catalog、Parquet、密钥文件） |
| `ADS_ADMIN_TOKEN` | 空（本地开放） | 设置后强制控制 API 鉴权 |
| `ADS_MASTER_KEY` | 自动生成 `.master.key` | 用于 AES-256-GCM 加密保存数据源连接密码 |
| `ADS_MAX_CONCURRENT_RUNS` | `2` | 工作流与同步任务最大并发槽位 |
| `ADS_DUCKDB_MEMORY_LIMIT` | `512MB` | 单次 DuckDB 只读查询沙箱内存上限 |
| `ADS_DUCKDB_THREADS` | `2` | 单次 DuckDB 只读查询线程数 |
| `ADS_MAX_UPLOAD_MB` | `20` | 文件导入上传大小上限（MB） |

### 本地开发

#### 前端（React 19 + Vite 7 + pnpm）

无后端时会自动进入浏览器原型模式（`sql.js` Worker + `localStorage`）：

```bash
cd web
pnpm install --frozen-lockfile
pnpm dev --host 127.0.0.1 --port 5178
# 构建与模板测试
pnpm build
node --test tests/tool-sql.test.mjs
```

#### 后端（Go 1.25 + CGO DuckDB，建议 Linux 环境）

```bash
go test ./... -count=1 && go vet ./...
CGO_ENABLED=1 go build -tags embedweb -o bin/ads ./cmd/ads
```

---

## 目录结构

```text
cmd/
  ads/                # 主服务入口（内嵌 Web UI）
  cdcbench/           # 独立微批 CDC 压测与崩溃恢复基准程序
internal/
  api/                # REST API、SSE、业务 MCP、Control MCP、OpenAPI
  direct/             # 外部数据库原生驱动直连、元数据浏览与 AES-GCM 密码加密
  ducklake/           # DuckLake catalog 锁、发布账本、快照导出与恢复
  engine/             # DuckDB 只读沙箱与 SQL 安全守卫
  models/             # dbt-duckdb 隔离构建、测试与闭包发布
  policy/             # 鉴权、Token / API Key 隔离与 scope 校验
  runner/             # 子进程组管理、流式输出回调、进程树取消与脱敏
  store/              # SQLite 存储层与 goose 迁移（0001..0006）
  sync/               # dlt 流式抽取、字段映射、阶段进度与暂存清理
  wfspec/             # ads.io/v1 YAML 校验与拓扑排序
  workflow/           # go-workflows 持久 DAG、cron 调度与隔离补跑
web/                  # React 19 + TypeScript + Tailwind v4 + shadcn/ui 前端
scripts/              # 备份恢复脚本、E2E HTTP 测试、样例初始化夹具
docs/                 # 技术栈、多数据源、DuckLake 方案、许可清单与待办
```

---

## 文档导航

- [技术栈与架构决策](docs/TECH_STACK.md)
- [DuckLake 正式接入与恢复设计](docs/DUCKLAKE_INTEGRATION.md)
- [多数据源接入与 TLS 边界](docs/MULTIDATASOURCE.md)
- [工作台交互设计](docs/WORKBENCH.md)
- [依赖与许可清单](docs/LICENSES.md)
- [开发与待办清单](docs/TODO.md)
- [CDC 设计与基准测试](docs/CDC.md) · [CDC 压测报告](docs/reports/CDC_REPORT.md)

---

## Roadmap

- [ ] 原生 Binlog / WAL 实时 CDC 采集器接入 DuckLake（复用 `internal/cdc` WAL / 微批 / 崩溃恢复引擎）
- [ ] DuckLake S3 兼容存储一致性验证、快照/小文件自动回收策略
- [ ] Oracle、达梦、HTTP 分页同步与 Redis 工具适配；Kingbase / OceanBase 实库复核
- [ ] MCP Apps（`交互视图`）生产化接入与预置工具包
- [ ] 已有 dbt 项目导入、SQL 格式化 / 执行计划与字段级血缘影响分析
- [ ] PostgreSQL 控制面与多实例水平扩展

---

## 许可与依赖边界

运行时核心组件（Go、DuckDB、dlt、dbt-duckdb、go-workflows、MCP Go SDK、React、Radix UI 等）均为 MIT / Apache-2.0 / BSD 等宽松许可，完整清单见 [docs/LICENSES.md](docs/LICENSES.md) 与 `GET /api/system/info`。

- 未打包、未集成 Airbyte（ELv2）或 Metabase（AGPL）源码。
- 欢迎通过 Issue / PR 参与讨论与改进。
