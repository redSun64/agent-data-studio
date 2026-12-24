# Agent Data Studio

[当前状态与模型交接](docs/CURRENT_HANDOFF.md) · [后续待办](docs/TODO.md)

一期已验收，二期已实现并完成核心流程复验。三期（可恢复的生产工作流：持久 DAG、调度/补跑/重试/取消、运行快照、崩溃幂等恢复、日志、受审 Control MCP/YAML、运维）已实现，见 [三期交付说明](docs/PHASE3_REPORT.md) 与 [开发验收方案](docs/DEVELOPMENT.md#三期--可恢复的生产工作流)；Linux 测试和核心流程复验通过，性能专项另列。

面向 FDE（驻场部署工程师）与内部数据开发的轻量级、可扩展、Agent-First 一体化数据工作台。

[一期修复与独立复验](docs/reports/phase1-fix/README.md) · **交付与开发文档**　[一期交付与自测报告](docs/PHASE1_REPORT.md) · [CDC 设计与一期压测报告](docs/reports/CDC_REPORT.md) · [依赖与容器验证](docs/reports/DEPS_REPORT.md) · [实施清单与 TODO](docs/TODO.md)

[工作台设计与演示路径](docs/WORKBENCH.md) · [技术栈与复用决策](docs/TECH_STACK.md) · [三期开发与验收方案](docs/DEVELOPMENT.md) · [架构背景](docs/HANDOVER.md) · [CDC 设计](docs/CDC.md) · [依赖许可清单](docs/LICENSES.md)

## 三期新增（可恢复的生产工作流）

- **持久工作流 DAG**：`/api/workspaces/{ws}/workflows` 保存工作流与 revision 历史；节点支持 `sync`/`model`/`ready`/`check`/`query`，服务端拓扑排序/环检测/资源引用与 `ads.io/v1` 校验；同一模型由工作流托管时关闭其独立 cron 触发。
- **调度/补跑/重试/取消**：`robfig/cron/v3` 按工作流时区计算触发；创建运行固定定义版本、输入快照（资产版本映射/模型/同步任务）、时区、业务日与幂等键；重复触发同一业务日/定义版本只生效一次，补昨天不覆盖今天；`POST /runs/{id}/retry` 复用成功节点从失败节点续跑；`POST /runs/{id}/cancel` 终止 dbt/dlt 子进程树。
- **崩溃幂等恢复**：SQLite `runs/run_steps/run_logs` 持久状态；进程重启自动将未完成运行重新排队并从断点续跑；模型/同步发布按 `runKey` 检查既有不可变版本并逐个候选写检查点，避免重复发布；旧版本仍可查询。
- **日志与 SSE**：节点级/运行级持久日志落盘前脱敏；SSE 事件带 ID，支持 `Last-Event-ID`/`after` 断线重放，前端生产模式自动重连并回源刷新。
- **受审 Control MCP / YAML / 变更队列**：`/control-mcp/{wsSlug}` 使用工作空间 API Key（与业务 Endpoint Token 隔离），提供上下文/目录/样本/validate/dry-run/upsert draft/提交变更/查看 diff/运行状态等工具；Agent 不能直接发布或批准。UI/YAML/Control MCP 共用 `ads.io/v1` 校验、revision 冲突检测、dry-run、人工审批与审计；`GET /api/workspaces/{ws}/yaml`、`/yaml/validate`、`/yaml/apply`。
- **运维**：`/api/system/info` 返回版本/schema/配额/许可摘要；`/api/system/backup` 提供 SQLite 一致性快照；`scripts/backup.sh`/`restore.sh`；配额环境变量 `ADS_MAX_CONCURRENT_RUNS`、`ADS_RUN_HISTORY_LIMIT`、`ADS_MAX_UPLOAD_MB`；许可清单见 [docs/LICENSES.md](docs/LICENSES.md)。
- **前端**：工作流、调度任务、运行实例、运行日志、YAML 配置、AI 协同与变更审核队列均已接入真实后端 API。

## 多数据源（本轮新增：MySQL/MariaDB、SQL Server 与兼容家族）

- 生产模式在保留 PostgreSQL 的基础上新增 **MySQL/MariaDB、SQL Server**；**Kingbase（PostgreSQL 兼容模式）** 与 **OceanBase（MySQL 模式）** 复用对应家族驱动，API 返回明确的 `family`（`postgresql`/`mysql`/`sqlserver`）并保留原始 `kind`。
- 支持连接保存/编辑、连接测试与只读 schema/table/column/PK 元数据浏览；直连只读查询与直连工具使用 Go 原生驱动 + 方言占位符（`$n` / `?` / `@pN`）+ 只读事务/只读账号校验，绝不拼接用户参数。
- dlt 复用 SQLAlchemy 驱动（`psycopg2` / `PyMySQL` / `pymssql`），支持 MySQL/MariaDB、SQL Server、Kingbase/OceanBase 兼容家族的全量与水位增量同步到既有 Parquet/DuckLake。
- 真实 TLS 模式映射与验证边界、安全约束、已知限制见 [多数据源接入说明](docs/MULTIDATASOURCE.md)。
- Oracle/达梦/Redis/HTTP 保持原型目录并明确标注“未接入”，生产模式隐藏，不返回假数据或模拟结果。

## 二期新增（外部连接到可验证模型）

- **PostgreSQL 连接**：数据源页新建/编辑/测试连接，服务端强制 `direct`（分析直连）与 `sync`（同步入仓）用途互斥，连接只保存 `env:` / `secret://` 凭据引用，明文密码仅用于瞬时测试不落库；未保存配置测试不写库。
- **直连工具走 Go 原生驱动**：参数化 SQL 工具绑定直连连接后由 Go 原生驱动（`pgx`、`go-sql-driver/mysql`、`go-mssqldb`）在只读事务/只读账号校验下执行，不再依赖 MCP Toolbox 子进程；发布与 MCP 调用复用一期快照、鉴权、端点与参数/输出契约，零同步时可调用且外部表不登记为平台资产。
- **dlt 同步**：数据集成页选择同步连接创建任务，手动运行 `dlt` 全量/水位增量同步；批次先落独立暂存目录并记录文件清单、dlt 状态，发布原始层资产版本成功后才推进已确认水位；增量以 `updated_at >= 水位` 取数并按主键 overlay 合并，支持本地 Parquet 与 S3 兼容存储（DuckLake 启用时使用本地 Parquet）。
- **dbt-duckdb 模型**：资产与 SQL 页可新建/编辑模型（表/视图/增量）、唯一/非空测试、参数、目录；预览走受控 Jinja 编译与当前不可变输入快照；"保存并物化" 生成隔离 dbt 项目（临时 DuckDB、profiles、models、tests）执行 `dbt build`，失败保留旧版本与诊断，测试通过后发布不可变资产版本；兼容字段变更直接生效，破坏性字段变更阻断并提示受影响工具；提供一键创建 `stg_orders`（增量清洗）+ `mart_store_sales`（门店汇总视图）示例模型。
- **容器依赖**：运行镜像内置锁定 Python venv（duckdb 2.0.1、dbt-duckdb 1.12.0、dlt 1.34.0、sqlalchemy、psycopg2-binary、PyMySQL、pymssql）及预装 DuckLake/SQLite 扩展，无需常驻 Python 服务，按需由 Go 拉起子进程并清理进程树。
- **DuckLake 默认启用**：新建及默认工作空间默认启用 DuckLake（SQLite catalog + 本地 Parquet），可在“工作空间设置”页查看 Catalog ID、待确认发布、阻断状态并执行恢复或切换开关。

### 二期 PostgreSQL / 模型初始化命令

```bash
# 1) 启动 PostgreSQL 样例库（已有库可跳过）并初始化 3 行验收夹具
export PG_PASSWORD='<你的本机样例密码>'          # 不要写入仓库
docker run -d --name ads-pg -e POSTGRES_PASSWORD="$PG_PASSWORD" -e POSTGRES_DB=ads -p 127.0.0.1:5432:5432 postgres:16
DATABASE_URL="postgresql://postgres:${PG_PASSWORD}@127.0.0.1:5432/ads" scripts/pg_fixtures.sh init
export ADS_PG_PASSWORD="$PG_PASSWORD"
# 2) 启动服务（SQLite 0002 迁移自动应用）
ADS_DATA_DIR=./data go run ./cmd/ads   # 或使用下方 Docker 镜像
# 3) 页面操作：数据源新建两个 PostgreSQL 连接（直连/同步各一个，secretRef=env:ADS_PG_PASSWORD）→ 同步任务运行首批 → 资产与 SQL 点击「示例模型（清洗+门店汇总）」并按需保存并物化 → 追加数据后再同步：
DATABASE_URL="postgresql://postgres:${PG_PASSWORD}@127.0.0.1:5432/ads" scripts/pg_fixtures.sh append
```

- 验证失败/修复：`scripts/pg_fixtures.sh inject_duplicate` 后重建模型应被 unique 测试阻断且旧版本仍可读；`scripts/pg_fixtures.sh fix_duplicate` 后追加同步重放应仍得 175。
- 迟到同水位低主键：`scripts/pg_fixtures.sh late_same_watermark_low_pk`。
- S3 兼容存储：运行环境提供 `ADS_S3_ACCESS_KEY` / `ADS_S3_SECRET_KEY`（同步任务凭据引用 `env:...`），在同步任务中填写 Endpoint/Bucket/Prefix。
- 模型示例源文件：`fixtures/models/stg_orders.sql`、`fixtures/models/mart_store_sales.sql`、`fixtures/models/models.json`。

## 一期功能（已验收）

一期已将高保真前端原型落地为真实可部署的单容器服务：

- **Go 模块化单体 + 内嵌 Web**：SQLite（goose 迁移）控制面、DuckDB 只读查询沙箱、OpenAPI 3.1、SSE、工作空间 API Key 隔离、凭据引用（`env:` / `secret://`，禁止明文）。
- **文件到工具全链路**：CSV/XLSX 预览与类型修正 → 写入不可变 Parquet 资产版本（ZSTD）→ DuckDB 参数绑定查询 → 条件 SQL 模板工具调试 → 端点/令牌/不可变发布快照 → 真实 MCP（官方 Go SDK）端点。
- **版本与隔离**：工具草稿 revision 冲突检测、发布固定工具版本/参数/输出契约与数据资产版本；回滚切换历史快照；令牌吊销立即生效；SQL 仅允许只读 SELECT/WITH 并封锁文件读取/DDL/DML。
- **生产模式与原型隔离**：由 Go 服务托管时自动进入生产模式，空工作空间启动；未接通的页面与动作明确禁用，不回退到模拟数据。
- **专项验证**：10M 行 CDC 压测（100–50,000 事件/秒阶梯、混合/追加/更新分布、并发查询、崩溃恢复、逐键对账）与 dbt / dlt / Toolbox / go-workflows 最小样例，见上述报告。

二期已接入外部只读直连与同步连接、dlt 全量/增量、dbt-duckdb 模型与资产版本（见 [PHASE2_REPORT.md](docs/PHASE2_REPORT.md)）；三期将接入持久 DAG、调度、Control MCP 与升级恢复。详细边界见 [DEVELOPMENT.md](docs/DEVELOPMENT.md)。

## 快速启动（Linux 容器）

```bash
docker build --build-arg ADS_VERSION=0.1.0 \
  --build-arg ADS_BUILD_COMMIT=$(git rev-parse --short HEAD) \
  -t ads:phase1 .

mkdir -p /srv/ads-data && chown -R 10001:10001 /srv/ads-data
docker run -d --name ads --cpus=2 --memory=1g \
  -v /srv/ads-data:/data -p 127.0.0.1:18080:8080 ads:phase1
```

打开 `http://127.0.0.1:18080/`；接口文档 `GET /api/openapi.yaml`；健康检查 `GET /api/health`。数据持久化在容器 `/data`（SQLite、版本化 Parquet、发布清单）；默认本地开放模式，设置 `ADS_ADMIN_TOKEN` 可强制控制 API 鉴权。环境变量与完整命令见 [PHASE1_REPORT.md](docs/PHASE1_REPORT.md)。

## 本地前端开发（原型模式）

建议 Node.js 24 + pnpm 11，运行后访问 `http://127.0.0.1:5178/`；无后端时使用原型 localStorage 模式：

```bash
cd web
pnpm install --frozen-lockfile
pnpm dev --host 127.0.0.1 --port 5178
# 类型检查与构建
pnpm build
node --test tests/tool-sql.test.mjs
```

前端沿用 React 19 + Vite 7 + TypeScript + Tailwind CSS v4、shadcn/ui（Radix UI）+ Lucide、本地打包字体 `Geist Variable` / `MiSans VF` / `JetBrains Mono Variable`、Monaco、React Flow、TanStack Table、Recharts。

## 架构概览

```text
Web / Agent ──► Go 应用服务（embed Web + OpenAPI + SSE）──► SQLite（定义/版本/发布/运行/审计）
                    │
                    ├──► DuckDB 只读沙箱（版本化 Parquet 快照，参数绑定）
                    ├──► MCP Streamable HTTP 端点（令牌隔离，发布快照固定工具/资产版本）
                    └──► 数据导入（CSV/XLSX → Parquet 不可变版本）与工具草稿/发布
```

设计约束：默认内置 SQLite 控制面 + DuckDB / 本地 Parquet，零依赖开箱；支持按需扩展外部控制面与存储（二期）；支持零 ETL 直连（二期）；UI 与 Agent 共用声明式资源语义；默认草稿待审。Go CGO 构建（DuckDB）由多阶段 Docker 镜像完成，最终运行镜像约 257 MB。

## 验证与复现

```bash
# 后端单测与集成（Linux 容器，CGO）
go test ./... -count=1 && go vet ./...

# 容器 HTTP 端到端（对运行中的服务）
python3 scripts/e2e_http.py --base http://127.0.0.1:18080 --phase all

# CDC 单档压测 / 崩溃恢复（详见 docs/reports/CDC_REPORT.md）
go build ./cmd/cdcbench
./cdcbench run --dir ./bench-data --rows 10000000 --rate 5000 --duration 60s --dist mixed
./cdcbench recover --dir ./recovery-data --out recovery.json
```

实测结果、夹具（`fixtures/`）、浏览器截图（`docs/reports/screenshots/`）和 CDC 原始 JSON（`docs/reports/cdc/`）均已入库；未测项与已知问题在各报告末尾列明。
