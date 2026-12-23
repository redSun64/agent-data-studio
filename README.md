# Agent Data Studio

一期已验收。当前只开发二期，见 [二期实施方案](docs/DEVELOPMENT.md#二期--外部连接到可验证的模型) 和 [DeepSeek 交接提示词](docs/DEEPSEEK.md)。

面向 FDE（驻场部署工程师）与内部数据开发的轻量级、可扩展、Agent-First 一体化数据工作台。

[一期修复与独立复验](docs/reports/phase1-fix/README.md) · **交付与开发文档**　[一期交付与自测报告](docs/PHASE1_REPORT.md) · [CDC 设计与一期压测报告](docs/reports/CDC_REPORT.md) · [依赖与容器验证](docs/reports/DEPS_REPORT.md) · [实施清单与 TODO](docs/TODO.md)

[工作台设计与演示路径](docs/WORKBENCH.md) · [技术栈与复用决策](docs/TECH_STACK.md) · [三期开发与验收方案](docs/DEVELOPMENT.md) · [架构背景](docs/HANDOVER.md) · [CDC 设计](docs/CDC.md)

## 当前阶段（一期已实现，复验范围见报告）

一期已将高保真前端原型落地为真实可部署的单容器服务：

- **Go 模块化单体 + 内嵌 Web**：SQLite（goose 迁移）控制面、DuckDB 只读查询沙箱、OpenAPI 3.1、SSE、工作空间 API Key 隔离、凭据引用（`env:` / `secret://`，禁止明文）。
- **文件到工具全链路**：CSV/XLSX 预览与类型修正 → 写入不可变 Parquet 资产版本（ZSTD）→ DuckDB 参数绑定查询 → 条件 SQL 模板工具调试 → 端点/令牌/不可变发布快照 → 真实 MCP（官方 Go SDK）端点。
- **版本与隔离**：工具草稿 revision 冲突检测、发布固定工具版本/参数/输出契约与数据资产版本；回滚切换历史快照；令牌吊销立即生效；SQL 仅允许只读 SELECT/WITH 并封锁文件读取/DDL/DML。
- **生产模式与原型隔离**：由 Go 服务托管时自动进入生产模式，空工作空间启动；未接通的页面与动作明确禁用，不回退到模拟数据。
- **专项验证**：10M 行 CDC 压测（100–50,000 事件/秒阶梯、混合/追加/更新分布、并发查询、崩溃恢复、逐键对账）与 dbt / dlt / Toolbox / go-workflows 最小样例，见上述报告。

二期将接入外部只读直连与同步连接、dlt 全量/增量、dbt-duckdb 模型与资产版本；三期接入持久 DAG、调度、Control MCP 与升级恢复。详细边界见 [DEVELOPMENT.md](docs/DEVELOPMENT.md)。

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
