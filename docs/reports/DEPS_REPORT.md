# 一期后续依赖与主容器验证报告

> 环境：Debian 13 VM（Linux 6.12.74，8 vCPU，5.4 GB RAM），Docker 29.4.1（`docker --context vm`）。所有样例均为可执行代码，位于 `samples/deps/`；结果日志采集自 VM `/root/ads-deps-out/`，本报告摘录关键事实。未测量项明确标注。

## 1. 版本与许可

| 组件 | 验证版本 | 许可 | 验证方式 |
| --- | --- | --- | --- |
| Go 工具链 | 1.25.14（镜像 `golang:1.25-bookworm`） | BSD-3-Clause | 主容器 + 样例构建 |
| DuckDB（Go 绑定） | `go-duckdb/v2 v2.4.3`，`duckdb-go-bindings v0.1.21` | MIT | 单测、CDC 真实写入/查询 |
| SQLite（控制面） | `modernc.org/sqlite v1.39.1` | BSD-3-Clause | goose 迁移与 API 测试 |
| chi / MCP Go SDK / goose / cron | chi v5.2.3 / go-sdk v1.9.1 / goose v3.26.0 / cron v3.0.1 | MIT / MIT / MIT / MIT | API、MCP 客户端联调 |
| dbt Core + dbt-duckdb | dbt Core 1.12.8，dbt-duckdb 1.12.0（Python 3.11） | Apache-2.0 | `samples/deps/dbt` |
| dlt | 1.34.0 + `[parquet]`（pyarrow），duckdb 1.4.4（Python 3.11） | Apache-2.0 | `samples/deps/dlt` |
| MCP Toolbox | `1.21.0+binary.linux.amd64.546b0a3` | Apache-2.0 | `samples/deps/toolbox` |
| go-workflows | v1.4.2（SQLite backend，modernc sqlite） | MIT | `samples/deps/workflows` |

依赖锁：根目录 `go.mod`/`go.sum`、`web/pnpm-lock.yaml`、`samples/deps/dbt/requirements.txt`、`samples/deps/dlt/requirements.txt`、`samples/deps/workflows/go.mod`/`go.sum`、Toolbox 镜像内固定版本 1.21.0。SBOM 与全量许可证清单尚未生成（见遗留项）。

## 2. dbt 构建与测试（`samples/deps/dbt`）

- 样例：seed `orders`（共享 4 行夹具）→ `stg_orders` 视图 → `mart_store_sales` 表；`schema.yml` 含 unique/not_null，另有 singular 测试断言门店 A 支付 GMV 为 175。
- 构建与运行命令（VM）：

```bash
cd samples/deps/dbt
docker build -t ads-sample-dbt .
docker run --rm --memory=1g ads-sample-dbt
docker run --rm --memory=1g --entrypoint bash ads-sample-dbt /work/run-failure.sh
```

- 实际结果：
  - `dbt build`：`PASS=11 WARN=0 ERROR=0 SKIP=0 TOTAL=11`（1 seed + 1 view + 1 table + 8 data tests + 1 singular test），wall 4.70s，最大 RSS 201,436 KB（约 197 MiB）。
  - 独立只读 DuckDB 查询：`MART_SCHEMA main MART_ROWS [('A', 175, 3)]`，与共享夹具一致。
  - 负例：向 `seeds/orders.csv` 追加重复 `order_id=1` 后 `dbt build` 非零退出（`DUPLICATE_BUILD_EXIT=1`），重复主键被 unique 测试阻断。
- 未验证：缺列/增量模型/位点恢复属于二期 dbt 模型契约范围；本次仅验证工具链可运行、测试可阻断。

## 3. dlt 分页与增量（`samples/deps/dlt`）

- 样例：进程内本地 HTTP 服务提供 `/items?page=&updated_after=` 分页接口（每页 2 行），dlt resource 按 `next_page` 翻页，使用 `dlt.sources.incremental("updated_at")` 维护水位线，目标为本地文件系统 Parquet（`file:///work/lake`），`write_disposition="merge"`、主键 `id`。
- 首次构建遇到缺少 `pyarrow`（`dlt[parquet]`）导致 normalize 失败，已通过 `dlt[parquet]==1.34.0` 修复并重跑。
- 命令：

```bash
cd samples/deps/dlt
docker build -t ads-sample-dlt .
docker run --rm --memory=1g ads-sample-dlt
```

- 实际结果：
  - run1 请求页 `[(1, ...), (2, ...), (3, ...)]`，落 1 个 Parquet 文件，读取 6 行；状态文件 `/work/pipelines/ads_orders_dlt/state.json` 存在。
  - 追加第 7 行（`updated_at=2026-01-01 09:10:00`）后 run2 仅请求 page 1，`updated_after=2026-01-01 09:07:00`，merge 后总行数 7。
  - wall 3.57s，最大 RSS 161,544 KB（约 158 MiB）。
- 未验证：真实数据库/HTTP 源端凭据、失败批次重放与 S3 目标属于二期范围。

## 4. MCP Toolbox 参数绑定（`samples/deps/toolbox`）

- 命令：

```bash
cd samples/deps/toolbox
docker build --build-arg TOOLBOX_VERSION=1.21.0 -t ads-sample-toolbox .
docker run --rm --memory=512m ads-sample-toolbox
```

- 实际结果：
  - 版本 `toolbox version 1.21.0+binary.linux.amd64.546b0a3`。
  - `toolbox --config /work/tools.yaml invoke query_store_gmv '{"store":"A"}'` 返回 `[{"store":"A","gmv":175}]`；`store=B` 返回 `[]`；注入参数 `A' OR '1'='1` 返回 `[]`，证明使用绑定参数而非拼接 SQL。
  - 启动 MCP HTTP 服务（`--enable-api`）后 `GET /api/toolset/orders` 返回注册工具 `query_store_gmv` 及参数 schema。
- **选型实证发现**：Toolbox 1.21.0 源码树中没有 DuckDB source（检索仓库 tree 中 `duckdb` 无匹配），本次最小样例使用其官方 SQLite source 完成参数绑定验证。与 `docs/TECH_STACK.md` 的边界一致：本地 DuckDB/Parquet 资产由 Go 查询服务持有连接并执行，Toolbox 用于后续外部只读源；二期将用真实外部源（PostgreSQL）复跑 Toolbox 路径。

## 5. go-workflows 重启恢复（`samples/deps/workflows`）

- 样例：SQLite backend 持久化工作流，`Step1` 计算 +1，`Step2` 计算 +1（2.5s），`WriteResult` 写结果文件。先启动实例，运行 worker1，直到 `events.log` 出现 `step2-start` 后 `kill -9`，确认结果文件不存在；再启动全新 worker2 进程恢复。
- 为演示快速接管，backend 显式配置 `WithStickyTimeout(0)`、`WithActivityLockTimeout(3s)`、`WithWorkflowLockTimeout(3s)`（默认锁超时为分钟级，生产可按需配置）。
- 命令：

```bash
cd samples/deps/workflows
docker build -t ads-sample-workflows .
docker run --rm --memory=512m ads-sample-workflows
```

- 实际结果：
  - `ABRUPT_KILL_AFTER_STEP2_START result_exists=no`
  - 重启后 `result=1002`；`STEP1_COUNT=1`（已完成活动结果复用，未重复执行）；`STEP2_START_COUNT=2`（被强杀时在途活动按至少一次语义重试）；`WORKFLOWS_RESTART_RECOVERY_OK`。
  - 结论：SQLite backend 可在进程崩溃后恢复工作流实例并继续完成；活动需保持幂等（与二期/三期设计一致）。

## 6. 主服务镜像与运行数据

| 指标 | 实测值 | 条件/说明 |
| --- | --- | --- |
| 最终镜像体积 | 257 MB | `ads:phase1`（`debian:bookworm-slim` + 静态 DuckDB Go 二进制 + 内嵌 Web；Node/Python 不在运行镜像） |
| 冷启动到 `/api/health` 就绪 | 278 ms | Docker 容器启动循环探测，VM 上首次请求成功时间 |
| 空闲常驻内存 | 16.41 MiB | `docker stats`，`--cpus=2 --memory=1g`，无请求 |
| CPU（空闲） | 0.00% | 同上 |
| 构建峰值内存 | 未测量 | 构建在 VM Docker daemon 内完成，未采集 daemon 峰值；记为遗留项 |
| 持久卷 | `/data`（uid 10001） | 绑定挂载需 `chown -R 10001:10001 <host-dir>`；SQLite `ads.db`、版本化 Parquet 与发布数据均在卷内 |

验证证据：

- 容器 HTTP 全流程（`scripts/e2e_http.py`，经 SSH 对 VM 上容器执行）：
  - `phase=all`：导入 3 行、追加至 4 行、工具按门店查询 150、发布 v1.1.0、追加后当前查询 175 而旧发布仍固定 150、发布 v1.2.0 可见 175、回滚/恢复、吊销令牌 401、未授权访问 401、非法 SQL 被拒、类型错误不产生半张表。
  - `before-restart`：回滚 v1.1.0 得 150，切回 v1.2.0 得 175。
  - `docker restart` + 清空浏览器存储后 `after-restart`：资产/工具/端点/版本持久存在，新令牌 MCP 查询 175；跨工作空间 API key 被 403，同工作空间 200，无效 key 401。
- 浏览器验证（Chrome headless + `scripts/browser_e2e.mjs`，对隔离容器 `127.0.0.1:18081`）：通过，详见 `PHASE1_REPORT.md` 与 `docs/reports/screenshots/`。
- SSE：`GET /api/workspaces/default/events` 返回 `event: ready` 与工作空间 ID；OpenAPI：`GET /api/openapi.yaml` 正常返回。

## 7. 遗留项

- 构建峰值内存未采集；SBOM/完整许可证清单待发版前生成。
- 1 亿行 CDC 与完整 10 分钟/30 分钟协议未执行（见 `CDC_REPORT.md`）。
- Toolbox 与真实 PostgreSQL 只读源联调、dbt 缺列/增量位点恢复、dlt 失败重放/S3 属于二期，按 `DEVELOPMENT.md` 推进。
- Windows 本机未验证 CGO/DuckDB 原生构建；一期构建与交付以 Linux 容器为准，原因：本机 MinGW GCC 16 静态库 TLS 符号不兼容，已按用户要求改用 VM Docker 构建。
