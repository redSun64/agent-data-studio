# 二期交付说明（DeepSeek 自测）

> 范围：仅二期两条路径（PostgreSQL 分析直连 → Toolbox → MCP；同步连接 → dlt 全量/水位 → 原始资产 → dbt-duckdb 清洗/汇总 → 质量检查 → 版本发布 → 已发布工具读取）。Linux 联调与完整验收由 Codex/用户复测。

## 1. 实现内容

- **连接与用途隔离**（`internal/store/connections.go`、`internal/api/connections.go`、迁移 `0002_phase2.sql`）
  - 外部连接持久化 `purpose=direct|sync`，服务端强制互斥；`direct` 必须填写数据库，`sync` 任务禁止引用直连连接，直连工具禁止引用同步连接。
  - 编辑保留原 ID；被工具/同步任务引用时禁止关闭对应用途，删除前检查引用。连接仅保存 `env:` / `secret://` 引用，明文密码仅 `POST /connections/test` 瞬时测试不落库。
  - 未保存配置测试不写库；保存后可刷新只读表/字段/样本元数据（PostgreSQL information_schema + 会话只读）。
- **PostgreSQL 分析直连 / Toolbox**（`internal/direct/direct.go`、`internal/api/tools.go`、`internal/api/query.go`）
  - 外部表只读浏览走 Go 只读会话；不创建平台资产。
  - 直连 SQL 工具经 `Toolbox` CLI（每调用临时生成 tools.yaml，密码只经子进程 env 占位符注入，不写配置/仓储）执行；模板条件与 `:name` 绑定编译为 `$n`，值不拼 SQL。
  - 调试、MCP 调用与端点复用一期发布鉴权/令牌/快照；零同步可调用。
- **dlt 同步与原始资产**（`internal/sync/sync.go`、`dlt_runner.py`、`internal/storage/storage.go`、`internal/api/sync.go`）
  - 全量 / 水位增量：增量取数 `cursor >= confirmed_watermark`（同水位边界不丢迟到低主键），Go 按主键 overlay 上一已发布快照与新批次（保留批次内重复主键以便下游 unique 测试发现）；全量替换快照。
  - 每个 `runKey` 独立暂存目录/前缀；记录批次文件清单、大小/SHA、dlt load id/state、水位、错误日志；同 `runKey` 重放直接复用已确认结果，失败重试复用已完成暂存批次。
  - 先发布原始层不可变资产版本并切换指针，再确认批次与推进水位；支持本地 Parquet 与 S3 兼容存储（同一发布/清单流程，S3 上传合并快照+manifest，Go SDK S3 读写）。
- **dbt-duckdb 模型契约**（`internal/models/models.go`、`internal/api/models.go`、`internal/engine/parquet.go`）
  - 模型 CRUD（revision 冲突检测）、物化方式 table/view/incremental、参数、唯一/非空测试、目录；Spec 为源，运行目录单向生成。
  - 预览：受控 Jinja（`ref`/`source`/`var`/`config`、`is_incremental()` 按当前快照取 false 分支，拒绝危险宏），Go 绑定参数在 DuckDB 当前不可变输入快照上限量查询。
  - 构建：固定输入版本、隔离 `model_runs/<buildId>` 目录、临时 DuckDB、profiles、models、schema tests、sources；`dbt build --select +<model>`，超时/取消清理进程树；解析退出码、manifest.json、run_results.json、编译 SQL 与可定位诊断。
  - 增量：已有发布版本时先恢复上一版本目标状态再执行 dbt incremental；首次无历史表按全量执行。
  - 发布：dbt build 全部通过后导出候选 Parquet，校验破坏性字段变更（删除/类型/主键变化）并列出受影响工具；全部通过才写不可变版本并切换指针；失败保留旧版本可读与诊断；按 `runKey` 复用已完成产物。
  - 视图保留定义 SQL/compiled SQL/输入版本；旧版本文件保留供在途读者读取。
- **前端**：数据源页真实新建/编辑/测试/删除连接（含凭据引用与瞬时密码）；数据集成页生产模式同步任务面板（创建/编辑/运行/重放 runKey/批次与水位/错误）；资产与 SQL 页模型草稿保存、测试编辑、增量/表/视图、预览、保存并物化、示例模型（`stg_orders` 增量清洗 + `mart_store_sales` 门店汇总视图）与目录操作；工具页直连工具沿用现有调试/MCP 参数绑定路径。
- **容器/依赖**：运行镜像内置 Python venv（dbt-duckdb 1.12.0、dlt[parquet,s3] 1.34.0、sqlalchemy、psycopg2-binary）与 Toolbox 1.21.0；无常驻 Python 服务。
- **夹具/脚本**：`fixtures/postgres/{init,append,inject_duplicate,fix_duplicate,late_same_watermark_low_pk}.sql`、`scripts/pg_fixtures.sh`、`fixtures/models/*`；OpenAPI 已补二期端点。

## 2. 启动与初始化命令

```bash
# 构建（Linux Docker，含 Web + Go + Python/Toolbox）
docker build --build-arg ADS_VERSION=0.2.0 --build-arg ADS_BUILD_COMMIT=$(git rev-parse --short HEAD) -t ads:phase2 .
# 或本机已安装 dbt/dlt/toolbox 时
cd web && pnpm build && cd ..
CGO_ENABLED=1 go build -tags embedweb -o bin/ads ./cmd/ads

# PostgreSQL 样例库（已有实例可复用）
# 以下口令均为占位符，运行时由环境变量注入，不要提交到仓库
docker run -d --name ads-pg -e POSTGRES_PASSWORD="$PG_PASSWORD" -e POSTGRES_DB=ads -p 127.0.0.1:5432:5432 postgres:16
DATABASE_URL="postgresql://postgres:${PG_PASSWORD}@127.0.0.1:5432/ads" scripts/pg_fixtures.sh init
export ADS_PG_PASSWORD="$PG_PASSWORD"

# 启动服务（SQLite goose 自动迁移到 0002_phase2）
ADS_DATA_DIR=./data ADS_DBT_BIN=dbt ADS_PYTHON_BIN=python3 ADS_TOOLBOX_BIN=toolbox ./bin/ads
# 容器：
# docker run -d --name ads-phase2 -v /srv/ads-data:/data -p 127.0.0.1:18080:8080 -e ADS_PG_PASSWORD=... ads:phase2
```

页面：`http://127.0.0.1:8080/`；健康检查 `GET /api/health`；接口文档 `GET /api/openapi.yaml`。

S3 兼容存储：运行服务时设置 `ADS_S3_ACCESS_KEY` / `ADS_S3_SECRET_KEY`，在同步任务中选择 `s3`、填写 Endpoint/Bucket/Prefix 及凭据引用 `env:ADS_S3_ACCESS_KEY` / `env:ADS_S3_SECRET_KEY`。

## 3. 本地快速自测结果

- `cd web && pnpm build`：通过（tsc + Vite）。
- `cd web && node --test tests/tool-sql.test.mjs`：通过（工具模板对齐一期）。
- `go test ./internal/store ./internal/policy ./internal/tools`：通过（迁移 0002 + 连接/同步批次/模型/构建记录 Store 往返、破坏性字段与受影响工具、模板单测）。
- `go vet ./internal/...`：通过。
- 环境限制：当前 Windows 本机 MinGW GCC 与 DuckDB 静态绑定链接失败（一期已知限制），因此依赖 DuckDB 的 `internal/api`/`internal/engine` Go 集成测试与真实 PostgreSQL/dlt/dbt/Toolbox/S3 联调未在本机执行；Linux 上建议：
  ```bash
  go test ./... -count=1 && go vet ./...
  # 按 DEVELOPMENT.md 二期复验场景浏览器与真实 MCP 客户端走一遍
  ```

## 4. 未测项 / 交 Codex 复测

- Linux 容器构建、全部 Go 测试、浏览器与真实 MCP 直连工具调用（含零同步资产数为零）。
- 真实 PostgreSQL：连接测试/编辑/用途互斥；dlt 首批 → 150，重复主键注入 dbt unique 失败且旧版本可读，修复追加同水位批次重放两次仍 175，迟到同水位低主键。
- S3 兼容存储与本地目录的行数/金额/文件清单一致性；旧版本文件在旧查询完成前可读。
- dbt 缺列/增量跨构建目标状态恢复、视图定义与输入版本、dbt 缺少/超时/取消清理、破坏性字段变更阻断提示工具。
- 容器内 `dbt/dlt/toolbox` 锁定依赖安装与真实 PATH/环境变量；Toolbox PostgreSQL source 参数绑定与注入拒绝复跑。

## Codex 核心流程复验 · 2026-12-23

- 提交 0ab1d07 在 Linux VM 通过 go test -count=1 ./...。独立测试容器中，PostgreSQL 只读连接、dlt 写 RustFS、dbt source/ref 两层构建和带令牌 MCP 调用已实跑。三行首批汇总 150，同水位低主键追加 25，重复运行同批次仍为四行。直连与仓库工具均返回 175。
- 联调过程中也验证了本地 Parquet 两版可读、唯一检查失败阻止新模型发布。前端构建及 Chrome 回归通过，覆盖首页打开连接对话框、文件入仓、查询、工具发布、MCP 和清空浏览器存储后回读。
- 边界为小样本功能验证。使用独立依赖镜像，未验证最终 Dockerfile 全新构建、二期全部页面操作、复杂增量模型与破坏性变更全矩阵。性能专项留到三期完成后。
