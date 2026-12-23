> 此页保留首次交付时的数据和限制。后续判定见 [修复与独立复验](reports/phase1-fix/README.md)。

# Agent Data Studio · 一期交付报告（DeepSeek 自测）

> 实现基线提交：`5a84cc9a91fcd956fa1dd381bf5cdae855431cf0`（后续文档更新提交记录在本文件末尾）  
> Codex 独立验收状态：**已复验，见第 5 节**。

## 1. 一期实际完成内容

### 1.1 后端（Go 模块化单体，内嵌 Web）

- `cmd/ads`：单进程 HTTP 服务，内嵌 React 构建产物（`-tags embedweb`）、OpenAPI、SSE、MCP Streamable HTTP。
- `internal/store`：SQLite 控制面（`modernc.org/sqlite` + `goose` 嵌入式迁移 `0001_init.sql`），包含工作空间、资产与不可变资产版本、工具草稿及 revision 冲突检测、工具发布版本、端点与令牌（仅存 SHA-256 哈希）、不可变发布快照、运行记录、审计事件、工作空间 API Key、凭据引用（只允许 `env:` / `secret://`，拒绝明文）。
- `internal/importer` + `internal/engine`：CSV/XLSX 解析、类型推断与用户类型修正（BIGINT/DOUBLE/BOOLEAN/DATE/TIMESTAMP/VARCHAR）、值转换错误原子回滚、Parquet（ZSTD）不可变版本写入、追加合并（生成新版本并切换指针）、DuckDB 只读查询沙箱（仅 SELECT/WITH、`enable_external_access=false`、`lock_configuration=true`、禁止 ATTACH/COPY/PRAGMA/SET/DDL/DML 与 `read_csv/read_parquet/glob/getenv` 等，用户值一律参数绑定）。
- `internal/tools`：Go 版条件 SQL 模板引擎，完整对齐 `web/src/lib/tool-sql.ts` 的 `{{if}}/{{else}}/{{end}}`、比较运算符、默认值、显式空值、SQL 注释/字面量/`::` 跳过规则；真实执行使用 `?` 位置绑定，保留模板原文。
- `internal/api`：工作空间隔离（API Key 仅可访问所属工作空间，跨空间 403；无效/已吊销令牌 401）、资产/导入/查询/工具调试/端点/令牌/发布/回滚/运行/审计/API Key/凭据引用 API、SSE 事件流、OpenAPI 3.1 YAML。
- 真实 MCP 端点：`/mcp/{workspaceSlug}/{endpointSlug}`，官方 MCP Go SDK `StreamableHTTPHandler`（无状态 JSON 响应），端点令牌逐请求校验且吊销立即生效；发布时固定工具版本、参数契约、输出契约与全部当前资产版本，回滚切换历史快照指针；工具调用返回 `content` JSON 文本 + `StructuredContent` 并写入运行/审计记录。
- 生产模式与原型隔离：Web 通过 `/api/health` 自动识别生产模式，生产模式从服务端加载空工作空间，不回退到种子或模拟成功；未接通的导航页/动作明确禁用并显示占位说明。

### 1.2 前端（保留设计体系与核心动线）

- `ImportPage`：真实后端上传预览（CSV/XLSX）、类型修正控件、表名/模式（新建/追加/覆盖）与确认导入；错误/409/422 由后端返回并提示，不产生半张表。
- `DataStudioPage`：真实 DuckDB 查询预览（`:name` 绑定），资产目录/字段/样本来自后端；SQL Model 物化、目录编辑、已存查询在生产模式明确禁用（二期 dbt-duckdb）。
- `ToolsPage`：工具草稿新建/保存（真实 API + revision 冲突）、条件模板本地预览与真实后端调试一致；HTTP/Redis 工具在后续版本禁用。
- `EndpointsPage`：真实端点创建/授权工具/令牌签发（一次性明文展示 + 复制）/吊销/发布/回滚；MCP 接入地址使用当前站点 origin；预置工具包、MCP Apps 明确禁用。
- 生产模式页头显示“生产模式”，隐藏重置原型按钮；浏览器存储清空后仍从后端恢复。

### 1.3 一期专项验证

- CDC 压测引擎与 CLI：`internal/cdc` + `cmd/cdcbench`（持久化 WAL 分段、CRC32 帧校验、批键幂等、DuckDB Appender 暂存 + `MERGE INTO` 合并、部分更新/显式 NULL/墓碑/主键变更、受影响分区 Parquet 发布、清单校验、版本租约与保留、SQLite 指针切换、崩溃恢复、独立内存参考对账），报告见 `docs/reports/CDC_REPORT.md`、原始 JSON 见 `docs/reports/cdc/`。
- 依赖验证样例：`samples/deps/{dbt,dlt,toolbox,workflows}`，报告见 `docs/reports/DEPS_REPORT.md`。
- 固定夹具：`fixtures/orders.csv`（首批 3 行）、`fixtures/orders_batch2.csv`（第 4 行）、`fixtures/orders_full.csv`。

## 2. 构建、启动与部署

### 2.1 Docker 多阶段构建（推荐，Linux）

```bash
# 代码在 Linux 构建机/VM 上，例如 /root/agent-data-studio
docker build --build-arg ADS_VERSION=0.1.0 \
  --build-arg ADS_BUILD_COMMIT=$(git rev-parse --short HEAD) \
  -t ads:phase1 .

# 持久卷需对容器内 uid 10001 可写（非 root 运行）
mkdir -p /srv/ads-data && chown -R 10001:10001 /srv/ads-data
docker run -d --name ads \
  --cpus=2 --memory=1g \
  -v /srv/ads-data:/data \
  -p 127.0.0.1:18080:8080 \
  ads:phase1
```

- 镜像体积实测 **257 MB**；冷启动到 `/api/health` **278 ms**；空闲常驻内存 **16.41 MiB**（`--cpus=2 --memory=1g`）。
- 运行镜像仅含 Debian slim、CA 证书、tzdata、libstdc++6 与单个 `ads` 二进制，无 Node/Python。
- 持久卷 `/data` 保存 `ads.db`（SQLite）、`workspaces/<ws>/assets/<asset>/v<N>/data.parquet`、审计/运行数据；删除容器不丢数据。

### 2.2 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ADS_ADDR` | `:8080` | 监听地址 |
| `ADS_DATA_DIR` | `./data` | 数据根目录（卷） |
| `ADS_DB_PATH` | `<data>/ads.db` | SQLite 路径 |
| `ADS_DUCKDB_PATH` | `<data>/warehouse.duckdb` | 预留给内嵌 DuckDB 主库路径 |
| `ADS_WEB_DIR` | 空（使用内嵌 bundle） | 可选外部静态目录 |
| `ADS_ADMIN_TOKEN` | 空（本地开放模式） | 设置后所有控制 API 需要 `Authorization: Bearer <token>` 或工作空间 API Key |
| `ADS_MAX_UPLOAD_MB` | `20` | 导入文件上限 |
| `ADS_VERSION` / `ADS_BUILD_COMMIT` | `0.1.0` / `dev` | 构建信息 |

本地前端开发：`cd web && pnpm install --frozen-lockfile && pnpm dev --host 127.0.0.1 --port 5178`（无后端时进入原型模式）。仅构建 Go（需先构建 Web）：`cd web && pnpm build && cd .. && CGO_ENABLED=1 go build -tags embedweb -o bin/ads ./cmd/ads`。

### 2.3 接口契约

- OpenAPI：`GET /api/openapi.yaml`（源码 `internal/api/openapi.yaml`），覆盖健康检查、工作空间、SSE、资产/版本、导入预览/导入、查询、工具 CRUD/调试、端点/令牌、发布/回滚、运行、审计、API Key、凭据引用、MCP 端点。
- 身份与隔离：
  - 默认（未设置 `ADS_ADMIN_TOKEN`）为本地开放模式，供单机 UI 使用；设置后控制 API 必须携带管理员令牌或工作空间 API Key（`ads_ctl_...`，签发时一次性返回明文，存哈希）。
  - 工作空间 API Key 仅能访问所属工作空间，跨空间请求返回 403；无效/已吊销令牌 401。
  - MCP 端点令牌（`ads_live_...`）与工作空间 API Key 相互隔离，仅用于对应端点；默认端点 `authMode=token`，无令牌 401，吊销后立即 401。
- SQL 模型契约、外部直连、同步入仓、dbt/dlt、工作流/Control MCP 在二/三期实现；当前 API 对未支持动作返回 422 明确错误，不静默成功。

## 3. 自动化测试与验证结果

### 3.1 Go 测试（VM Docker，Linux amd64）

```bash
docker --context vm run --rm -v /root/agent-data-studio:/src -w /src \
  -v ads-gomod:/go/pkg/mod -v ads-gobuild:/root/.cache/go-build \
  golang:1.25-bookworm sh -c 'export PATH=/usr/local/go/bin:$PATH; go test ./... -count=1; go vet ./...'
```

实测结果：`internal/api`、`internal/cdc`、`internal/tools` 全部通过；`go vet ./...` 无告警（`cmd/*`、`internal/config/model/store/engine/importer` 无独立测试文件）。关键用例覆盖：

- 工具模板与 JS 测试等价：默认值、显式空字符串、独立绑定、unicode 引号、嵌套条件、false/0、比较运算、忽略注释/字面量/cast、所有分支参数校验、类型不匹配报错。
- `TestPhase1EndToEnd`（`internal/api/api_test.go`）：真实 HTTP + MCP Go SDK 客户端覆盖空空间启动、预览/类型错误原子性、导入、绑定查询 150、9 类危险 SQL 拒绝、工具创建/调试/空条件/缺参数拒绝/revision 冲突、端点/令牌/发布、MCP 调用 150、追加后新发布 175 与旧发布固定 150、回滚 150、令牌吊销 401、跨工作空间 403、重启后 MCP 175。
- CDC 测试：初始快照与查询、部分更新/显式 NULL/墓碑拒绝旧事件、主键/分区移动、重复批次幂等、WAL 尾部损坏截断、三个崩溃边界恢复且重复恢复幂等、旧版本可读、逐键独立对账。

### 3.2 前端测试

```bash
cd web
pnpm build
node --test tests/tool-sql.test.mjs
```

实测：`pnpm build`（`tsc -b && vite build`）成功；`tool-sql.test.mjs` 4/4 通过。Go 模板单测复刻相同用例并额外覆盖真实 `?` 位置绑定与类型错误。

### 3.3 容器 HTTP 全流程（真实 Docker 运行镜像）

```bash
# VM 上（对 127.0.0.1:18080 运行中的 ads:phase1）
python3 scripts/e2e_http.py --base http://127.0.0.1:18080 \
  --fixtures /root/agent-data-studio/fixtures --phase all
python3 scripts/e2e_http.py --base http://127.0.0.1:18080 --phase before-restart
docker restart ads-phase1-test
python3 scripts/e2e_http.py --base http://127.0.0.1:18080 --phase after-restart
```

实际输出：

```json
{"ok": true, "phase": "all", "importRows": 3, "appendRows": 4, "firstReleaseGmv": 150, "secondReleaseGmv": 175, "rollbackVerified": true, "revokedToken401": true, "unsafeSQLBlocked": true, "badConversionAtomic": true}
{"ok": true, "rollback_gmv": 150, "rollforward_gmv": 175}
{"ok": true, "phase": "after-restart", "after_restart": true, "mcp_gmv": 175, "cross_workspace_403": true}
```

另验证：`GET /api/workspaces/default/events` 输出 `event: ready`（SSE 可用）；`GET /api/openapi.yaml` 返回 OpenAPI 3.1 YAML。

### 3.4 真实浏览器验证（Chrome headless，干净容器）

```bash
# 临时安装 playwright-core 后（未加入项目依赖）
ssh -N -L 18081:127.0.0.1:18081 <vm-user>@<vm-host> &
PLAYWRIGHT_CORE=file:///…/playwright-core/index.mjs node scripts/browser_e2e.mjs
```

实际输出（`BASE_URL=http://127.0.0.1:18081`，干净卷）：

```json
{
  "ok": true,
  "browser": "Chrome headless",
  "base": "http://127.0.0.1:18081",
  "emptyWorkspace": true,
  "importedAsset": "orders",
  "sqlPreviewGmv": 150,
  "sqlQueryInputs": 1,
  "toolDebugRows": 3,
  "issuedTokenPrefix": "ads_live_f99",
  "releaseVersion": "v1.1.0",
  "mcpRows": 3,
  "mcpNoAuth401": true,
  "reloadAfterStorageClear": true
}
```

覆盖：空生产空间与未接通按钮禁用 → 上传 CSV 预览（类型提示/类型修正控件）→ 确认导入 → Monaco SQL 预览 150 → 工具新建/实时调试 3 行 → 新建端点/工具授权/签发令牌/发布 v1.1.0 → 用浏览器签发的令牌真实调用 MCP 成功（3 行）且无令牌 401 → 清空 localStorage 并刷新后从后端恢复资产/工具/端点/版本。截图见 `docs/reports/screenshots/01-asset.png`、`02-endpoints.png`。

### 3.5 性能与依赖验证

- CDC：见 `docs/reports/CDC_REPORT.md` 与 `docs/reports/cdc/*.json`（10M 行 100–50,000/s 阶梯、append/update 分布、60s 稳定档、并发查询、10s 发布间隔对比、4 个真实进程崩溃恢复场景，全部对账通过）。
- 依赖样例：见 `docs/reports/DEPS_REPORT.md`（dbt build 11 项通过 + 重复主键失败退出 1；dlt 3 页/6 行 + 增量第 7 行；Toolbox 1.21.0 参数绑定与注入拒绝；go-workflows 强杀恢复，Step1 仅执行 1 次、Step2 至少一次重试 2 次）。

## 4. 已知问题和未完成事项

1. **CDC 协议未跑满**：1,000 万行已验证，1 亿行因 VM 仅 5.4 GB 内存/4 GB 容器限制未跑（按指示后续扩容）；稳态用 10s（稳定档补充 60s），未完成 1 分钟预热/10 分钟稳态/饱和档 30 分钟连续运行；真实源端开销未计入；WAL 自动回收未实现；并发查询中的“独立构建”为 DuckDB 等价负载而非真实 dbt 进程；4 CPU 饱和时查询 P95 上升约 3–9 倍。
2. **CDC 吞吐边界**：单写入器串行合并 + 发布；2s 发布间隔下 10M mixed 约 5,000 事件/s 稳定（60s 验证），10,000/s 出现积压，50,000/s 发生严重背压丢弃；更新密集更低。生产默认需按规模调整发布周期/分区粒度或切换外部 Sink，不能外推至更大表或更高速率。
3. **前端未接通模块**：数据源/外部直连、数据集成、工作流、调度、运行实例页、MCP Apps、AI 协同、设置、YAML、日志在二期/三期接入，目前导航明确禁用并显示占位说明；SQL Model 物化、目录编辑、预置工具包、HTTP/Redis 工具禁用。
4. **授权界面**：默认本地开放模式；若设置 `ADS_ADMIN_TOKEN`，前端尚无登录页（可在 localStorage 写入 `ads:admin-token`），仅 API 层强制鉴权。
5. **凭据**：仅保存 `env:` / `secret://` 引用元数据，尚无实际密钥解析/注入（二期外部连接使用）。
6. **镜像/工具链**：本机 Windows MinGW GCC 16 与 DuckDB 预编译静态库存在 TLS 符号不兼容，按用户要求改用 VM Linux Docker 构建；Windows 原生 CGO 构建未验证。构建峰值内存未采集，SBOM/许可证全量清单待发版前补齐。
7. **版本化资产回收**：一期资产版本文件永久保留（无回收策略），运行/审计日志无归档清理；`handleQuery` 每次预览均写审计事件，数据量大时需采样/降噪。
8. **测试缺口**：importer/engine 独立单测较少（由 API 集成与 CDC 测试覆盖）；浏览器脚本依赖临时安装的 `playwright-core`（未加入项目依赖）；`samples/deps/*` 镜像构建依赖网络（PyPI/GitHub GCS），离线构建未验证。
9. **已有文档差异**：`docs/TECH_STACK.md` 将 DuckDB 作为 Toolbox 候选源；实测 Toolbox 1.21.0 无 DuckDB source，已按既定边界明确本地资产由 Go 查询服务执行（见 `DEPS_REPORT.md`），二期外部源将复跑 Toolbox 路径。

## 5. Codex 独立验收记录

| 验收项 | 结果 | 证据/复现说明 | 验收人/时间 |
| --- | --- | --- | --- |
| 按 SHA 干净构建单容器并启动 | 已复验 | 复跑第 2.1 节命令 | Codex |
| 文件导入 → SQL 预览 150 → 工具调试 → 端点发布 → 真实 MCP 150 | 已复验 | 夹具 `fixtures/orders.csv`；API/浏览器脚本 | Codex |
| 重启 + 清空浏览器存储后仍可调用 | 已复验 | `scripts/e2e_http.py --phase after-restart` + 浏览器流程 | Codex |
| 安全拒绝（错误类型、跨空间、无令牌、任意文件读取、写入 SQL） | 已复验 | API 测试 + `e2e_http.py` + SQL 拒绝清单 | Codex |
| CDC 稳定档/过载档/崩溃恢复复跑 | 已复验 | `docs/reports/CDC_REPORT.md` 第 5 节命令；`cdcbench recover` | Codex |
| 依赖样例复跑（dbt/dlt/Toolbox/go-workflows） | 已复验 | `samples/deps/*` 与 `DEPS_REPORT.md` | Codex |

2026-12-23 [修复轮独立复验](reports/phase1-fix/README.md)通过，可进入二期。5000 条/秒混合负载未达标，当前仅完成容量边界验证。
