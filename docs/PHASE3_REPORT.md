# 三期交付说明：可恢复的生产工作流

> 范围：持久 DAG、调度/补跑/重试/取消、运行快照、崩溃幂等恢复、运行日志、受审 Control MCP/YAML、运维（升级/备份恢复/配额/脱敏/许可）。Windows 本机仅完成纯 Go 单测与类型/编译校验。

## 1. 实现内容

### 持久工作流与执行语义

- 新增 SQLite 迁移 `internal/store/migrations/0003_phase3.sql`：
  - `workflows` / `workflow_versions`：定义、cron、timezone、revision 历史。
  - `runs` 扩展：`workflow_id`、`workflow_revision`、`idempotency_key`、`timezone`、`definition_version`、`definition_json`、`input_snapshot_json`、`retry_of`、`retry_count`、`cancel_requested`、`current_step_id`；唯一幂等索引 `(workspace_id,target_type,target_id,idempotency_key)`。
  - `run_steps` / `run_logs`：节点级状态机（pending/running/success/failed/waiting/canceled/reused）、重试次数、耗时、输出、runKey、持久日志序号。
  - `change_requests`：Agent/YAML 变更审核队列与 before/after、dry-run、校验记录。
- `internal/workflow`：
  - `Manager` 以 SQLite 为权威状态，启动时扫描未完成运行：`cancel_requested` 直接收敛 canceled；running 节点回退 pending/queued 后幂等续跑。
  - go-workflows 活动并发上限（`ADS_MAX_CONCURRENT_RUNS`，默认 2）。
  - 节点类型：`sync`（dlt 同步，确定性 runKey 重放/复用）、`model`（dbt 构建，使用运行快照模型定义与确定性 runKey）、`ready`（资产版本就绪）、`check`（行数阈值）、`query`（只读 SQL，绑定 `:bizdate`）。
  - 质量失败/超时/异常节点标记 failed，下游标记 waiting 且不发布；成功节点在失败续跑时标记 reused。
  - 手动/调度/按日补跑触发；默认幂等键按工作空间、工作流和业务日去重，重复触发同一业务日只生效一次，补昨天与今天互不覆盖。手动/失败续跑通过独立 retry 接口创建 `retryOf` 新运行，沿用原定义与输入快照。
  - 取消：`POST /runs/{id}/cancel` 写取消标记并 cancel 活动 context，`internal/runner.Run` 终止整个进程树（dbt/dlt 子进程）；运行/节点收敛为 canceled。
  - 调度：`robfig/cron/v3` 标准 5 段表达式 + `time.LoadLocation` 时区计算下次/当前分钟触发；每 10 秒评估并依赖 DB 幂等键去重。被启用工作流包含的模型跳过独立 cron 触发；独立 `triggerMode=cron` 模型按日幂等构建。
  - 运行快照：创建运行固定定义 JSON + 当前资产版本映射 + 模型/SyncJob 快照，执行期间修改模型定义不影响本次运行；`model_builds` 增量目标状态恢复沿用二期逻辑。
- `internal/models` 幂等加固：
  - 新增 `BuildWithModels`（模型定义快照）。
  - 发布前按 `manifest.runKey` 查找已发布版本，崩溃在“版本已切换、构建检查点未写”时复用已有不可变版本；每个候选发布后立即写 `PublishedVersionIDs` 检查点，避免重复发布。`internal/sync` 同样在发布前按 runKey 复用已发布快照并在发布后推进批次/水位。
- SSE：`internal/api/events.go` 为事件分配 id 并保留工作空间历史环形缓冲；支持 `Last-Event-ID` / `?after=` 断线续看与自动重放；前端生产模式使用 EventSource 自动重连并回源 REST 刷新权威状态。

### 受审 Control MCP / YAML / 变更审核

- `internal/wfspec` 共用 `ads.io/v1` 资源校验：Workflow/Model/WorkspaceBundle YAML 解析、cron/时区、DAG 拓扑/环检测、资源引用、模型 SQL/测试/触发方式、revision 冲突。
- API：
  - `GET/POST /api/workspaces/{ws}/workflows`、`GET/PATCH/DELETE /workflows/{id}`、`POST /workflows/{id}/run|backfill`、`GET /runs`、`GET /runs/{id}`、`/steps`、`/logs?after=`、`POST /runs/{id}/cancel|retry`。
  - `GET /change-requests`、`POST /change-requests`、`GET /change-requests/{id}`、`POST .../approve|reject`。
  - `GET /yaml`、`POST /yaml/validate`、`POST /yaml/apply`（支持 `review:true` 转待审）。
- Control MCP `/control-mcp/{wsSlug}`：
  - 仅接受工作空间 API Key（`ads_ctl_`）/管理员令牌；业务 Endpoint Token 不能访问，管理/审批接口要求管理权限 scope，业务 MCP 端点不接受 API Key。
  - 工具：`get_workspace_context`、`get_guide`、`list_connections`、`discover_catalog`、`describe_table`、`sample_rows`、`validate_workflow`、`dry_run_workflow`、`upsert_workflow_draft`、`validate_model`、`upsert_model_draft`、`upsert_tool_draft`、`submit_change_request`、`get_change_diff`、`list_change_requests`、`list_audit_events`、`list_runs`、`get_run`。
  - 不暴露 approve/publish 工具；Agent 草稿只进入 pending 队列，必须人工审核批准并做 revision 校验后才应用。所有调用写审计。
- 管理隔离：`principal.Scopes` 从 API Key 读取；工作流/变更审批/应用等管理接口校验 `write/admin/manage` scope；业务端点 token 与工作空间 API Key 分表校验。

### 运维能力

- 升级：goose 启动自动应用 `0003_phase3.sql`；`GET /api/system/info` 返回版本、schemaVersion、配额与许可摘要。
- 备份恢复：新增 `GET /api/system/backup`（SQLite `VACUUM INTO` 一致性快照，仅本机/管理员）与 `scripts/backup.sh` / `scripts/restore.sh`（数据目录 + SQLite 在线备份）。
- 配额：`ADS_MAX_UPLOAD_MB`（上传上限）、`ADS_MAX_CONCURRENT_RUNS`、`ADS_RUN_HISTORY_LIMIT`；单次 YAML 最多 80 工作流/200 模型，单工作流最多 100 节点。
- 脱敏：运行日志落盘前 `RedactLog` 过滤 Bearer/密码/secret/token/key 键值、URL 凭据与常见敏感环境变量值；审计/快照仅保留凭据引用。
- 许可清单：`docs/LICENSES.md`，并与 `/api/system/info` 保持一致。

### 前端接入

- `App.tsx` 生产模式开放工作流、调度任务、运行实例、运行日志审计、YAML 配置、AI 协同与 Control MCP；不再显示这些页面的“后续阶段”占位。
- `FlowPage`：生产模式读取/创建/更新真实工作流，保存草稿/发布调度走 `/workflows`，试运行提交真实持久运行并跳转运行实例。
- `OpsPage`：真实调度启用/时间修改、立即运行、按日补跑、失败续跑（`retry`）、取消运行；展示节点结果/错误。
- `LogsPage`：生产模式展示所选运行的持久日志与审计表（轮询活动运行日志）。
- `AgentControlPage`：显示真实 Control MCP 地址；生产模式“提交 Agent 草稿”调用真实变更申请 API（进入待审队列）；页面展示真实 Control 工具清单。
- `YamlPage`：生产模式加载服务端 `ads.io/v1` WorkspaceBundle，Preview 调用 `/yaml/validate` 展示 dry-run 报告，应用调用 `/yaml/apply` 并刷新工作空间。
- `ChangeRequestsDrawer` + store：真实批准/驳回 API、Control API Key 签发/吊销；store 映射后端 flows/changeRequests/runs，SSE 事件节流刷新。
- 前端 API 扩展见 `web/src/lib/api.ts`；类型扩展见 `web/src/types/studio.ts`。

### 设计说明

- 持久执行使用 `go-workflows` v1.4.2 SQLite backend（`internal/workflow/durable.go`，独立 `workflows.db`）：每次运行以确定性 instanceID=runID 创建 `RunStudioDAG` 实例并执行单一活动 `studio.run.v1`；活动内 `consume` 注册取消句柄并驱动 `executeRun` 按 `runs/run_steps` 权威状态机执行步骤。活动重放/进程重启由 go-workflows 历史恢复 + 应用层步骤幂等与 runKey 发布幂等共同保证。cron 仅用 `robfig/cron/v3` 计算触发时间，持久恢复交给运行库。
- 补跑使用隔离目录 `backfills/<rootRunID>/catalog.db`（SQLite VACUUM INTO 快照）执行，可写独立资产目录但不推进实时资产指针/水位；重试与进程重启复用同一根补跑目录。

## 2. 启动与升级

```bash
# Linux 构建（新增依赖：robfig/cron/v3、gopkg.in/yaml.v3）
cd web && pnpm install --frozen-lockfile && pnpm build && cd ..
CGO_ENABLED=1 go build -tags embedweb -o bin/ads ./cmd/ads

# 运行（旧数据卷自动迁移到 0003）
ADS_DATA_DIR=/data ADS_ADDR=:8080 ADS_MAX_CONCURRENT_RUNS=2 ADS_RUN_HISTORY_LIMIT=500 ./bin/ads
```

## 3. 本地快速自测结果（Windows 离线环境）

- `go test ./internal/wfspec ./internal/store -count=1`：通过（含 `phase3_test.go`：工作流 CRUD/revision 冲突、幂等运行、步骤/日志、cancel 标记与恢复、变更申请 roundtrip、runKey 发布幂等查找、ads.io/v1 YAML 校验）。
- `go build ./internal/...`：通过（全部内部包类型检查/编译；DuckDB 依赖未链接为可执行）。
- `go vet ./internal/api ./internal/wfspec ./internal/store ./internal/workflow`：通过。
- Windows 本机 `go test ./internal/api` 在链接阶段因 DuckDB 静态绑定 MinGW 已知限制失败（一期已知），未执行 API 集成测试；新增 `internal/api/phase3_test.go` 覆盖查询型工作流运行/幂等/补跑、YAML validate/apply、Control MCP 草稿待审+人工批准、草稿令牌不可审批、Endpoint Token 隔离与审计，Linux 结果见下文。
- `cd web && pnpm build`：通过（tsc + Vite 构建）；`node --test tests/tool-sql.test.mjs`：4 项通过。
- 说明：go.mod 新增直接依赖 `github.com/cschleiden/go-workflows v1.4.2`（含 SQLite backend 间接依赖）、`github.com/robfig/cron/v3 v3.0.1`、`gopkg.in/yaml.v3 v3.0.1`；`go mod tidy` 因间接依赖测试包 `lib/pq` 未缓存未重排，但 `go build`/`go vet` 已验证编译闭包。

## 4. Codex 独立复验 · 2026-12-23

三期核心功能通过。基线为 84ba607，复验中补齐同步确认事务、SSE 重连及工作台刷新。独立 Linux 测试容器使用二期依赖镜像、新编译的 Go 程序与前端构建产物，未覆盖从零拉取所有依赖。

- Linux 下 go test -count=1 ./...、前端 pnpm build 和四项模板测试通过。Chrome 从工作台进入 DAG 并试跑，调度、实例、日志、Control MCP 和 YAML 页面可打开。YAML 校验、应用、令牌隔离和草稿审批通过 API 与真实 MCP 客户端测试。
- 同一业务日默认复用运行。实际 cron 触发一次。失败续跑节点依次为 reused、failed、waiting，取消 dbt 后无残留子进程。SSE 断点 1 从 2 续收，服务重启后过大的游标可恢复。内存窗口最多 1000 条，长期日志从 SQLite 读取。
- dbt 运行中强制停止后重启，前序节点未重跑。独立测试构建在 dlt 暂存完成后、发布完成但位点未确认时分别退出。恢复后两行订单仅有一个资产版本，位点已确认。追加一行后同步与模型 DAG 得到 175。
- 补跑目录为 ADS_DATA_DIR/backfills/首次运行ID，保留独立控制库及产物。使用 dbt 变量 bizdate，补跑结果为 2026-12-22，正式资产仍为 2026-12-23。源端不会自动回到过去，历史取数须由输入数据或模型支持。独立副本占用额外磁盘，需按保留策略清理。
- 停机执行 scripts/backup.sh，再用 scripts/restore.sh 恢复到空卷，启动后读回 7 条运行记录。早期文件导入、查询、MCP 发布回滚、撤销令牌、重启和跨空间回归通过。

本轮不含容量承诺。压力测试、亿行底表和长时间稳定性统一留在最终专项。
