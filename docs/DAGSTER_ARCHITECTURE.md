# Agent Data Studio｜轻量 DAG 调度与数据资产重构说明（Dagster OSS）

当前版本已完成向 **Dagster OSS 作为唯一生产调度引擎** 的轻量化重构：

```text
React 工作台 / AI Agent
          ↓
Studio Go API ── Studio 元数据（SQLite，正式上线前迁 PostgreSQL）
          ↓ 发布不可变 release、启动运行、查询日志/计划
Dagster OSS ──── Dagster 自有运行元数据（SQLite，正式上线前迁 dagster-postgres）
          ↓ 按已发布任务单节点回调执行
Studio 内部执行接口 → 现有 dlt / dbt → DuckDB / DuckLake
```

## 一键启动（单机 Docker Compose / SQLite 开发态）

```bash
ADS_DAGSTER_INTERNAL_TOKEN=$(openssl rand -hex 24) docker compose up -d --build
```

默认编排链路包含 5 个服务（4 个常驻 + 1 个一次性初始化）：
- `dagster-init`（一次性 `dagster instance migrate`，`restart: "no"`；防止并发冷启动 SQLite Alembic 多头竞态）
- `studio`（对外暴露 `http://127.0.0.1:8080`，可通过 `ADS_PORT` 修改；等待 `dagster-webserver` 健康）
- `dagster-code`（gRPC code location，内网 `:4000`，加载 `dagster/definitions.py`，含 `grpc-health-check`）
- `dagster-webserver`（GraphQL 服务，**仅内网 `:3000`**，含 `/server_info` 健康检查）
- `dagster-daemon`（调度、依赖就绪传感器、队列与重试）

持久化卷：`ads_data`（Studio SQLite 与 DuckLake 数据）、`dagster_home`（Dagster SQLite 运行库）、`dagster_cache`（最近一次生效 release 缓存）。

## 正式上线前迁移 PostgreSQL（段 B）

同一个 PostgreSQL 实例下为 Studio 和 Dagster 分建独立数据库与账号（不共用业务表）：

```bash
DAGSTER_PG_HOST=... DAGSTER_PG_DB=dagster DAGSTER_PG_USER=dagster DAGSTER_PG_PASSWORD=... \
  docker compose -f docker-compose.yml -f docker-compose.pg.yml up -d
```

- Dagster 配置模板见 [dagster/dagster.postgres.yaml](dagster/dagster.postgres.yaml)（使用 `dagster-postgres==0.29.35`）。
- 切换前需停写备份、在副本演练并核对任务 ID、依赖、资产快照读取、最新水位与首个计划点；DuckLake 文件与快照不可当作元数据重建。

## 旧调度器清理状态

- 已移除 `internal/workflow` 及 `github.com/cschleiden/go-workflows` 依赖。
- `internal/api/server.go` 仅启动 `Dagster OSS` 编排协调器（不再启动旧工作流或节点级 ticker，避免双调度）。
- 旧工作流历史记录表保持只读可查；迁移盘点接口为 `GET /api/workspaces/{ws}/dagster/migration-inventory`。

## 关键接口与说明

- 内部鉴权接口（`X-ADS-Internal-Token`）：
  - `GET /internal/dagster/bootstrap`
  - `GET /internal/dagster/live-state`（实时任务启用状态，调度与传感器 fail-closed 复核）
  - `GET /internal/dagster/releases/{releaseId}`
  - `POST /internal/dagster/releases/{releaseId}/probe`
  - `POST /internal/dagster/execute`
- 对外编排接口：
  - `GET /api/workspaces/{ws}/dagster/status`
  - `GET /api/workspaces/{ws}/dagster/releases`
  - `GET /api/workspaces/{ws}/dagster/plan`
  - `GET /api/workspaces/{ws}/dagster/executions`
  - `GET /api/workspaces/{ws}/dagster/runs/{runId}/logs`
  - `POST /api/workspaces/{ws}/dagster/runs/{runId}/retry`
  - `POST /api/workspaces/{ws}/dagster/reconcile`
  - `GET /api/workspaces/{ws}/dagster/migration-inventory`

## 关键可靠性约束（迁移 `0017`–`0020`）

- 内部通信使用必填 `ADS_DAGSTER_INTERNAL_TOKEN`（空值 fail-closed 返回 503）；故障注入与受控等待钩子仅在 `ADS_ENABLE_TEST_FAULTS=1` 时启用（默认关闭）。
- `dagster/factory.py` 中的所有 `@schedule` 均声明 `default_status=DefaultScheduleStatus.STOPPED`（fail-closed），发布后由 Studio 显式调用 `startSchedule` 立即落库 `start_timestamp`，避免 Dagster 1.13 延迟到下一整分钟初始化导致首分钟跳过；对 `/internal/dagster/execute` 仅在 TCP 建连未建立时做短退避重试，以容忍滚动重启而不误重发已受理请求。
- 历史周期运行只写入不可变 `asset_versions` 行而不降级 `assets.current_version_id` / `current_logical_period` / 水位；`applyAssetVersionTx` 在事务内按 `COALESCE(MAX(version), 0) + 1` 分配单调版本号，避免后续正式运行撞号。
- `BuildSchedulePlanView` 严格分离正式 `schedule` 执行记录与手动/补跑记录（`manualExecutions`），过滤单任务时仍加载全部 `same_cycle` 上游记录（无 500 行截断）；`latest_materialization_for_partition` 通过 `before_cursor` 分页检索避免被 51+ 条更新手动事件挤出正式版本；`ResolveLogicalPeriod` 拒绝非零分钟与冲突业务日，`GetBestUpstreamExecution` 无固定上限优先选择正式记录。
- `0019_dagster_strict_p1.sql` 新增 `task_pause_windows` 持久化多段暂停窗口；`PublishRelease` 仅在最终重载成功、loaded ID 一致且无调度启停警告时标记 `synced`，否则诚实落库 `sync_pending` 并提示点击「对账同步」。
- `ExecuteNode` 在入口即记录 `StartedAt`，并在 `manualMode == "use_existing"` 时兼容解析发布时尚未物化（`upstreamAssetId` 为空）的 `same_cycle` 上游资产当前版本。
- `0020_dagster_dispatch_recovery.sql` 为手动请求保存 `release_id/plan_json`，为每组 Run Link 保存 `launch_key/task_ids_json/job_name`，并新增 `dagster_execution_attempts`。`LaunchManualRun` 在派发前持久化不可变分组计划；`ReconcileAll` 先按 `ads/launch_key` 从 Dagster 原始 Run tags 找回已派发 Run，再补链接与响应，绝不把遗留 `launching` 当作可无条件重派。
- 故障注入保持默认关闭：sync 的真实写入等待由 `ADS_DUCKLAKE_ENABLE_FAULT_INJECT=1` 与 `ADS_ENABLE_TEST_FAULTS=1` 双开关控制，在 DuckLake Python 事务写入后、COMMIT 前落 marker；dbt 等待在真实 `dbt` 子进程 NodeStart 事件期间触发。测试故障只注入首次业务尝试，Dagster reexecution 继承 tags 时不会再次挂起。
- 试跑与手动运行共用逻辑周期语义：`RunDAGTrial` 解析并校验周期，`RunContext` 增加 `logicalPeriod/periodStart/periodEnd`，dlt 过滤变量增加 `${period_start}/${period_end}`，dbt `--vars` 传入 `logical_period/period_start/period_end`。
- 发布生效判定统一由 `ReconcileAll` 校验 loaded release、active release、全部 Schedule 存在及启停状态；任一加载/查询/启停错误保持 `sync_pending`。计划视图和原生 Schedule/Sensor 使用同一组历史暂停窗口。

## 验收与证据

运行端到端脚本：

```bash
ADS_DAGSTER_INTERNAL_TOKEN=... E2E_PG_CONTAINER=... python3 scripts/verify_dagster_e2e.py
```

详细两轮空卷回归记录、八场景实测证据、镜像摘要、版本/行数/水位记录与上线前待办见 [docs/CURRENT_HANDOFF.md](docs/CURRENT_HANDOFF.md) 和 [docs/TODO.md](docs/TODO.md)。

### 同周期补触发和资产版本

Schedule 保留当前触发点的首发权。Sensor 仅接管明确因依赖跳过的时点，以及在已完成的后续 Tick 或恢复边界之前确实没有 Tick 的窗口内漏点。检查暂停历史和已存在的执行键，避免把取消或失败的运行自动复活。超过 24 小时的点交给按周期补跑。调度时间按分钟比较。

资产详情分别按完成时间和当前版本 ID 查询成功执行。迟到的历史实例可以更新最近完成信息，不能替换当前正式版本及其生产 Run。查询不依赖最近 30 条日志是否覆盖该版本。
