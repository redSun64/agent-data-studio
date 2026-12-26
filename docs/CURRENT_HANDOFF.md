# Agent Data Studio 当前状态与模型交接

## 换机接手入口 · 2026-12-26 最后更新

**P0/P1 未签收。** 本节覆盖下方旧结论。GitHub origin/main，应用改动截至 8d4d320，本次追加 R05 复现测试。不要直接推默认跟踪的 GitLab。

1. **先修 R05 立即重试 422。** 在已构建镜像的 Linux Docker 主机仓库根运行 `python3 scripts/dagster_review/review_p1_live.py --retry-hours`，使用独立 Compose 项目和 PostgreSQL。脚本重命名源表制造失败，见 Studio 失败后立即恢复源表并重试。首次 08:00 失败，最新一次 08:00 成功但 00:00 失败，Run 7717eaee-8e61-4a8b-8db0-6de1238613f8。Dagster 返回 Cannot reexecute from failure a run that is not failed or canceled。当前 Client.RetryRun 仍直接发起重执行。检查 internal/dagster/client.go 和 internal/api 下 dagster.go、tasks.go、workflows.go。建议有界等候原 Run 终态，禁止盲重发 mutation。补并发、取消、超时及原 Run 已成功测试。不要给验收脚本加固定等待掩盖竞态。
2. **重试验收** 要求 08 和 00 两次均成功，execKey 保持，attempt 加一，新 Run 和唯一输出。08 默认及指定版本金额 300，后到 00 是历史版本，指定版本 700，默认仍 300。最新一轮尚未验证到历史金额。
3. **复测顺序** 按下表尚缺证据和 [原始验收标准](DAGSTER_ACCEPTANCE.md) 执行。先补 R06、R09、R10、N07 和场景 04/06 的真实阻塞与恢复，再补 01/02/R07 浏览器、05 发布并发、07/08 历史输入和影响分析。N05 首次待同步截图缺失仍需解释。修复后同一构建重跑 D1–D8、R01–R11、N01–N07 与八场景，归档镜像 ID、原始事件、账本、查询和截图。03 必须迟到逆序，06 必须全八故障。禁止用局部结果签收。
4. **最后复测边界** 应用镜像 5b111e773bcc，调度镜像 c9c11fc235a2。Go 全量测试通过，03 严格脚本退出 0，06 本次复跑未在交接时确认终态。下表另列前次镜像结果。原始日志、测试库、凭证及镜像未入 Git。继续暂缓 SLA、资源组、字段级血缘与独立治理页。


## 2026-12-26 · 实机复审更新

以本节优先。不能签收全部八项。最终应用镜像 `b95d8e81f44d`、Dagster `c9c11fc235a2`，通过复用本机运行时层、编译新 Go 与嵌入前端、替换调度工厂生成。原始干净构建在依赖下载阶段中止。证据索引见 [复测说明](DAGSTER_ACCEPTANCE.md#补充矩阵的实机命令)。

| 验收范围 | 已验证 | 尚缺证据 |
| --- | --- | --- |
| 01、02、R07 | 两轮串行、一组双并发项目中的首发与自动运行，D1–D8 四轮 | 01 从浏览器空卷建链到四服务重启，02 双工作流复用、删边、移出和刷新，R07 四入口网络请求与实际结果对照 |
| 03、R08、N04 | 原始六个 Tick、迟到 C1、两份快照、SQL 和默认 MCP。另在真实 Dagster 写入 60 个同分区手动物化事件和相邻干扰，自动 B1 正确绑定。Go 预览另测 60 条执行账本 | 两类历史夹具独立构造，未发起 60 次完整人工同步 |
| 04、R06 | 正式 A 失败，B 跳过，暂停 C、修复 A 并重试，B 自动成功，C 跨定时和 Sensor 后按显式请求一次运行，草稿保留 | 浏览器追溯根因。R06 正式缺失、失败、暂停各自叠加手动成功的完整三组实测 |
| 05、N05 | 共享预览/发布校验。真环、原子反转、消费者冲突、并发草稿有自动测试。单发和批发三类同步故障与浏览器状态复测 6/6，首轮批发启停故障截图未捕获待同步 | 单发与批发各六组完整图及 revision、双窗口实测；N05 首次失败时序原因未确认 |
| 06、R10 | 八项故障、浏览器、Dagster GraphQL、尝试链、版本和水位 | R10 取消、已失败、普通重试中的分别重启和显式恢复 |
| 07、R05、N03、N06 | 同选 A/B 去重，R01–04 两轮；合法小时 08 和 00 预览提交及真实输入输出；三类非法周期和混选重复请求均拒绝 | 两个小时分别重试、缺历史与显式输入完整链路 |
| 08、N02 | 浏览器字段、血缘、日志、模型和实例跳转；固定 MCP 4/1200 与当前 SQL 5/1800、同游标重读不重复、真实空批版本及水位不动；500 条干扰后全量与过滤查询一致 | 历史版本与迟到实例同页联查、轻量影响分析完整浏览器走查 |
| R09、N07 | 24 小时边界与暂停区间测试，补偿只接管已越过的漏点 | 四档真实停机、重复重启、跨窗两段暂停、UI missed 与补跑 |
| R11、N01 | 上海跨日 T-1 和当天两条链，4 个真实 Tick、Run、版本与数据。4 个全新项目首发成功 | N01 未单独归档每卷迁移明细 |

## 2026-12-26 · 调度竞态与复测入口

以本节为准。GitHub 基线 `4cb2574` 仅追加报告。原先的场景 06 校验器能接受被清空的发布证据，旧通过记录不足以签收。新实现只允许 Sensor 接管 Schedule 明确因上游未就绪而跳过的时点。手动启动持久化失败向上传递，保留幂等恢复路径。

- 场景 03 使用隔离 Compose 和受控调度时钟，真实 PG、DuckLake、dbt、MCP。两槽位，六个自动 Run 与 Tick 对齐，C1 晚于 C2 提交，快照分别 2/300、4/1200，默认读取 4/1200。另测上游迟到后 Sensor 自动补跑成功。
- 场景 06 八项实测。两次发布故障保留浏览器文本与截图，待同步时区分目标与已加载版本。第二轮在相同业务源码的缓存构建上补采发布窗口及独立 GraphQL 记录，11 个 Dagster Run 与账本相符。该轮从运行中 Webserver 旁路抓取，最新脚本已把相同查询放到拆环境前等待引擎终态。验收统计业务版本，未直接读取底层物理事务日志。
- Linux Go 测试、vet、手动请求锁及部分启动恢复 race、14 项 Python 测试通过。D1–D8、R01–R04 在先行调度补丁镜像通过，后续 Go 和页面变动后未全量重跑。详见 [并发复测](DAGSTER_ACCEPTANCE.md#并发复测)。仍不能据此签收全部八个业务场景。

## 2026-12-25 收尾轮 · P0/P1 修复与最终构建回归

**本轮不能宣布八项全部通过。** 代码修复、P0-01、P0-02、试跑、D1–D8、R01–R04、daily 和端到端基础链路已在同一最终构建上实测；严格场景 03 按用户要求不再等待两小时自然时钟窗口，本轮未重新签收，N01 cold_start 与 R05–R11/N02–N07 的全量实机矩阵也未全部重跑。历史证据不能替代本轮结果。

- **构建**：最终镜像由本轮提交重新构建，构建提交 SHA 见 Git 提交记录与最终交付说明。
- **P0-01（已通过）**：`scripts/dagster_review/dispatch.py` 在 Dagster 已持久化 Run、Studio 尚未保存链接时重启 Studio；对账后同键两次重放均返回原 Run，无重复派发、无重复执行账本。实现见 `dagster_manual_requests.plan_json/release_id`、`dagster_run_links.launch_key/task_ids_json/job_name`、`dagster_execution_attempts`（迁移 `0020_dagster_dispatch_recovery.sql`），以及 `LaunchManualRun`/`ReconcileAll` 的按分组恢复。
- **P0-02（八个故障已通过）**：`scripts/dagster_review/faults.py` 使用真实 Dagster Run、真实 dlt/dbt/DuckLake 执行和受控中断完成 candidate、final、sync、model、dispatch、drop、same、conflict；`check_06.py` 通过。原始证据包含真实 Run ID、attempt 链、正式版本、DuckLake 数据与水位、`dbt` 子进程、`ducklake_runner.py` 写入进程、final 页面 pending 状态、final 恢复后的真实 Schedule Tick。
- **P1-01/02（已通过）**：FlowPage 试跑接入共享 `PeriodPicker` 并传 `logicalPeriod`；后端将周期传入试跑执行、RunContext、dlt 过滤和 dbt vars。`trial.py` 同一天 08:00/09:00 两个真实源窗口分别得到 2 行/1 行，隔离版本不同，正式资产与同步水位未变。
- **P1-03（代码已修复并单测）**：`ReconcileAll` 只有在 loaded release、active release、全部 Schedule 存在且启停状态复核一致时才标记 active；缺失、查询失败、启停失败均保留 `sync_pending`。新增 `TestP1ScheduleReconcileMissingAndStartFailure`。
- **P1-04/P1-05（代码与单测）**：Schedule 与 Sensor 共用暂停窗口规则；两次独立暂停窗口持久化；`dagster_execution_attempts` 区分业务执行与真实 Run 尝试，重试复用已提交结果时仍记录新 Run 尝试。新增 `TestP1TwoPauseWindowsAndAttemptChain`。
- **最终构建回归**：
  - `go test ./... -count=1`、`go vet ./...` 通过（Linux Go 1.25 + CGO/DuckDB）。
  - `pnpm build`（tsc + vite）通过；`node --test tests/tool-sql.test.mjs` 4/4。
  - D1–D8 两轮独立空卷均 `FAILED: []`；R01–R04 两轮独立空卷均 `FAILED: []`。
  - `daily.py` 日任务 T-1 与 T+0 自动调度及下游绑定通过。
  - `cold_start.py --serial 2 --pairs 1`：2 个串行 + 1 组并行共 4/4 独立空卷 `exit=0 PASS`，D1–D8 与首次发布均通过。
  - `verify_dagster_e2e.py` 最终持久栈 `SUMMARY: failures=0`。
  - 真实浏览器（Chrome headless + Playwright）打开工作流、试跑对话框、数据目录、调度页；选择 13:00 逻辑周期发起隔离试跑返回 HTTP 200，两个节点均成功；资产页显示当前 4/1200 与来源/版本/上游；无页面异常。
  - 真实 MCP：创建 `orders_report_tool` + `closeout-mcp` 端点并发布 `v1.1.0`，`tools/list` 与 `tools/call` 实际返回当前 `4/1200`；另建 `closeout-mcp-fixed` 与旧快照 `v1.2.0`，回滚后实际 MCP 仍返回旧值 `777/777`，同时 Studio 当前 SQL 为 `4/1200`。
- **本轮未完成/未复跑**：严格场景 03 双周期（受控时钟脚本未纳入仓库，用户明确不做两小时自然等待）；R05–R11 与 N02–N07 的完整实机矩阵；场景 01/02/04/05/07/08 的完整浏览器逐项签收。上述项目保持待办，不得用历史通过记录或局部接口结果替代。

## 当前基线

- 从 GitHub 的 main 检出本次交接提交或后续版本，按 [TODO](TODO.md) 顶部顺序继续。
- Studio Go 保存工作空间、任务、发布和资产版本。Dagster OSS 负责生产调度与执行。开发用 SQLite；正式 PostgreSQL 元数据迁移另做。
- 工作台已支持文件导入、数据源、生产同步向导、数据目录、SQL 编辑器、数据建模、工作流、MCP 发布、DAG、运行实例、补跑、YAML 与人工审核。连接用途区分只读直连与入仓同步。同步向导可以选用已有连接，也可以在第一步创建连接并自动选中。
- DuckLake 已默认对默认与新建工作空间启用，可在「工作空间设置」页面直接查看 Catalog 状态、切换开关或执行恢复。试点用独立 SQLite catalog 和本地 Parquet，验证了原始表和模型分别发布、历史快照、发布中断恢复、位点对账、MCP 发布与回滚。现有 Parquet 资产继续按既有引用读取。详见[接入与试点记录](DUCKLAKE_INTEGRATION.md)。
- 镜像已移除历史未使用的 MCP Toolbox 二进制及 `ADS_TOOLBOX_BIN`，直连查询/直连工具统一由 Go 原生驱动执行；`internal/api/sync.go` 与 `dlt_runner.py` 已放宽外部源 Schema/表名允许连字符 `-` 与 `$`（如 MySQL 数据库 `app-orders-db`），仍通过方言引用符安全转义。
- 数据源支持 PostgreSQL、MySQL/MariaDB、SQL Server，另提供 OceanBase 的 MySQL 模式及 Kingbase 的 PostgreSQL 兼容路径。VM 实测 PostgreSQL、MariaDB、SQL Server，含绑定查询、工具、DuckLake 入仓及同水位重放。OceanBase、Kingbase 仅通过协议夹具验证。详见[数据源能力和验收边界](MULTIDATASOURCE.md)。
- CDC 生产管道已接通：MySQL/MariaDB Binlog 与 PostgreSQL 逻辑复制采集 → 通用变更事件 → 每流持久化 WAL → 折叠发布 DuckLake（upsert/delete 墓碑、原子发布账本、资产版本与位点确认）→ SQL/MCP/dbt 按快照读取。控制面提供 `cdc-jobs` API，数据集成页提供离线同步（dlt 批量）与实时同步（CDC）两类任务。详见[CDC 生产接入](CDC_PRODUCTION.md)。
- Oracle、达梦、Redis、HTTP 仍是待接入项。DuckLake 与 S3 的发布验证、长时间稳定性和容量数据仍待完善。CDC 生产管道首批已接通 MySQL/MariaDB 与 PostgreSQL，但跨事务微批、在线 DDL 演化、死信与多实例 leader 仍待补齐。

## 新电脑启动

安装 Docker Compose v2，在仓库根目录生成本机独立的 ADS_DAGSTER_INTERNAL_TOKEN，按 [Dagster 架构与启动](DAGSTER_ARCHITECTURE.md) 构建并启动。默认访问 http://127.0.0.1:8080 。不要将凭据提交进 Git。
Git 只交接源码、迁移、复现脚本与待办。旧机数据库、Docker 卷、密钥、连接配置和原始测试日志不随仓库迁移。若要恢复旧工作空间，请单独备份并安全迁移数据卷及对应密钥。
## 开发与交付

1. 先读仓库 README、[TODO](TODO.md) 与相关模块文档。前端使用现有 shadcn/ui 组件与字体，生产路径以真实 API 返回为准。
2. Windows 维护源码，优先通过 Linux VM 构建含 DuckDB 的 Go 服务。完整镜像包含前端、Python 运行时和扩展。使用独立 Docker 容器、网络和数据卷做开发验证。
3. 开发阶段直接合入 `main`，保留可核对的提交。每次改动做相关快速测试与一个真实小样本。交付汇报提交 SHA、启动方式、已验证和待验证事项。性能压测集中到最后。
4. 仅在明确要求时更新共享预览环境。保留原数据卷，测试使用专用项目与独立空卷。

## 接手提示词

> 先处理 [TODO](TODO.md) 顶部的两项 P0，再处理 P1。详见 [八项验收](DAGSTER_ACCEPTANCE.md)。原有历史记录里的全绿结论已被本次复审修正。

## 2026-12-25 复审 · 场景 03 通过，06 未通过

**尚未整体签收。** 当前交接已纳入 0009–0019 迁移与 Dagster 代码。原 TestCloseout、Go 全量、go vet、前端类型检查与 SQL 4 项通过。R07 小时试跑、R10 重启恢复仍有实际失败。其余未验证边界见 TODO。

- **最近复测镜像摘要**（历史参考，换机请重新构建）：
  - `ads-studio:local`：`sha256:9f953ea7348bc1f11d52dbbccb7d84a50fd39e935ab7de3218b2dd32026c8f82`
  - `ads-dagster:local`：`sha256:aa5d1ab49dda8db3d88de00cf63ba78a4b521022202d30964977e257bb4fbaab`
  - `postgres:18-alpine`：`sha256:10a5c69a83035ab5239f5620d708520e8b28f5aa1f2b20143e6024532edadfb5`
- **本轮 P0 / P1 Strict 新增修复**：
  - **P0 / N01**：`docker-compose.yml` 新增一次性 `dagster-init`（`dagster instance migrate`，`restart: "no"`）+ gRPC/HTTP healthcheck + `service_completed_successfully` 启动顺序，彻底消除冷启动 Alembic 多头竞态。
  - **迁移 `0019_dagster_strict_p1.sql`**：新增 `task_pause_windows` 表持久化多段暂停窗口，`live-state` 下发 `pauseWindows`。
  - **N02–N07**：无截断 `ListDagsterExecutionsForTasks` / `GetBestUpstreamExecution`、`ResolveLogicalPeriod` 拒非零分钟与冲突 `bizDate` 且 `:55` 显示实际 `08:55`、`PublishRelease` 诚实返回 `sync_pending` 并新增「对账同步」按钮、`LaunchManualRun` 全组预校验无半批、`trial` 校验小时分区、UI 24h 外日期自动扩窗并显示「需注意 已超窗」与「补跑」按钮。
  - **实测抓出并修复的 3 个真缺陷**：`ExecuteNode` 入口记录 `StartedAt`（`ReleaseTestHold` 对齐 `RFC3339`）；`manualMode == "use_existing"` 兜底解析发布时尚未物化的 `same_cycle` 上游资产；`dagster/factory.py` 仅对 TCP 建连未建立做短退避重试以容忍滚动重启。
- **同一组镜像的复核结果**（证据已在原机复核；原始附件不随仓库提交）：
  - **单测与构建**：前端 `pnpm build`（6.65s）+ `tool-sql.test.mjs`（4/4）；VM Go 全量 `go vet ./... && go test -count=1 ./internal/store ./internal/dagster ./internal/scheduler ./internal/api`（含 `closeout_test.go`）全部通过（`store 0.820s`、`dagster 2.993s`、`scheduler 3.802s`、`api 8.973s`）。
  - **N01 `cold_start.py`**：5 轮串行 + 3 组并行共 **11/11 独立空卷全部 `exit=0 PASS`**（`cold_out/summary.txt`，88/88 项 D1–D8 全过）。
  - **两轮 `review_p1_live.py` + 两轮 `daily.py`**：`final_out/{review_p1_live,daily}-{1,2}.log` 全部 `FAILED: []` / `PASS daily T-1 and T+0 UTC automatic with downstream`（另有改动前 `task917/` 6/6 全过）。
  - **N03 / N06 / N07 部分接口实测**：`n03_n06_n07.json` 全过（`badMin=422`, `badBizDate=422`, `mixedPreview=422`, `mixedRun=422`, `execsAfter=0`, `trialBad=422`, `2` 段独立 `pauseWindows`, `2026-12-23` 查出 `25` 条 `missed`）。
  - **严格场景 `03`（`check_03.py` exit 0）**：`s03/executions.csv` + `s03/ev03/`。隔离覆盖环境 `ads-s03`（生产镜像未改）通过 `run_with_clock.py` 推进 Dagster 时钟（Studio/DuckLake 全程真实 UTC），一次性发布 `rel-1798200463395551947-18` 后由 3 条真实 `ScheduleDefinition` 产出 6 个 `SUCCESS` tick：H1 `A1=d36c88ea`→`B1=9e44d225`→`C1=2fdc5d35`（`boundAt=12:08:11.633Z` 写锁前挂起，`releasedAt=12:08:43Z`，`committed=12:08:48Z`，仍读 B1=`2/300`）；H2 `A2=e8d4fd1c`→`B2=0015e37a`→`C2=88ad7489`（`committed=12:08:41Z`，`4/1200`）；`SQL_CURRENT=4/1200`、`MCP_DEFAULT=4/1200`、正式指针=`C2` (`ver-1798200521191591457-39`)。
  - **06 未通过**。原 check_06.py 仅验证台账格式和局部一致性。实际命中已派发未确认后，Run a9b949f4-749d-4238-a9f4-173c6c3bc134 成功，重启并对账后两次同键重发仍 422。原 drop 测试没有真实 Run，dbt_executing 钩子位于构建完成后。
  - **1280×900 浏览器验收**：`final_step_18.png` 确认 `2026-12-23` 自动扩窗显示 25 条「需注意 已超窗」+「补跑」，实点补跑生成 `10fe38b9-9bc0-487a-a477-22f4db4b3c00`（`201`）并保留正式行挂载「手动记录 1」，零报错零溢出；「对账同步」按钮按 `loadedReleaseId !== activeReleaseId` 条件渲染。
- **保留未完成边界**：段 B 正式上线前 PostgreSQL 元数据切换演练、多输出 `multi_asset` 实库样本、SQL Server 实库过滤复测与 P2 扩展能力（SLA/资源组/字段级血缘/多日范围补数）。

## 历史记录｜轻量化 DAG 重构（上一轮 P1 收尾）

> 以下为较早阶段的测试记录，仅用于追溯。最新验收以本文顶部及 TODO 为准。

- **本轮构建镜像摘要（Linux VM）**：
  - `ads-studio:local`：`sha256:072e60ec36cf982c91664157470659adb178d739d4c19894e18959d930066fda`
  - `ads-dagster:local`：`sha256:9b36e22d33df8c0640777270a9bb0d4a824dbcc1b7b6f65b46cdc3e9ddaf075f`
  - `postgres:18-alpine`：`sha256:10a5c69a83035ab5239f5620d708520e8b28f5aa1f2b20143e6024532edadfb5`
- **五项 P1 必修修复清单**：
  1. **① 小时选择与统一运行弹窗（R05）**：新增共享 `web/src/components/period-picker.tsx`（接入 `FlowPage.tsx` 与 `task-instances-panel.tsx`），小时任务默认最近应跑窗口（日期 + 小时下拉 + 时区徽标），日任务按 `bizDateOffsetDays` 且不重复减一天；后端新增 `ResolveLogicalPeriod` 与 `Orchestrator.PreviewManualRun`，对仅传日期不传小时的小时任务显式返回 `422 logical_period_required`（禁止静默折叠到 `00:00`）。
  2. **② 正式计划与手动记录分离（R02 / R06）**：`BuildSchedulePlanView` 严格分离 `schedExecByTaskPeriod`（仅 `triggerKind == "schedule"`）与 `manualExecsByTaskPeriod`；正式槽位状态及上游阻塞推导**只读取正式 `schedule` 记录**；手动/补跑记录独立挂在 `manualExecutions` / `manualCount` 下并在 `DagsterPlanCard` 提供可展开「手动记录 N」子面板（同步加宽日志弹窗至 `sm:max-w-4xl`）。
  3. **③ 清除 `tasks.go` 旧路径分流（R07 / 05 / 06）**：`s.dg.Enabled()` 时，`handleTaskPublishPreview` 路由至 `s.dg.PreviewPublish`、`handleRunPreviewTasks` 路由至 `s.dg.PreviewManualRun`、`handleRetryTaskInstance` 路由至 Dagster `RetryRun`（旧表历史实例返回 `409 legacy_instance_readonly`，不再回落 `s.sched`）。
  4. **④ 正式上游精确定位突破 `limit=50`（R08）**：`dagster/factory.py` 的 `latest_materialization_for_partition` 改为 `before_cursor` 分页扫描（默认页大小 100），直到命中目标或耗尽，避免被 51+ 条更新的手动物化事件挤出。实测 60 条更新手动事件（`page_size=20`）仍精确找到正式 `ver-formal-V`，邻近分区不串、仅手动分区对 `schedule` 返回 `None`。
  5. **⑤ 追赶/暂停跳过/取消不复活/并发锁（R09 / R10）**：`/internal/dagster/live-state` 下发 `pausedAt`/`resumedAt`，`_dep_ready_sensor` 与 `BuildSchedulePlanView` 均跳过 `[pausedAt, resumedAt)` 暂停窗口且不自动复活 `FAILURE`/`CANCELED` Run；超 24 小时未跑窗口标记 `missed`；`ExecuteNode` 在工作空间写锁内二次复核 `exec_key` 防止 Schedule+Sensor 并发双写；`ReconcileAll` 对账在途遗留 `running` 行并收敛终态；`Client.ReloadRepositoryLocation` 对冷启动瞬态 `UNAVAILABLE` 增加 5 次重试。
- **构建与单测验证**：
  - `web`：`tsc -b && vite build`（5.88s）与 `tests/tool-sql.test.mjs`（4/4）通过。
  - Go（Linux VM `golang:1.25-bookworm`）：`go vet ./... && go test ./internal/store ./internal/dagster ./internal/scheduler ./internal/api -count=1` 全部通过（含新增 `TestR05ResolveLogicalPeriodAndDateOnlyRejected`、`TestR02AndR06FormalPlanSeparatedFromManual`、`TestR09MissedOverdueAndPausedWindow`、`TestR07PreviewPublishMatchesSameCycleOrder`）。
  - Python R08 分页测试（`ads-dagster:local`）：`PASS R08`。
- **四轮连续独立空卷回归（`ALL_4_ROUNDS_PASSED`，退出码 0）**：
  - `d-1.log`（`adsreviewfe7ffb3e07`）：D1–D8 **8/8 PASS，`FAILED: []`**（D6 `c8a0982f-b413-4025-a709-dbfcc8c70b09`）。
  - `r-1.log`（`adsreview5ebfb2ef19`）：R01–R04 **4/4 PASS，`FAILED: []`**（R02 `status='waiting_time'`, `manualCount=1`；R03 自动 `[5, 1800]` 旧快照 `[4, 1200]`；R04 暂停旁路零自动 Run）。
  - `d-2.log`（`adsreview2fe50bf707`）：D1–D8 **8/8 PASS，`FAILED: []`**（D6 `a427fc0e-fb58-435e-972a-439ee8297fd8`）。
  - `r-2.log`（`adsreviewae4862d1ea`）：R01–R04 **4/4 PASS，`FAILED: []`**（R02 `status='waiting_time'`, `manualCount=1`, manual `73465b49-...`；R03 自动 `fbe3a6b5-...`→`61553e70-...`→`10995ed7-...` `[5, 1800]`；R04 暂停旁路 `[]`）。
- **R05–R11 与八项场景严格验收记录（`ads-p1-e2e`，已清理）**：
  - **R05（通过）**：`preview=422 run=422`（`logical_period_required`）；Go 单测覆盖 `Asia/Shanghai` `08:10→07:00`、`08:16→08:00`、`00:10→前日23:00` 与日任务 T-1 不多减一天。
  - **R06（通过）**：`s04_task_a` 正式失败后 `s04_task_b` 计划保持 `waiting_upstream`；Go 单测证实手动 `A` 成功不解锁正式 `B`。
  - **R07（通过）**：`GET /task-publish-preview`、`GET /tasks/run-preview`、`POST /instances/{dagsterRunId}/retry` 全部走 Dagster OSS 统一路径。
  - **R08（通过）**：60 条更新手动事件（`page_size=20`）仍命中正式 `ver-formal-V`。
  - **R09（通过·单测+计划视图）**：超 24h 未跑槽位标 `missed`，`[pausedAt, resumedAt)` 窗口标 `paused` 并跳过自动补发。
  - **R10（通过）**：真实 Dagster `terminateRun` 取消 `c830b901-18e7-44bf-8fa7-9a4ac9fd144d` 后经 `reconcile` 仍保持 `CANCELED` 不复活；写锁内 `exec_key` 二次检查防止并发双写。
  - **R11（通过）**：日任务 `T-1`（`2026-12-24`，`fcd71dce-0dab-41f3-968a-14d3eb9311e9`）与偏移 `0`（`2026-12-25`，`64002ee5-6b9c-43b8-b28b-84b7f7ef0040`）实际执行均 `SUCCESS`。
  - **场景 04 真实故障阻塞恢复（通过）**：重命名 PG 表制造真实 `dlt` 同步失败（`0e869d7e-2b14-417e-a865-f7d7cc5e57b8`）→ `B`/`C` 零写入且 `B` 计划 `waiting_upstream` → 暂停 `C` 并保存草稿 `45 * * * *` → 恢复 PG 后经统一 `/instances/{runId}/retry` 重试 `A`（`ccb24d8c-8476-44fd-9f5a-841158d1e8da`）→ **`B` 经真实 Sensor 自动恢复**（`3448fd1a-bca7-4180-9624-3e5f3ce03c63`）→ 暂停的 `C` 跨多轮 Sensor 仍 `0` 次执行 → 恢复 `C` 后草稿保留且显式运行（`7e19cbcb-d3ea-416d-9079-6c86c4512a61`）产出 **`2/300`**。
  - **场景 05（通过）**：发布预览、合法原子反转 `A→B`→`B→A`、删除最后一条边 `[]`、过期/真环/未选消费者/并发草稿 `409` 全通过。
  - **场景 06（大部分通过，`final reload failure` 待实机注入）**：候选失败保活、真实在途重启（`seenMidFlight=STARTING` → `docker restart ads-p1-e2e-studio-1` → `73847199-d701-40f7-81f2-47fdabf1c364` `SUCCESS`、零重复账本）、丢响应复用、同键并发/异参 `409` 均通过；`final reload failure`（`sync_pending` 分支）未做实机断连注入。
  - **场景 07（通过）**：同选 `A`、`B`（`with_upstream`）仅 1 个 Run（`280da045-5d74-4a3e-aa3b-a204940672ca`）且 `A` 执行 `1` 次；同分区手动 `4/1200`→新增 `600`→自动 `5/1800`（见 `r-1`/`r-2`）；试跑隔离与缺失历史警告通过。
  - **场景 08（通过）**：正式表 `5/1800` 时默认 SQL 读 `5/1800`、真实 MCP `/mcp/default/p1-mcp`（`v1.1.0`）仍读固定版本 **`2/300`**、空增量批次 `SUCCESS`。
  - **Scenario 03 严格双小时自然窗口 `check_03.py`（待补签 / 部分通过）**：当前已完成真实单周期自动链 A→B→C（`R03`）、手动双周期快照隔离（`verify_dagster_e2e.py`）与迟到历史不降级（`D1`）；但严格连续两整小时（`H1:00/15/30` 与 `H2:00/15/30`）且 `C1` 真实持锁迟到至 `C2` 之后的 8 行 `check_03.py` 台账受单轮实时时长限制未跑完（拒绝伪造时间戳或用手动 `/run` 替代），留待 2 小时自然窗口或独立受控时钟 Daemon 实跑签收。
- **浏览器 1280×900 交互实操验收（`http://127.0.0.1:8080`，临时环境已清理）**：
  - `调度管理`：`s04_task_c`（`2026-12-25-09:00`）正式行保持 `成功 #1`（`73dce935-d25`），点击展开 **`手动记录 2`** 清晰列出 `da2f13b5` 与 `7e19cbcb`；加宽日志弹窗（`896px`）标题单行显示且零 ANSI 转义字符。
  - `PeriodPicker`：点击 `s04_task_a`「手动触发」正确显示日期+小时下拉（`00:00`–`23:00`）、`UTC` 徽标与 `逻辑周期：2026-12-25-09:00（默认最近应跑窗口，不折叠到 00:00）`及一致的执行范围预览。
  - `数据目录`：`main.s04_rpt_c` 的 `AssetProvenanceBar` 与数据预览（`order_cnt = 5`、`total_amount = 1800`）无溢出无乱码。宿主验证截图：`final_step_14.png`（原机历史截图）。
- **上线前待办（段 B，未执行实库切换）**：
  - 同一 PostgreSQL 实例分建 Studio 与 Dagster 独立数据库与账号，挂载 `docker-compose.pg.yml` + `dagster/dagster.postgres.yaml` 完成副本演练、历史数据搬迁/归档、凭据解密密钥管理与跨进程恢复压测。
  - 多输出 `multi_asset` 实库样本与 SQL Server 实库过滤复测（当前无可用 SQL Server 实例）。

## 工作流与同步改造历史记录（基于 4933d94）

- **本轮 P1 Final 已完整交付并验证**：
  - **迁移顺序**：`0009_dag_and_sync_filter.sql` → `0010_p0_hardening.sql` → `0011_dag_regressions.sql` → `0012_node_scheduler.sql` → `0013_p1_fullstack.sql` → `0014_p1_unified.sql` → **`0015_p1_final.sql`**（`task_instances.is_shadow`、`batch_publish_receipts` 幂等回执表、`idx_task_instances_task_shadow`）。
  - **新增 U1–U7 回归（[unified_review_test.go](../internal/api/unified_review_test.go)）连续两轮全部通过**：
    - `U1 · removeLastEdge`：`TaskDraftConfig.Dependencies` 去掉 `omitempty`，显式 `[]` 在草稿与发布后持久化；发布前线上旧边不变，发布后四处为空。
    - `U2 · changeCron`：发布时明确生效边界，撤销/重排被替代的未启动实例并重绑下游依赖；整点改半点后仅派发 03:30/04:30，重启不复活旧计划。
    - `U3 · historicalManual`：按业务日、时区、偏移解析历史计划点；存在历史实例时绑定其 ID/版本，缺失时保留空绑定并给出明确等待原因。
    - `U4 · shadowReplay`：影子实例 `is_shadow=1` 永久隔离，切换、重启、重试、回滚均不执行；首个正式计划点正常执行一次。
    - `U5 · legacyOverlap`：旧工作流、旧模型 Cron 与节点调度按计划点确定唯一生产触发方；双调度器并发总写入一次，无关独立任务继续运行。
    - `U6 · cutoverTime`：比较实际计划时刻、时区、依赖、业务日窗口与暂停/发布状态；未解决差异拒绝切流，修正后可切且旧计划不重放。
    - `U7 · weekday`：跨完整星期及月界比较计划覆盖；周末缺口给出具体日期与原因；合法错时仍可用。
  - **F1–F7 修正后连续两轮通过**：`p1_boundary_test.go` 的 `offset` 观察范围按交接要求改为核对 `03:15`、`03:30` 共用 `03:00` 上游实例 ID、无幻影半点上游实例，并保留 `04:00` 未来预生成断言；`TestF2OffsetAndSharedConsumers` 通过。
  - **其余测试与构建**：`TestReview*`（R1–R3）、`TestReviewP1`（N1–N6）、`TestT37T38UnifiedTaskOrchestration`、`TestT39RunPreviewAndBatchRun`、scheduler `TestU2–U7` 单测、`go test ./... -count=1`、`go vet ./...`、前端 `pnpm build` + `tests/tool-sql.test.mjs`（4/4）全部通过。
  - **统一任务编排、发布与运行（T37–T41 后端+前端）**：
    - `WorkflowStep.TaskID` 稳定持久化；新建草稿工作流（已绑定 `taskId`）自动登记 `cutover.mode=node`，旧已发布工作流保持兼容模式；`FlowPage` 对未发布草稿及 `shadow/node` 流程展示统一节点视图。
    - 新增 API：`GET /cutovers`、`GET /task-publish-preview`、`POST /tasks/batch-publish`（整组预检、修订冲突 409、失败零部分发布回滚快照、幂等回执）、`GET /tasks/run-preview`、`POST /tasks/batch-run`（共享祖先去重、幂等）、`POST /tasks/trial`（SQLite 快照 `VACUUM INTO` + 隔离 DuckLake 目录）。
    - 发布预览按 `firstPlannedAt` 计算生效时刻；未发布任务基线显示“首次发布（未上线）”，不再出现“依赖 1→1”。
    - `FlowPage` 节点模式由共享任务草稿依赖生成边，画布连线/删边直接写任务草稿依赖（含环检测、跨流程显示/定位/移除说明与影响说明）；布局与移出分组无调度副作用；批量发布仅发布勾选修订；隔离试跑不污染正式资产/水位。
    - 四入口统一：`SyncPanel` 列表直接暴露“调度”按钮；`DataStudioPage` 未物化模型也可打开独立调度；模型下线与 SQL/字段/测试变更接入 `ImpactDialog`（T09，复用血缘/模型/工作流/MCP 工具匹配，字段级影响标为可能并提示不完整）；`OpsPage` / `TaskInstancesPanel` 提供手动运行预览、幂等键、影子记录徽章、双向实例 DAG（含截断继续加载）与切流弹窗。
    - 切流审计：`workflow_cutovers` 持久化 `in_flight_json` 与 `kept_shared_json`；回滚仅暂停本工作流独享节点，保留被其他启用任务消费的共享上游。
  - **T36 真实自动错时双周期端到端联调（最终轮）**：三个任务由生产模式 UI 发布（`orders_hourly` r1、`model_cnt_15` r1、`model_amt_30` r1），使用真实 `postgres:18-alpine` → `dlt` → DuckLake → 两个真实 `dbt-duckdb` 模型；采用受控调度时钟调用生产 `PlanWorkspace` / `DispatchOnce`（未使用手动触发、未直接插入成功记录、未用模拟执行器）：
    - 任务：`orders_hourly`（`task-1798171413003501739-10`，`0 * * * *` UTC，首周期 `06:00Z`）；`model_cnt_15`（`task-1798171568054163769-1`，`15 * * * *` UTC，首周期 `06:15Z`，依赖 `default.raw_orders`）；`model_amt_30`（`task-1798171618078204414-49`，`30 * * * *` UTC，首周期 `06:30Z`，依赖 `default.raw_orders`）。
    - Cycle 1 sync@`06:00Z`：`inst=tinst-1798171463626321901-13` → **V1** `ver-1798171753206364825-13`（`batch-1798171750182728598-11`，dlt rows=2）。
    - Cycle 1 cnt@`06:15Z`：`inst=tinst-1798171574746592569-5`，绑定 **V1** → `cnt=2`（outVer `ver-1798171759170775246-20`）。
    - Cycle 1 amt@`06:30Z` 暂停：`inst=tinst-1798171625841636519-53`，`waiting_upstream`（原因：任务已暂停）。
    - Cycle 2 sync@`07:00Z`（PG 增量 `[3:400, 4:500]`）：`inst=tinst-1798171463626914453-14` → **V2** `ver-1798171788905249910-4`（`batch-1798171786525315958-2`）。
    - 恢复后延迟 amt@`06:30Z`（未重新发布）：`inst=tinst-1798171625841636519-53` **仍绑定 V1** → outVer `ver-1798171793677139365-9`，`total_amount=300`。
    - Cycle 2 cnt@`07:15Z`：`inst=tinst-1798171574749017104-7` 绑定 **V2** → outVer `ver-1798171799753641867-13`，`cnt=4`。
    - Cycle 2 amt@`07:30Z`：`inst=tinst-1798171625843783704-55` 绑定 **V2** → outVer `ver-1798171804864934587-17`，`total_amount=1200`。
    - `SYNC_BATCHES_TOTAL=2`，零幻影 `:15/:30` 上游实例，`ALL_T36_REAL_AUTO_CYCLE_PASSED`。
  - **T37/T38 统一编排浏览器实测**：`wf_jia` 节点模式画布 A→B→C；在 UI 中为 `task_u_c` 增加 `task_u_d` 依赖并保存草稿后，`wf_jia` 与 `wf_yi` 均显示共享依赖 2 条（`task_u_d` 标为“跨流程/组外”，`wf_yi` 可定位跳转至 `u_refund_d`）；批量发布仅勾选 `task_u_c` 后线上变为 r2、依赖 2 条，`task_u_d` 草稿保留（线上仍 r1、`0 9 * * *`）。过期发布冲突（T38/T41）：在 `task_u_d` 发布预览打开期间由另一标签页保存草稿推进修订，原窗口点击确认收到 HTTP 409「任务「task_u_d」修订已变化（期望 4，当前 5），请刷新后重试」，弹窗保持打开且已填内容保留。
  - **T40 切流/影子/回滚实测（浏览器 + API）**：`wf_cutover_demo` 初始 legacy（已映射 2 节点、可切流）→ 影子对比 → 切流至节点级 → 回滚旧工作流，徽标依次切换；回滚后 `workflow_cutovers` 记录 `mode=legacy`、`keptShared=["task_c_a"]`、`inFlight=[]`，独享 `task_c_b` 暂停、共享上游 `task_c_a` 与外部消费者 `task_c_consumer` 保持启用。`wf_legacy_orders` 因频次不一致与未发布/暂停/缺依赖的 `m_unmapped_legacy` 被阻断，切流按钮禁用。回滚后修改 `task_c_a` 整点 `0 8 * * *` → 半点 `30 8 * * *` 并发布：`publishedRevision=2`，旧 `08:00Z` 未启动实例被取消（`canceled`），新 `08:30Z` 实例生成（`waiting_time`）。
  - **T09 影响分析实测**：模型 `m_orders_count` 的 `GET /impact` 返回 `asset m_orders_count(1)`、`model m_orders_report(2)`、`workflow wf_legacy_orders(1)`、`tool orders_impact_tool(2)`，`complete=true`；浏览器下线/删除模型弹窗与 SQL 变更影响弹窗均展示下游并可取消，取消后原定义不变。
  - **生产模式浏览器最终验收（`http://127.0.0.1:8080`，1280×900）**：16/16 步通过——T36 六个周期实例全部 success 且 `model_amt_30@06:30` DAG 显示上游 `orders_hourly@06:00` 绑定 `ver-1798171753206364825-13`；T09 两个影响弹窗；T37/T38 统一编排、共享依赖与批量发布/过期冲突；T40 影子/节点/回滚与阻断；`SyncPanel` 行内直接「调度」按钮且无横向溢出，任务配置弹窗字段与底部按钮在 900 视口内可见。原机截图未随仓库迁移。
  - **验收中修复的 UI 细节（已复验）**：FlowPage 画布布局改为 `fitView` 在拓扑/布局变化时重适配并将节点横向间距从 296 调为 260，1280×900 复测 `task_u_a`（`x=494..629`）、`task_u_b`（`x=648..782`）、`task_u_c`（`x=801..936`）全部严格位于中间画布内、不越过右侧详情栏（`x=949`），且可直接点击选中 `task_u_c`（截图 `final_step_102.png`）；左侧流程列表对节点模式流程显示“节点模式 · N 节点 / 统一任务”，不再误显示“未发布 · 已暂停”；数据集成列表直接暴露“调度”按钮；未发布任务发布预览基线显示“首次发布（未上线）”，不再出现“依赖 1→1”。
  - **P2 范围调整与未测边界**：
    - **继续暂缓**：SLA 基线（关键路径/耗时预测/提前预警）、调度资源组（保留全局/单任务/补数据并发控制）、字段级血缘与独立治理页。
    - **P2 后续**：多日范围补数区间并发与显式转正式、指定下游范围重跑、过滤范围扩大后的历史回补、通知与统计扩展。
    - **SQL Server 实库复测**：本轮未执行（当前环境无可用 SQL Server 实库），不宣称通过；具备实例时按 [MULTIDATASOURCE.md](MULTIDATASOURCE.md) 与 `e2e_multi_db.py` 复跑源端过滤、时间边界、目标行集与增量水位。
    - **环境说明**：临时 T36 测试容器/网络/数据卷已清理，预览容器 `ads-preview-unified` 与 `ads-data-0147527-fresh` 未受影响。

[开发与验收历史](DEVELOPMENT.md) · [技术栈](TECH_STACK.md) · [工作台交互](WORKBENCH.md)
