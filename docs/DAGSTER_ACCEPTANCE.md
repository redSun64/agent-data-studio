# Dagster 验收交接

最新结果见 [当前交接](CURRENT_HANDOFF.md) 和 [待办](TODO.md)。下表用于下一轮回填。历史结果不能代替修复后的复测。

## 2026-12-25 收尾轮实测摘要（最终构建）

- **通过**：P0-01 `dispatch.py`；P0-02 `faults.py` 八项 + `check_06.py`；P1 小时试跑 `trial.py`；D1–D8 两轮独立空卷；R01–R04 两轮独立空卷；`daily.py` T-1/T+0；`cold_start.py` 4/4 独立空卷；`verify_dagster_e2e.py` failures=0；Go 全量测试 + vet；前端构建 + 4 项测试；浏览器工作流/试跑/资产/调度实操；真实 MCP `v1.1.0` 当前版本 `tools/call` 返回 4/1200；固定旧快照 `v1.2.0` MCP 返回 777/777 而 Studio 当前 SQL 为 4/1200。
- **未完成**：严格场景 03 双周期本轮未重跑（用户明确不做两小时自然等待）；R05–R11、N02–N07 的全量实机矩阵；场景 01/02/04/05/07/08 的完整浏览器逐项。不能把本摘要当作八项全部通过。

## 复现

使用专用本地 Docker 主机、Compose v2 和 Python 3.11+。先按 [启动说明](DAGSTER_ARCHITECTURE.md) 设置内部 Token 并构建 studio 和 dagster-code，准备 postgres:18-alpine 镜像。在仓库根目录逐条运行，记录命令、退出码、构建版本、镜像摘要和原始日志。

~~~sh
go test ./internal/dagster -run 'TestCloseout|TestR' -v -count=1
go test ./... -count=1
go vet ./...
python3 scripts/dagster_review/review_dagster.py
python3 scripts/dagster_review/review_p1_live.py
python3 scripts/dagster_review/daily.py
python3 scripts/dagster_review/dispatch.py
python3 scripts/dagster_review/trial.py
python3 scripts/dagster_review/cold_start.py /tmp/ads-cold-results-new
~~~

脚本会创建临时 Compose 项目并在退出时删除自己的测试卷。dispatch.py 仅在该临时项目开启受控中断，当前基线预期非零退出。trial.py 只打印对照结果，不能据退出码签收。cold_start.py 输出目录必须不存在。

在独立证据目录复制 scripts/dagster_review 下的两个 CSV 模板，按规程填入实测结果。运行同目录下 check_03.py 和 check_06.py，参数分别为两个 CSV 的路径。校验器只做台账一致性检查，必须再人工核对原始证据。仓库不存真实凭据或运行日志。

## 5. 八项最终验收

| 场景 | 本轮必须实际完成的动作和判定 |
|---|---|
| 01 从零启动 | 空卷按 README 用 Compose 启动。仅通过 Studio 创建连接、同步 A、模型 B/C、连线和发布。重启四个服务后核对任务、历史、已加载版本和首个自动计划点。留启动日志和浏览器证据。 |
| 02 同一任务 | 从独立入口创建 A，在两个流程中复用。增删边、删除最后一条依赖、刷新、移动布局、移出分组，核对 taskId 与草稿。多候选不串，未发布不改变生产，改动只发布一次。 |
| 03 双周期 | 真实 PG → dlt → DuckLake → dbt，使用 A → B → C，两个逻辑小时分别整点、15 分、30 分。自动调度触发两个周期，无手动 /run 代替。两笔 paid 100/200 与 unpaid 999，次周期增加 400/500。延迟首周期 C 到次周期 C 提交后，按快照查首周期 2/300，次周期 4/1200，当前正式查询及 MCP 默认仍为 4/1200。交付每个触发点、分区、Run 和读写版本。 |
| 04 阻塞恢复 | A 失败时 B/C 无正式写入，界面可追根因。暂停 C 后修复 A，B 自动恢复，跨越至少一个 Sensor 检查和定时时刻，C 不能被自动派发。恢复后按明确策略运行一次，未发布草稿保留。 |
| 05 发布变更 | 单发与批量分别验证删除最后一条边、计划调整、合法反转、真环、未选消费者冲突和两窗口并发。预览与生效一致，失败时无部分发布，新草稿保留。 |
| 06 重试与重启 | 候选加载失败、最终重载失败、在途重启、响应丢失、并发同键和异内容重发分别验证。比对真实 Dagster Run、执行账本、正式写入和水位，不仅统计 Studio 行数。 |
| 07 手动运行 | 同选 A、B 并带上游，A 只执行一次。重复上轮 07 分区，手动 4/1200 后新增 600，自动链须重新读取正式 A 并得到 5/1800。验证错时、历史缺失、显式输入、试跑隔离及同分区重试。 |
| 08 资产闭环 | 从工作台查看字段、来源、直接上下游、版本与日志，跳转任务和模型。验证当前正式、最近完成、历史固定版本三者含义，迟到写入后查询实际值；过滤、空批、同游标和固定版本 MCP 不回退。 |

双周期可用受控时钟缩短等待，但必须经过实际 Dagster 定时判断、Daemon、执行器及真实读写，保留一次自然时钟首触发验证。若测试期间调整为分钟级，必须保持两个独立逻辑分区。记录哪些动作由浏览器、API、真实 Schedule、Sensor 或故障注入完成。

**交付门槛**　八项逐一给出通过、失败或受阻及证据位置。修复后至少两轮独立空卷回归，额外覆盖 D4 并发窗口、D6 首次触发及 D7 同键并发。证据包含构建提交与镜像摘要、命令、时区、releaseId、taskId、runId、触发来源、逻辑周期、输入与输出版本、正式指针、行数、金额、水位和页面截图。核对代码、迁移和未跟踪文件均交付。更新 README、docs/DAGSTER_ARCHITECTURE.md、docs/CURRENT_HANDOFF.md 和 docs/TODO.md。八项有任何失败或缺实测时保留未完成状态。


# P0、P1 回归与验收记录表

复测日期、负责人、工作区提交和差异清单、构建摘要、项目名、时区、镜像、命令、证据目录均待填。以下为修复后的新一轮验收表，既有结果见本文。每行附证据相对路径、实际值与预期差异。未执行、缺前提、超时写受阻，断言不符写失败，保留原始现场。测试用的版本号和时间随新环境生成。

## 新增回归

R01–R04 由 review_p1_live.py 在一个新项目内串联，使用 Order 源过滤与同分钟到点。R05–R11 需按全量步骤复测，已有部分自动化见本文。脚本只看 Studio API 和真实查询；另从 Dagster 原始事件核查是否有被派发但未回调的 Run。

| 编号 | 前提、动作与不可省略的断言 | 结果及证据 |
|---|---|---|
| R01 | 同一小时未到点，paid 100、200、400、500，排除 unpaid 999。联合手动选 A/B/C 带上游。每个只成功一次、绑定逐级正确，C=4/1200。另按 07 仅选 A/B 验证去重。 | 待填 |
| R02 | 在 R01 后、定时前读取 dagster/plan。C 的正式行仍 waiting_time，手动成功另可追溯。不得仅删除手动行或丢失正式计划。 | 待填 |
| R03 | 同分区追加 paid 600，不再手动触发。等待真实 Schedule/Sensor 产出 A、B、C 新版本，校验 B←A、C←B 输入绑定，C=5/1800，旧快照仍 4/1200。 | 待填 |
| R04 | 同时暂停依赖 B 的旁路节点，保持 C 正常。自动 B 成功且 C 成功，旁路无自动执行。脚本观察 22 秒，另留实际 Sensor tick 及原始 Run 查询。此对照不替代 04 的恢复。 | 待填 |
| R05 | 工作区 Asia/Shanghai，小时任务每小时第 15 分运行。08:10 默认 07:00，08:16 默认 08:00，00:10 默认前日 23:00。选择当日 08:00、00:00 分别验证预览、提交、重试、账本、输入输出。日任务 T-1 不多减一天。 | 待填 |
| R06 | 正式 A 缺失、失败、暂停三种状态分别制造同分区手动成功。正式 A 不变，B 按正式依赖阻塞且无写入。正式 A 后续成功只解锁一次。 | 待填 |
| R07 | 同一 taskId 从两个工作流、独立页及运维入口运行、预览、发布、重试。记录网络请求、发布快照与运行结果。删最后一边、未发草稿、缺输入、重复键、加载中均不误报成功或 0 项。 | 待填 |
| R08 | 同资产同分区先正式产出 V，再写入至少 51 条更新的手动物化事件。让下游正常到点，验证实际绑定 V。另测指定较早 Run、邻近分区干扰、真正无正式记录三种条件。可用真实 Dagster 事件测试夹具，另留集成取证。 | 待填 |
| R09 | 对有效计划制造停机 23:59、24:00、24:01 和跨两天的漏点。记录边界定义、自动补偿次数、超窗标记、按周期人工补跑及重复重启后的去重。暂停跨窗后不补发暂停时段。 | 待填 |
| R10 | 已失败、取消、普通重试中分别重启。核对一次业务提交、attempt、runId、执行键、水位。取消不能悄悄复活，显式恢复能继续。Schedule 与 Sensor 并到时不得重复写。 | 待填 |
| R11 | 日任务在本地跨日触发 T-1 及偏移 0 两种配置，核对业务日期、实际分区、下游绑定和结果；保留真实 tick 和 Run，不能只判断分区存在。 | 待填 |

## 八项签收表

判定全文见本文第 5 节。下表仅列最易漏掉的取证点，禁止用不同测试的局部成功拼出一次完整通过。

| 场景 | 本轮需要补交的关键证据 | 结果 / 路径 |
|---|---|---|
| 01 | 浏览器从空卷创建到发布，四服务重启前后对照，首触发真实 tick。 | 待填 |
| 02 | 两个流程同一 taskId，移动、移除、刷新、最后一条边、多候选与草稿对照，正式只发一次。 | 待填 |
| 03 | 六次自动执行的两组时间线；C1 固定 B1 输入后，在占用写锁前可控等待，C2 提交后才释放。不得用手动请求、替换时间戳或改库模拟。对照两快照、当前 SQL 与默认 MCP。 | 待填 |
| 04 | 真实自动 A 失败，B/C 无写；暂停 C，修复 A 并恢复同周期正式链，B 自动成功，C 跨 tick 与定时点无 Run，恢复执行一次，草稿保留。 | 待填 |
| 05 | 单发、批发各交六组前后图与 revision，合法反转改为无 SQL 反向输入的可逆顺序边。并发冲突保留新草稿。 | 待填 |
| 06 | 候选失败、最终重载失败、在途重启、丢响应、并发同键、异参复用逐项留真实 Run 与账本。覆盖同步写入、模型运行、已派发未确认三个中断位置。 | 待填 |
| 07 | 同选 A/B 去重，原样 4/1200 → 新增 600 → 自动 5/1800，错时、缺历史、显式绑定、试跑、同周期重试。 | 待填 |
| 08 | 浏览器来回跳转与轻量影响分析，当前、最近完成与历史版本对照；同游标、空批、过滤；固定旧版 MCP 实调仍读旧值，与 03 默认指向当前的工具分开。 | 待填 |

## 取证规范

- 用 executions.csv 的列逐条登记，附原始 Dagster 事件、API 响应、查询结果和截图。无 Run 时保留带过滤条件的空查询与覆盖该时间窗的 Sensor 日志。记录业务时区和 UTC 时间。凭据、Cookie、内网连接密钥全部移除。
- 03 和 06 按 下方专项规程 填表、跑校验并人工核对原始证据。表中“待填”指修复后的同一构建，历史结果见本文。
- 本轮额外回归清单如下。不得跳过触发失败的项目或用重试成功覆盖原始失败。

| 编号 | 执行要求 | 结果 / 证据 |
|---|---|---|
| N01 | 空卷多轮串行和并行首次发布，记录每次项目、卷、迁移、加载状态和首个计划点。任一次 422、重复初始化或未就绪均需查因修复。 | 待填 |
| N02 | A 正式成功，B 到点未派发，分别查全量和仅 B，两者均 pending_dispatch。再补 500 条无关账本，状态不变。 | 待填 |
| N03 | 零偏移分别提交非零分钟、冲突日期及二者同时存在，预览和运行均拒绝且无副作用。合法偏移单测另保留。:55 任务选择 08:00，显示 08:55，执行分区仍 08:00。 | 待填 |
| N04 | 正式 V 后加 60 条手动 M，Go 预览与实际读取均为 V。补不同周期冲刷、指定旧 Run、正式缺失。 | 待填 |
| N05 | 单发和批发分别注入最终加载失败、返回旧 release、调度启停失败，页面不报已生效。对账成功后对应唯一新版本。 | 待填 |
| N06 | 日、小时混选及组间一项非法，预览与提交同判；不支持时须在首个 Run 前拒绝，重发无半批。试跑也核对指定小时窗口且不写正式。 | 待填 |
| N07 | 在 UI 查 24 小时外的日期，显示 missed、可按周期补跑。两段暂停之间插入正常周期，重启后仅补正常漏点，核对 Schedule 和 Sensor 事件。 | 待填 |

- 全量 D1–D8 及 R01–R04 两轮独立空卷。R05–R11、N01–N07 及原八项全部附证据。交付时同步更新 README、DAGSTER_ARCHITECTURE、CURRENT_HANDOFF 和 TODO。失败、缺项须写明具体阻塞和复测命令。

# 03、06 严格复验规程

原判定以主文第 5 节为准。以下为取证和拒收规则。两个 Python 脚本只校验台账内部一致性及引用文件存在性，不发起调度或故障。空模板必须失败。禁止把脚本自测、旧日志或手填摘要当成真实业务验收。所有证据路径相对于对应 CSV，时间用带 UTC 偏移的 ISO 8601。用同一套构建，隔离测试环境保留原始日志，脱敏后交付。

## 03 · 两个自动周期与迟到写入

1. 真实 PostgreSQL 源表通过 paid 过滤，接 dlt → DuckLake → dbt。仅一次发布 A → B → C。设置同一时区，两个连续逻辑小时 H1、H2，每小时 A :00、B :15、C :30。提前创建并检查 Schedule 启用、Daemon 心跳和 release 加载一致。使用原文允许的受控时钟时仍须实际推进定时判断、Daemon、执行器及存储；提供时钟轨迹与单独的自然首触发证据。不得靠改时间戳、注入数据库记录、直接调节点、手动 /run、batch-run 或指定两个日期重放。
2. H1 仅有 paid 100、200 与 unpaid 999。保存源表快照、水位和 A1→B1 物化绑定。C1 正常到点，固定 B1 后在进入工作空间写锁前等待。记录 bound_at、等待进入与释放事件。仅限隔离环境的受控测试钩子，生产默认关闭。预留其他 Run 的执行能力，避免测试超时；禁止持写锁等待 C2、放宽生产锁或替换成手工补跑。
3. A1 完成后、A2 到点前新增 paid 400、500。放行 H2 自动运行至 C2 确认提交，保存第二组读写版本与水位。确认 C2 已提交后才释放 C1。要求 C1 实际提交严格晚于 C2，仍读取 B1。核查正式指针、最新完成记录与水位，分别保留 C1、C2 版本。
4. 在 C1 提交后按版本查 C1=2/300、C2=4/1200。查询当前 SQL 和实际调用默认 MCP 均为 4/1200，保存 SQL、请求、响应及所用版本。08 的固定旧版本 MCP 另测，不能替代默认读取。不同环境的结果不能拼表。

### 填写 executions.csv

- case 填 03。A/B/C 各两行，加 SQL_CURRENT、MCP_DEFAULT 各一行。六个成功节点带 release_id、task_id、asset_id、run_id、attempt（从 1 计）、status=success、trigger=schedule、period（YYYY-MM-DD-HH:00）、planned_at、started_at、committed_at、output_version。B/C 的 input_version 填直接上游输出。各行 evidence、各节点 tick_ref 指向原始文件，保留完整失败尝试及重试链供复核。时间按业务时区记录，附 UTC 对照。
- A 行补 source_ref 与 watermark。C 行补 snapshot_ref、read_at，row_count 和 amount 填报表指标。C1 另填 bound_at、released_at、hold_ref 与迟到提交后的 current_version。两条读回行填 read_at、current_version、row_count、amount、evidence。三个 current_version 均须为 C2。版本需有实际查询或可核查的服务端解析记录。
- 运行 python3 check_03.py executions.csv。人工检查六个自动 Run 的来源及计划点、等待发生在写锁前、源端过滤、实际快照、持久化时间、水位和 MCP 工具配置。缺任一项保留未通过。

## 06 · 逐个故障点实机复测

每条用新请求或新分区建立基线。保留故障前、故障中、恢复后同一业务键的记录，使用相同时区。先确认命中目标阶段再注入。无对应事件、只见 STARTING、普通空闲重启、仅检查最终 Run 状态、失败或零账本也算通过，均拒收。触发中间失败后须沿正式恢复流程完成，原始失败和所有尝试都要留下。

| case_id | phase | 实际动作和最终条件 |
|---|---|---|
| candidate | candidate_load_failed | 新候选定义加载失败，旧版本保持可调度，候选不写生产。留旧计划仍运行的独立对照。 |
| final | sync_pending | 候选验证已过，Studio 提交后仅切断最终重载，观察 pending、实际 loaded 与页面提示。恢复连接对账，目标 release 唯一生效并触发一次，不能重新发布掩盖失败。另测返回旧 loaded ID 和启停警告。 |
| sync | sync_writing | 确认增量批已进入同步写入窗口，在提交前中断 Studio。恢复后仅一次正式提交，查主键去重、结果与水位。 |
| model | dbt_executing | 以实际 dbt 日志确认模型已执行，在物化未提交时中断相关服务。验证冻结输入与恢复后的唯一正式版本。 |
| dispatch | launched_unacknowledged | Dagster 已持久化 Run、Studio 未确认时中断，恢复后查回原 Run，不能二次派发。 |
| drop | committed_response_lost | 正式写入已成功再丢响应，重试返回已提交结果，增量批和水位只推进一次。 |
| same | concurrent_same_key | 两个客户端屏障并发同键同内容，保留真实重叠时间及响应。返回同一 Run，实际只提交一次。 |
| conflict | same_key_changed_payload | 同一键更改周期或任务，第二次必须 409，原 Run 不被覆盖且无新增派发。 |

### 填写 faults.csv

- 每行补 phase 与 observed_at、fault_at、verified_at。前两项分别记录已命中故障窗口的标记和实际中断时间。并发、异参场景记录请求起始、第二次提交、最终确认。保留原始事件证明实际时间顺序。
- 每行填 before_release、active_after、loaded_after。发布两项另填 target_release、loaded_at_fault、ui_at_fault（failed 或 pending），commits=0 指故障窗口内新版本未授权写入数。恢复后独立对照 Run 的真实产出另附日志。
- 执行类填 task_id、period、exec_key、run_ids（用 | 分隔不同 Run，含重试）、success_run、attempts、ledger_successes、commits、output_version、outcome=success。记录 expected_rows、actual_rows、duplicate_rows，使用有数据的固定样本，同步与丢响应使用能推进水位的新批次。same 和 conflict 的 reply_a、reply_b 填实际 Run ID 或 409，drop 的 reused 填 true 并留复用证据。
- 所有行填 watermark_before、expected_watermark、watermark_after。不涉及水位的模型可填 NA，需附上游水位未被更改的对照。每行必填 fault_ref、dagster_ref、ledger_ref、data_ref、api_ref，发布另填 ui_ref。无 Run 的预期结果也要提交明确时间窗内的查询及空结果。
- 运行 python3 check_06.py faults.csv。人工核对注入位置、服务中断与恢复、Run 链、实际写入次数、资产版本、内容、主键、水位、发布提示与最终生效。若当前实现无法到达某个故障窗口，先补可观测性和受控故障点，不能删行。
## 并发复测

在本地 Linux Docker 测试机的仓库根目录运行，使用 BuildKit、Docker Compose v2、Python 3、bash 和 openssl。先确保本机已有 `postgres:18-alpine`。运行 faults 时默认调用 capture_ui.py，需预备本机镜像 `browserless/chrome:latest`，也可通过 `ADS_CHROME_IMAGE` 指定兼容镜像或通过 `ADS_UI_CAPTURE` 提供自定义可执行脚本。场景 03 需要本机目录挂载，请勿通过远程 Docker Context 运行。

```bash
# 默认并行构建 Studio、Dagster，各构建一次，随后并行跑七组隔离测试。
python3 scripts/review_parallel.py

# 针对故障恢复和跨周期调度做快速复测。
python3 scripts/review_parallel.py --suites faults strict03

# 只有测试脚本或校验器变动时，可显式复用事先构建好的 :local 镜像。
python3 scripts/review_parallel.py --reuse --suites review_dagster review_p1_live
```

默认最多同时跑两组，资源不足可加 `--jobs 1`。脚本为本轮镜像分配独立标签，退出时移除这些标签。默认构建不会替换现有 `:local`，后续 `--reuse` 使用的是本机 `:local`，请确认其来源。各测试沿用原随机项目名、独立卷及动态端口，测试阶段禁用构建和拉取。

终端输出证据目录，也可用 `--out` 指定一个不存在的新目录。查看 `summary.json` 的镜像 ID、耗时和退出码，以及各组日志。场景 03 的原始附件目录见 `strict03.log` 首行。任一组失败时总退出码非零。此命令覆盖 D1–D8、R01–R04、dispatch、trial、daily、strict03 和 faults（含 check_06），不包含冷启动压力测试、Go 全量测试和完整浏览器验收。

### 严格验收附件与失败判定

- 场景 03 可用 `bash scripts/dagster_review/strict03.sh` 单独运行，使用本地镜像。仅测试容器注入受控 Dagster 时钟，Studio 与数据提交使用真实时间。每次独立启动 PG 和空工作区，保存两周期的 Tick、全部 Run、执行绑定、锁等待、原始 SQL 和 MCP 结果。调度与账本不同 ID、相同执行键多个 Run、C1 覆盖 C2 均失败。脚本依赖当前 Dagster 的时钟接口，升级时需重测。
- 场景 06 必须保留 `engine.json`（Dagster GraphQL）、各用例原始证据、发布故障时的 `state.json`、`ui.json` 和 `ui.png`。校验执行尝试、业务资产版本数、实际目标表结果和水位。执行用例的 commits 指提交的资产版本数，不是底层事务日志计数。发布用例单独检查故障窗口新任务执行为空和自动任务的真实产出。缺少浏览器时 `--backend-only` 只做部分诊断，不可签收。
- 本地快速反例测试用 `python3 -m unittest discover -s scripts/dagster_review -p 'test_check*.py'`。安装 Dagster 依赖后去掉 `-p` 参数，可再验证 Sensor 交接条件。复核历史附件时使用对应提交的校验器，旧附件缺失新增证据时须重跑。

### 补充矩阵的实机命令

以下命令在仓库根目录运行。测试使用 Compose 中指定的镜像、随机项目、独立空卷及回环端口。先核对镜像 ID。使用 Linux 主机上的 Bash、Python、Docker 和 Compose v2，预备 PostgreSQL 18 Alpine 和 browserless/chrome 镜像。每条命令独立运行，不要在运行期间替换脚本。

```bash
bash scripts/dagster_review/strict03.sh
bash scripts/dagster_review/strict03.sh history
bash scripts/dagster_review/strict03.sh midnight
bash scripts/dagster_review/strict03.sh recovery
python3 scripts/dagster_review/review_p1_live.py --validation
python3 scripts/dagster_review/review_p1_live.py
OUT=$(mktemp -d)
export ADS_UI_CAPTURE="$PWD/scripts/dagster_review/capture_ui.py"
python3 scripts/dagster_review/faults.py "$OUT/publish" --publish-matrix
python3 scripts/dagster_review/faults.py "$OUT/faults"
python3 scripts/dagster_review/check_06.py "$OUT/faults/faults.csv"
python3 scripts/dagster_review/cold_start.py "$OUT/cold" --serial 2 --pairs 1
```

- history 使用 Dagster 的 runless asset event 测试夹具，A1 后写入 60 个同分区手动物化事件和一个相邻分区事件，检查 Go 预览与自动 B1 的实际绑定。另有 Go 测试覆盖 60 条手动账本。夹具并未创建 60 个运行任务。
- midnight 使用上海本地零点前后两个时间点，检查四个真实 Run、Tick、日期、输入绑定和查询结果。recovery 在隔离的 PostgreSQL 临时重命名源表，待 A 正式失败且 B 阻塞后暂停 C，再修复并重试 A。
- 运行 review_p1_live.py 时，在该轮 B 首次成功后可对其 Studio 回环地址执行 `docker run --rm --network host -i --entrypoint node browserless/chrome:latest - "$STUDIO_URL" < scripts/dagster_review/asset_browser.cjs`。页面脚本检查模型 B 的版本、字段、血缘、日志、模型和调度实例跳转。
- --publish-matrix 逐一对单发和批发注入三种失败。检查待同步 UI、对账和幂等重发。任一失败均保留对应响应与状态，不可用 API 截图替代浏览器。
