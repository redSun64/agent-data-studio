# 工作台待办

- [ ] 首先处理 R05 立即重试 422。见 [换机接手入口](CURRENT_HANDOFF.md)，含复现命令、实际失败和完整待验清单。

## 2026-12-26 · 待补验收

以 [最新验收矩阵](CURRENT_HANDOFF.md) 的尚缺证据列为准。优先补 01、02、R07、R09、R10、N07 的真实场景。旧版摘要和局部用例通过不得替代整体验收。

## 2026-12-26 · 当前复审结果

- [x] 修复 Schedule 与 Sensor 同键双派发，按两槽位重跑场景 03 并核实上游迟到补触发。
- [x] 修复 06 发布证据绕过、常量查询、推定尝试次数和待同步页面显示。八项故障及独立 Run 核对通过，证据边界见 [当前交接](CURRENT_HANDOFF.md)。
- [x] 提供独立镜像标签、缓存与双并发测试入口。
- [ ] 同一最终构建补全 01、02、04、05、07、08 及 R05–R11、N01–N07。下方是历史记录，旧的汇总脚本结果不可代替原始证据。

## 换机后优先处理 · 2026-12-25 复审

先读 [当前交接](CURRENT_HANDOFF.md) 和 [八项验收与复现](DAGSTER_ACCEPTANCE.md)。本节优先于下方历史勾选。场景 06 本轮已通过；场景 03 按用户要求不做两小时自然等待，本轮未重跑。

- [x] **P0 · 已派发未确认**。`dispatch.py` 最终构建通过：原 Run 被找回，同键两次重放复用，无重复派发/账本；见 `2020_dagster_dispatch_recovery.sql` 与 `TestP0ManualRequestPartialLaunchRecovery`。
- [x] **P0 · 场景 06**。最终构建 `faults.py` 八个真实故障全部通过，`check_06.py` 通过；含真实 DuckLake 写入窗口、dbt 子进程、真实 Run、重试 attempt 链、水位/数据/版本及 final UI pending。
- [x] **P1 · 小时试跑**。最终构建 `trial.py` 通过：同一天两个真实小时窗口分别得到 2/1 行，正式资产/水位未变；浏览器实点 13:00 试跑成功。
- [x] **P1 · 发布对账**。ReconcileAll 统一判定 loaded/active/全部 Schedule 状态；缺失、查询、启停失败保留 `sync_pending`，单测覆盖。
- [x] **P1 · 暂停与追赶（代码与单测）**。Schedule 与 Sensor 共用暂停窗口；两次独立暂停窗口与 attempt 账本单测通过。完整 23:59/24:00/24:01/跨日实机矩阵仍待补。
- [x] **N01 冷启动补充复验**：最终镜像 `cold_start.py --serial 2 --pairs 1` 4/4 独立空卷 `exit=0 PASS`（2 串行 + 1 组并行）。
- [x] **MCP 当前版本与固定旧版本实调**：最终持久栈创建工具/端点并发布 `v1.1.0`，真实 MCP `tools/call` 返回 `4/1200`；回滚到 `v1.2.0` 后固定旧版 MCP 返回 `777/777`，同时 Studio 当前 SQL 为 `4/1200`。
- [ ] **P1 · 补齐其余签收**。按同一构建重走 01、02、04、05、07、08。特别补双流程共享、多候选、错时暂停跨计划点、删边与并发、真实试跑、同游标与固定旧版 MCP。全部回填后才更新完成状态。
- [ ] **最终签收缺口**：严格场景 03 双周期本轮未重跑（用户明确不做两小时自然等待）；R05–R11/N02–N07 全量实机矩阵、场景 01/02/04/05/07/08 完整浏览器未全部重跑。不得把本轮局部通过或历史证据冒充八项全部通过。
- [x] 已复核冷启动 11 个独立项目、D1–D8、R01–R04、日周期基础链路及 TestCloseout。场景 03 六个真实调度 Tick、绑定和迟到结果已核对。不要删除现有回归断言。

## 原型已覆盖

- [x] 分组导航、工作台快速入口、工作空间设置、明暗主题和本地字体。
- [x] CSV / XLSX 导入预览，仅管理工作空间资产，外部表通过数据源或 SQL 开发只读浏览。
- [x] 基于选中资产建查询，插入字段、生成 JOIN、预览、保存查询、生成结果表、查看上下游。
- [x] 五类 DAG 节点，自动布局、连线、环检测、试跑、模拟调度、实例状态和按日补数据。
- [x] 从资产或直连数据源建参数化工具，查询样本，选择端点，发布本地快照。

- [x] 数据源编辑、按用途过滤、任务内新建并自动选中、平台存储迁至设置。

## 后端交付进度

以 [三期开发与验收方案](DEVELOPMENT.md) 为执行依据。原型勾选项只代表交互覆盖。每期自测通过填入提交与证据，Codex 独立复验通过后再标记完成。

| 阶段 | 交付范围 | DeepSeek 提交与自测 | Codex 独立复验 |
| --- | --- | --- | --- |
| 一期 | 单容器、文件入仓、查询、真实 MCP 消费、依赖验证与 [CDC 压测](CDC.md) | 已自测通过，提交 `5a84cc9a91fcd956fa1dd381bf5cdae855431cf0`；修复提交 `a4e946d`、`91a3d63`；报告 [PHASE1_REPORT.md](PHASE1_REPORT.md)、[CDC_REPORT.md](reports/CDC_REPORT.md)、[DEPS_REPORT.md](reports/DEPS_REPORT.md)、[修复轮证据](reports/phase1-fix/README.md) | [6d1c482 独立复验](reports/codex-6d1c482/README.md) · 初验主链通过，修复轮独立复验通过，可进入二期 |
| [二期](DEEPSEEK.md) | 只读直连、dlt 增量、dbt 建模、质量与资产版本、S3 | 已实现并本地快速自测（详见 [PHASE2_REPORT.md](PHASE2_REPORT.md)；后端编译/Store 迁移/Policy/Tools 单测与前端构建通过，DuckDB/PostgreSQL/dbt/dlt/Toolbox/S3 联调因本机 Windows CGO 限制由 Linux 环境复测） | [核心流程通过](PHASE2_REPORT.md)，其余边界见报告 |
| [三期](DEVELOPMENT.md#三期--可恢复的生产工作流) | 持久 DAG、调度/补跑/重试/取消、运行快照与崩溃幂等恢复、日志/SSE、受审 Control MCP/YAML/变更队列、备份与许可 | 已交付 | [核心复验通过](PHASE3_REPORT.md)，性能专项另列 |

二期交接只需提交 SHA、启动与初始化命令、快速自测结果及未测项。Codex 负责集成验收、修复与复测。禁止提交凭据、业务数据和本地运行目录。

### 一期 CDC 交付证据

- [x] DeepSeek 提交压测程序、真实 DuckDB 并发与恢复报告、逐档瓶颈和未测范围（`cmd/cdcbench`、`internal/cdc`、`docs/reports/cdc/*.json`、`docs/reports/CDC_REPORT.md`；未测的亿行/10 分钟稳态/30 分钟饱和已在报告列明）。
- [x] Codex 已复跑标称稳定档、过载档及恢复，见独立复验报告。
- [x] 修复生产降级、CDC 分阶段统计与无损背压，补齐稳态/饱和/过载、真实 dbt 并发、配额与故障恢复证据（`a4e946d`、`91a3d63`；见 [phase1-fix](reports/phase1-fix/README.md)；亿行与 5000/s 30 分钟稳态未跑，已在报告列明）。
- [x] Codex 已完成修复轮独立复验。
- [ ] 最终性能专项（三期功能完成后）扩容后验证亿行底表、5000 条/秒混合负载与真实源端采集。

## 当前待办

接手前先读[当前状态与模型交接](CURRENT_HANDOFF.md)。按本轮目标做快速验证，性能专项统一放在功能之后。

- [x] DuckLake 独立验证通过，覆盖本地 Parquet、快照回读、发布中断和位点对账。见[复跑与验收记录](../samples/deps/ducklake/README.md)。
- [x] DuckLake 正式路径试点通过。独立工作空间跑通 PostgreSQL 同步、dbt、快照回读、中断恢复、位点对账和 MCP 固定版本。见[试点验收](DUCKLAKE_INTEGRATION.md#正式路径试点验收)。
- [ ] 上线前验证完整发布镜像与离线启动、旧资产迁移和回退、生产备份恢复，以及跨构建增量模型和表结构演化。
- [ ] 补齐工作空间启用入口、发布冲突的运维核对、导出缓存与 DuckLake 快照的保留和回收策略。
- [ ] 单独验证 S3 上的 catalog/数据文件发布一致性与已有资产兼容。
- [ ] 最终性能专项覆盖大表同步、dbt 和查询并发、写入与导出成本、快照及小文件增长和恢复耗时。

- [ ] 二期遗留：代码审查与 Linux/浏览器/MCP 全链路复验（见 PHASE2_REPORT.md 未测项）；S3 一致性与旧版本在途读取；预置工具包与 MCP Apps 完整页面接入。
- [x] MySQL/MariaDB 与 SQL Server 正式入仓、直连和 MCP；OceanBase、Kingbase 的兼容方言路径已有协议夹具验证。见[多数据源验收](MULTIDATASOURCE.md)。
- [ ] 用 OceanBase MySQL 模式、Kingbase PostgreSQL 兼容模式实库复核，覆盖元数据和水位增量；补企业证书配置验证。
- [ ] 扩展 Oracle、达梦和 HTTP 分页同步，明确 Redis 适用的连接与工具能力。分别做一个真实样本。
- [ ] 原生 Binlog / WAL 采集、位点衔接、模式演化、死信及背压。
- [x] CDC 生产管道首批：MySQL Binlog 与 PostgreSQL 逻辑复制采集、通用变更事件、持久化 WAL、折叠发布 DuckLake、控制面位点确认（API + 数据集成页入口）。见[CDC 生产接入](CDC_PRODUCTION.md)。
- [ ] CDC 后续：跨事务微批合并、在线 DDL/Schema 演化、超大事务分片与死信队列、DuckLake 并发流容量与快照增长验证、多实例 leader 与复制槽生命周期。
- [ ] 已有 dbt 项目导入、SQL 格式化、执行计划、导出及重命名影响分析。
- [ ] 工具模板、工具集变更对比、AI 上下文辅助生成 SQL 和 DAG。
- [ ] Parquet、JSON 导入及 S3 定期扫描，分区替换、条件分支、通知与告警。
- [ ] PostgreSQL 控制面、独立执行器、可观测性及外部调度和 BI 适配。
- [x] 工作流与同步 P0 加固（A1–A7）：草稿/发布快照分离、`/schedule` 独立更新、发布冻结定义、分触发类型与精确分钟 UTC 幂等、持久化 `bizDateOffsetDays`、增量空批次 `noNewVersion` / 全量零行阻断、过滤变更水位策略、含水位预览与轻量版影响分析接口 `GET /impact`（已通过 VM Go 全测 + PostgreSQL/MariaDB 实库样本）。
- [x] 工作流与同步 P1（B1–B3 + Unified Final 收尾）：迁移 `0013`–`0015`（`0015_p1_final.sql` 新增 `task_instances.is_shadow`、`batch_publish_receipts` 幂等回执与影子索引）；U1–U7（`unified_review_test.go`）连续两轮通过，F1–F7 连续两轮通过（`p1_boundary_test.go` 的 `offset` 按交接要求改为核对 03:15/03:30 共用 03:00 上游且无幻影半点实例，并保留 04:00 lookahead 断言；`TestF2OffsetAndSharedConsumers` 通过），R1–R3、N1–N6、T37–T41 后端测试、`go test ./...`、`go vet ./...`、前端 `pnpm build` 与 SQL 工具测试全部通过；统一任务身份/草稿/发布/批量发布幂等/运行预览/隔离试跑/切流审计与回滚共享上游保护完成；T09 模型下线与字段变更接入 `ImpactDialog`；T36 最终轮真实 PG→`dlt`→DuckLake→错时双 `dbt` 两周期验证（V1=2/300、延迟消费者仍绑 V1、V2=4/1200、两批同步）与 1280×900 生产模式浏览器验收通过（详见 [CURRENT_HANDOFF.md](CURRENT_HANDOFF.md)）。
- [ ] 段 B 正式上线前迁移 PostgreSQL：Studio 与 Dagster（`dagster-postgres`）分库分账号演练、SQLite 历史迁移/归档核对、生产密钥与数据卷备份恢复检查、多输出 `multi_asset` 实库样本及 SQL Server 实库复测。
- [ ] 工作流与同步 P2（轻量范围）：多日补数区间并发与显式转正式、指定下游范围重跑、过滤范围扩大后的历史回补、通知与统计扩展；继续暂缓 SLA 基线、调度资源组、字段级血缘与独立治理页。
