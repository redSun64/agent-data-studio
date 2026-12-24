# 工作台待办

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
