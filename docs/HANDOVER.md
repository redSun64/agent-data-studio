> 本文保留早期架构目标和许可证约束，尚未实现的后端能力不能用作验收依据。当前交互与字体约定以 [工作台设计](WORKBENCH.md) 为准。

# Agent Data Studio · 原型交接与背景文档

> 更新时间：2026-12-22
> 当前状态：`web/` 可交互原型可正常运行与构建（`tsc --noEmit && vite build` 零报错，本地预览 `http://127.0.0.1:5178/`）

---

## 1. 项目定位与核心背景

**Agent Data Studio** 是面向 **FDE（驻场部署工程师）与内部数据开发** 的 **Agent-First 一体化数据底座（All-in-One Data-for-Agent Workbench）**，用于向 Agent 平台提供数据服务。

它**不是**纯 ETL 中间搬运工，也**不是**重型自研数据库；而是：
- **自带开箱即用的轻量分析存储**（默认内置 `DuckDB + Parquet`），**不**让普通用户随意新建任意目标端；
- **支持零 ETL 纯直连模式**：可以 0 条同步管道，只连企业只读库 / Redis / HTTP API 编写自定义 MCP 工具暴露给 Agent；
- **按需启用 ETL / CDC**：大表聚合、跨库 Join 或怕拖垮源库时，再创建同步管道进平台存储；
- **Agent 友好（Agent-First）**：UI 与 Agent（Control MCP）操作同一份声明式 YAML Spec（`ads.io/v1`），既可以人点界面，也可以交给 Coding Agent / 内部助手自动探测、建草稿、试跑校验与提交变更。


---

## 2. 已对齐的核心架构与硬约束

### 2.1 存储与部署分级（全链路宽松协议）
控制面（元数据、配置、位点 State、队列、审计）与数据面（同步落地业务数据）**物理分离**：

| 档位 | 控制面 | 数据面（平台预置托管，不可随意新建） | 适用场景 |
| --- | --- | --- | --- |
| **L0 · 开箱默认** | `SQLite` | `DuckDB + 本地 Parquet`（微批单写者 + 只读连接池） | FDE 驻场单机 / 中小客户，单容器秒起 |
| **L1 · 团队生产** | `PostgreSQL` | `DuckDB + RustFS/S3 Parquet`（可选外置业务 PG） | 复用已有 PG + RustFS |
| **L2 · 亿级扩展** | `PostgreSQL` | `ClickHouse` / `StarRocks` + `RustFS Parquet/Iceberg` | 亿级明细、高频 CDC 与高并发聚合 |

后端以 Go 为主，单容器内嵌 React 和 DuckDB，构建需要 CGO。必要时增加 JDBC Bridge 或 dlt、dbt 独立执行器。最新选型和复用边界见 [技术栈](TECH_STACK.md)。

### 2.2 CDC 与无 Kafka 缓冲原则
- **原生 CDC**：MySQL（`go-mysql`, MIT）与 PostgreSQL（`pglogrepl`, MIT）直接订阅 Binlog / WAL，不依赖 Debezium + Kafka + JVM；国产库（达梦/金仓/Oracle）先走 `jdbc-bridge` 只读直连 + 水位线增量。
- **无 Kafka 三层缓冲**：① Go 有界内存队列（微批 2s / 10,000 行 + 背压防 OOM）→ ② 可选本地临时 Parquet / WAL Spill → ③ 幂等写入目标端成功后再原子推进 Checkpoint 位点。按至少一次投递设计，结合幂等写入与故障恢复，不承诺跨库恰好一次。
- **连接用途开关（不硬拆两套数据源）**：每个外部数据源统一录入，通过两个开关控制下游自动过滤：
  - `allowDirectQuery`：允许直连查询 → 出现在 `工具与调试`（默认开启只读 SQL/命令护栏）
  - `allowSync`：允许数据同步 → 出现在 `同步管道` 源端（开启后才展开 CDC 预检与可选 `separateCdcAccount` 独立复制账号）

### 2.3 开源协议红线
- **允许复用/组合**：`Apache-2.0` / `MIT` / `BSD` / `MPL-2.0`（不改源码），如 `Conduit`、`OLake`、`Bento`、`go-mysql`、`pglogrepl`、`DuckDB`、`ClickHouse`、`River`。
- **禁止直接集成或对着源码翻译移植**：`GPLv3`（如 `sling-cli`）、`AGPLv3`（如 `Windmill`）、`ELv2`（如 `Airbyte`）、`BSL`（新版 Pentaho Kettle）。**换语言逐行重写仍可能构成演绎作品，不绕开原协议。**

### 2.4 Agent-First（Control MCP）原则
- **单一声明式 Spec**：所有资源共享 `ads.io/v1` YAML/JSON 定义，UI = Spec 的可视化外壳。
- **渐进式发现**：Catalog 分级读取（表摘要 → 单表 Schema → 少量脱敏样本），显式暴露方言 `dialect`。
- **幂等 + Revision 锁 + `dry_run`** + 结构化报错（含可自修建议）。
- **自主权策略（Autonomy Policy）**：默认 `review_required`（草稿待审，禁直发生产、禁读明文密钥）；可选 `safe_auto_apply`（受控自动应用非破坏性变更）与 `sandbox_auto`（仅限沙箱）。

### 2.5 当前原型与下一步

参见 [工作台设计与演示边界](WORKBENCH.md)、[实施清单](TODO.md) 和 [项目启动说明](../README.md)。
