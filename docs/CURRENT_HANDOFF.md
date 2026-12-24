# Agent Data Studio 当前状态与模型交接

## 当前基线

- 功能基线为 `bb8dd20`，已进入 GitHub 私有仓库 `main`。接手时从当前 `main` 继续，后续文档提交可能更新 HEAD。
- 后端由 Go 管理工作空间、资产与版本、任务、调度、鉴权及审计。SQLite 保存控制状态，DuckDB 执行查询。dlt 抽取到 Parquet，dbt-duckdb 在隔离运行目录构建模型。工作流以 go-workflows 持久执行，发布版本供 MCP 和 SQL 消费。
- 工作台已支持文件导入、数据源、生产同步向导、数据目录、SQL 编辑器、数据建模、工作流、MCP 发布、DAG、运行实例、补跑、YAML 与人工审核。连接用途区分只读直连与入仓同步。同步向导可以选用已有连接，也可以在第一步创建连接并自动选中。
- DuckLake 已默认对默认与新建工作空间启用，可在「工作空间设置」页面直接查看 Catalog 状态、切换开关或执行恢复。试点用独立 SQLite catalog 和本地 Parquet，验证了原始表和模型分别发布、历史快照、发布中断恢复、位点对账、MCP 发布与回滚。现有 Parquet 资产继续按既有引用读取。详见[接入与试点记录](DUCKLAKE_INTEGRATION.md)。
- 镜像已移除历史未使用的 MCP Toolbox 二进制及 `ADS_TOOLBOX_BIN`，直连查询/直连工具统一由 Go 原生驱动执行；`internal/api/sync.go` 与 `dlt_runner.py` 已放宽外部源 Schema/表名允许连字符 `-` 与 `$`（如 MySQL 数据库 `app-orders-db`），仍通过方言引用符安全转义。
- 数据源支持 PostgreSQL、MySQL/MariaDB、SQL Server，另提供 OceanBase 的 MySQL 模式及 Kingbase 的 PostgreSQL 兼容路径。VM 实测 PostgreSQL、MariaDB、SQL Server，含绑定查询、工具、DuckLake 入仓及同水位重放。OceanBase、Kingbase 仅通过协议夹具验证。详见[数据源能力和验收边界](MULTIDATASOURCE.md)。
- CDC 生产管道已接通：MySQL/MariaDB Binlog 与 PostgreSQL 逻辑复制采集 → 通用变更事件 → 每流持久化 WAL → 折叠发布 DuckLake（upsert/delete 墓碑、原子发布账本、资产版本与位点确认）→ SQL/MCP/dbt 按快照读取。控制面提供 `cdc-jobs` API，数据集成页提供离线同步（dlt 批量）与实时同步（CDC）两类任务。详见[CDC 生产接入](CDC_PRODUCTION.md)。
- Oracle、达梦、Redis、HTTP 仍是待接入项。DuckLake 与 S3 的发布验证、长时间稳定性和容量数据仍待完善。CDC 生产管道首批已接通 MySQL/MariaDB 与 PostgreSQL，但跨事务微批、在线 DDL 演化、死信与多实例 leader 仍待补齐。

## 本地体验环境

`5178` 已运行功能提交 `bb8dd20` 的完整镜像 `ads:bb8dd20-full`，继续挂载原数据卷 `ads-data-0147527-fresh`。切换前后工作空间、资产、连接、任务及发布记录的 ID 和 DuckLake 工作空间配置一致。Chrome 验证五类数据源可见，SQL Server 表单可打开。完整镜像在隔离网络中用 MariaDB 和 SQL Server 实测连接、参数化查询和 DuckLake 入仓。

## 开发与交付

1. 先读仓库 README、[TODO](TODO.md) 与相关模块文档。前端使用现有 shadcn/ui 组件与字体，生产路径以真实 API 返回为准。
2. Windows 维护源码，优先通过 Linux VM 构建含 DuckDB 的 Go 服务。完整镜像包含前端、Python 运行时和扩展。使用独立 Docker 容器、网络和数据卷做开发验证。
3. 开发阶段直接合入 `main`，保留可核对的提交。每次改动做相关快速测试与一个真实小样本。交付汇报提交 SHA、启动方式、已验证和待验证事项。性能压测集中到最后。
4. 本地体验地址为 `http://127.0.0.1:5178/`。仅在本次任务授权更新时切换预览镜像，升级时保留当前数据卷，清理数据单独遵循用户指示。

## 接手提示词

> 接手 Agent Data Studio，从当前 `main` 开始。先读本文、项目 README、[TODO](TODO.md) 和本机 Agent Home 约定。按我接下来指定的待办直接实施，优先复用 Go、SQLite、DuckDB/DuckLake、dlt、dbt 和工作流现有逻辑。前端沿用实际 shadcn/ui 组件，生产结果走真实 API。做改动相关的快速测试和一个小样本，完成后直接合到 `main`，反馈提交、启动验证方法和剩余边界。性能压测统一留到最后。

[开发与验收历史](DEVELOPMENT.md) · [技术栈](TECH_STACK.md) · [工作台交互](WORKBENCH.md)
