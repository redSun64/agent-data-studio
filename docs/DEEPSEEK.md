# DeepSeek 交接提示词 · 仅二期

> 二期历史交接记录。请从 [当前状态与模型交接](CURRENT_HANDOFF.md) 接手最新工作。

请接手 D:/agent-data-studio。一期已验收，基线 adbd86e。先读 D:/agent-home/AGENTS.md，核对当前分支和本地改动，保留他人工作。读 README.md 和 docs/DEVELOPMENT.md 中的二期、SQL 模型执行契约与共用验收数据，按需查 docs/TECH_STACK.md、docs/WORKBENCH.md 和 samples/deps。直接实现，无需分步确认。

本轮只做二期，交付两条可从现有页面操作的真实路径。

1. PostgreSQL 分析直连 → Toolbox 参数化只读工具 → 发布 MCP。支持编辑、测试连接。服务端隔离连接用途，直连不入仓。
2. 独立同步连接 → dlt 全量与水位增量 → 平台原始资产 → dbt-duckdb 清洗和门店汇总 → 质量检查通过后发布版本 → 已发布工具读取。支持本地 Parquet 和 S3 兼容存储。同水位重放不重复，失败保留旧版本，破坏性变更阻断发布。

保持 Go 主服务、SQLite 控制面和 DuckDB，按需调用 dlt 和 dbt，复用一期发布鉴权、现有组件和字体。生产模式不得用模拟数据替代。Linux 构建优先使用本地 VM，勿改 Windows 全局工具链。

只做必要快速自测，尽量用订单小样本跑通一次 150 → 175。更新必要的启动、迁移说明和 TODO，提交可运行代码，回复提交 SHA、启动及初始化命令、自测结果和未测项即可。不要提交凭据。完整浏览器、MCP、故障场景及跨存储验收由 Codex 接手修复和复测。无需整理截图或长报告，不重跑一期 CDC，不做性能压测，不进入三期 DAG 与调度。完成二期即停。
