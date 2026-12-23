# Agent Data Studio

面向 FDE（驻场部署工程师）与内部数据开发的轻量级、云原生、Agent-First 数据工作台（原型阶段）。

**开发入口**　[DeepSeek 任务提示词](docs/DEEPSEEK.md) · [CDC 设计与一期压测](docs/CDC.md) · [DeepSeek 实施与 Codex 验收方案](docs/DEVELOPMENT.md) · [阶段进度](docs/TODO.md)

[工作台设计与演示路径](docs/WORKBENCH.md) · [技术栈与复用决策](docs/TECH_STACK.md) · [架构背景](docs/HANDOVER.md)

## 当前阶段

支持本地 Excel / CSV 导入、SQL 样本计算、DAG 编排、运行诊断与模拟 MCP 快照。外部连接、同步、定时调度和发布均为演示。仅使用非敏感样本。

前端原型位于 `web/`，使用以下组件。

- React 19 + Vite 7 + TypeScript + Tailwind CSS v4
- shadcn/ui（Radix UI）+ Lucide 图标
- 本地打包字体：`Geist Variable`、`MiSans VF`、`JetBrains Mono Variable`
- 亮 / 暗双主题、Monaco SQL/YAML 编辑器、TanStack Table、Recharts

## 本地预览

建议使用 Node.js 24 和 pnpm 11。运行后访问 [本地工作台](http://127.0.0.1:5178/)，在 `web/` 目录执行 `pnpm build` 可检查类型并构建。

```bash
cd web
pnpm install --frozen-lockfile
pnpm dev --host 127.0.0.1 --port 5178
```

## 目标架构（后端待实现）

Go 模块化单体内嵌 Web 和 DuckDB，使用 go-workflows + cron 管理运行。标准镜像内置 dlt 和 dbt-duckdb 环境，按任务启动子进程。参数化直连工具复用 MCP Toolbox，平台端点和 Control MCP 采用官方 Go SDK。

- **通用 ETL/CDC**：参考工业级标准抽象（Source / Destination / Sync Mode / State / DLQ / Schema Evolution）。
- **零依赖开箱 + 配置化扩展**：默认内置本地 SQLite 控制面 + DuckDB / Parquet 数据介质，无需 S3 即可单机启动；可按需配置外部控制面（PG）与外部存储介质（RustFS / S3 Parquet、ClickHouse、PostgreSQL 等）。
- **支持零 ETL 直连**：可只做参数化 SQL / HTTP 自定义 MCP 工具，不做任何同步管道。
- **Agent-First**：UI 与 Agent（Control MCP）操作同一份声明式 YAML/JSON Spec；默认「草稿待审」，支持按工作空间配置自主权策略。
