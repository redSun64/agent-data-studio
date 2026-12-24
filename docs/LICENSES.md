# 依赖与许可清单（三期）

运行时与构建依赖均以锁定版本分发，候选依赖的主许可如下；最终发版请结合镜像内 `pip freeze`、`go.mod/go.sum`、`pnpm-lock.yaml` 生成 SBOM 复核。

| 组件 | 版本/来源 | 许可 | 用途 |
| --- | --- | --- | --- |
| Go | 1.25.x | BSD-3-Clause | 服务端 |
| chi | v5.2.3 | MIT | HTTP 路由 |
| goose | v3.26.0 | MIT | SQLite 迁移（0001–0004） |
| modernc.org/sqlite | v1.39.1 | BSD-3-Clause | 控制面 SQLite 驱动 |
| go-duckdb | v2.4.3 | MIT | DuckDB Go 驱动 |
| DuckDB | 随 go-duckdb 绑定 | MIT | 分析查询与数据导入 |
| MCP Go SDK | v1.9.1 | MIT | 业务 MCP 与 Control MCP |
| go-workflows | v1.4.2 | MIT | 持久工作流执行（SQLite backend） |
| golang-migrate | v4.16.2（go-workflows 间接依赖） | MIT | go-workflows SQLite 后端迁移 |
| robfig/cron/v3 | v3.0.1 | MIT | cron 下次触发时间计算 |
| gopkg.in/yaml.v3 | v3.0.1 | MIT / Apache-2.0 | ads.io/v1 YAML 解析 |
| AWS SDK for Go v2 | v1.43.0 / s3 v1.106.0 | Apache-2.0 | S3 兼容对象存储 |
| pgx | v5.13.0 | MIT | PostgreSQL 客户端 |
| go-sql-driver/mysql | v1.9.3 | MPL-2.0 | MySQL/MariaDB/OceanBase 客户端 |
| go-mssqldb | v1.9.2 | MIT | SQL Server 客户端 |
| excelize | v2.9.1 | BSD-3-Clause | XLSX 导入 |
| React | 19.x | MIT | 前端 |
| Vite | 7.x | MIT | 前端构建 |
| Tailwind CSS | 4.x | MIT | 样式 |
| Radix UI / shadcn/ui | 项目锁定 | MIT | UI 组件 |
| Lucide | 0.545.x | ISC | 图标 |
| Monaco Editor | 项目锁定 | MIT | SQL/YAML 编辑器 |
| React Flow | 13.x | MIT | DAG 画布 |
| Recharts | 3.x | MIT | 图表 |
| dbt-core / dbt-duckdb | 1.12.0（requirements-runtime.txt） | Apache-2.0 | 模型构建与测试 |
| dlt | 1.34.0（requirements-runtime.txt） | Apache-2.0 | 全量/增量同步 |
| PyMySQL | 1.1.2（requirements-runtime.txt） | MIT | MySQL/MariaDB dlt 驱动 |
| pymssql | 2.4.8（requirements-runtime.txt） | LGPL-2.1 | SQL Server dlt 驱动 |
| DuckLake / sqlite 扩展 | 预装于 /opt/ads-duckdb-ext | MIT | DuckLake catalog 与快照 |
| Python 运行环境 | 3.x + requirements-runtime.txt | PSF / 各依赖许可 | dbt/dlt/DuckLake 运行 |

说明：

- Airbyte 平台为 ELv2，未打包、未集成源码；仅支持通过对象存储/目标库交换数据。
- Metabase 为 AGPL/商业双许可，未打包；仅通过外部 BI 访问已发布数据集。
- `Dockerfile` 仅通过锁定 `requirements-runtime.txt`、`go.sum`、`pnpm-lock.yaml` 安装依赖；不在运行时联网安装。
- 服务端 `GET /api/system/info` 返回同一份许可摘要，便于部署审计。
