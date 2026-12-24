# DuckLake 功能验证样例

此样例使用独立 DuckLake SQLite catalog、本地 Parquet 和用于模拟控制面位点的第二个 SQLite 文件。

## 运行（VM Docker）

```bash
cd samples/deps/ducklake
docker compose build
docker compose run --rm ducklake
# 对保留在命名卷中的结果直接复查
docker compose run --rm --entrypoint python3 ducklake /work/check.py --workdir /work/work
```

- `verify.py`：完整流程，使用本地 `postgres:18-alpine` 夹具经真实 dlt 同步到独立暂存目录，再由 dbt-duckdb 构建 `mart_store_sales` 候选 Parquet，最后在同一 DuckLake 事务中写入原始表、模型表与带稳定 `batch_key` 的 `publish_ledger`，提交后确认控制面源位点。
- 退出注入：`pipeline.py publish --crash-point before_commit`（退出码 85，事务未提交）；`--crash-point after_commit`（退出码 86，DuckLake 已提交但未确认位点）。
- 重启核对：读取 `publish_ledger` 后直接确认源位点，不重复 dbt/dlt、不新增 DuckLake 快照；已发布批次重试同样复用已暂存输入与候选产物。
- 历史回读：按 DuckLake `snapshot_id`（`AT (VERSION => <id>)`）分别验证原始表、汇总模型和账本旧版本。
- SQLite catalog：`/work/work/ducklake/catalog.sqlite`，本地 Parquet：`/work/work/ducklake/data/`，独立控制面：`/work/work/control/checkpoint.sqlite`。

完整验收使用空工作目录和独立的 PostgreSQL 夹具库。复跑可指定新的 Compose 项目名，例如 `docker compose -p ads-ducklake-retest run --build --rm ducklake`。

## Linux VM 功能验收

从独立 Compose 构建并运行后，`verify.py` 和重新打开数据卷运行的 `check.py` 均通过。验收基于 DuckDB 2.0.1、dlt 1.34.0、dbt-duckdb 1.12.0，关闭 DuckLake 行内存储，以验证数据真实落为本地 Parquet。

| 批次 | 快照 | 原始行数 | 汇总结果 | 确认位点 |
| --- | --- | --- | --- | --- |
| 首批 | 4 | 3 | 门店 A 150 | 09:05:00 |
| 同水位补到较小主键 | 5 | 4 | 门店 A 175 | 09:05:00 |
| 下一水位 | 6 | 5 | 门店 A 175，B 10 | 09:06:00 |

提交前退出后，当前快照和确认位点保持上一批。恢复复用暂存文件和 dbt 候选产物。提交后退出时，原始表、汇总表和发布账本已经可读，控制位点仍指向上一批。新批次此时被挡住，恢复从账本确认位点，无额外快照。三批各执行一次 dlt、dbt 和发布，历史快照均可独立读回。重放已确认旧批次时，位点保持 09:06:00。

样例按单写者、单个未确认批次运行，DuckLake catalog 由样例独占。测试覆盖进程中断。生产应用接入、主机掉电、多写者、文件回收和性能容量留待后续验证。
