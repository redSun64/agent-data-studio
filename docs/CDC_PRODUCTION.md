# CDC 实时管道（生产接入）

本次把一期 CDC 压测内核中可复用的可靠性机制接入生产：真实源端采集 + 持久化 WAL + DuckLake 发布 + 控制面确认 + SQL/MCP/dbt 读取。生产存储统一走 DuckLake，不再使用 `internal/cdc` 的 `state.duckdb` / `meta.db` / manifest 发布格式；`cmd/cdcbench` 仅保留为压测夹具。

## 数据链路

```text
MySQL Binlog (go-mysql) / PostgreSQL 逻辑复制 (pglogrepl)
        ↓  按源事务提交输出通用变更事件（表、主键、列值、操作、源位点）
逐流 WAL（staging/wal/<seq>.wal，CRC32 校验 + fsync + 原子重命名）
        ↓  崩溃后按序重放未确认批次
折叠为最终状态 Parquet（__cdc_deleted 墓碑标记）
        ↓
DuckLake 发布事务（catalog 单写者锁 + publish_ledger + publication_id 提交标识）
        ↓
Go 控制库同事务确认（资产版本、指针、cdc_batches、persisted/applied/published 位点）
        ↓
SQL / MCP / dbt 按 asset_versions.lake_ref_json 的快照引用读取
```

## 关键实现

- `internal/cdcpipeline/`
  - `mysql.go`：MySQL/MariaDB 一致性快照（`FLUSH TABLES WITH READ LOCK` + `SHOW MASTER STATUS` + `START TRANSACTION WITH CONSISTENT SNAPSHOT`）与 Binlog 行事件流；按事务（`XID_EVENT`/`COMMIT`）提交批次。
  - `postgres.go`：导出快照建立 logical replication slot（`pgoutput`）+ 快照读取，`REPLICA IDENTITY FULL` 更新识别，`CommitMessage` 事务边界推进 LSN；定期回写 `StandbyStatusUpdate`。
  - `wal.go`：每批次一个不可变、带 CRC32 与长度帧的 WAL 文件；fsync 后才确认源端，确认后按序清理；尾部不完整帧在重启时丢弃。
  - `types.go`：通用事件模型，支持复合主键、任意列、显式 NULL、删除墓碑；批次内按主键折叠为最终状态。
  - `mapping.go`：按任务的 `columnMappings` 将源列投影为目标列（重命名、类型转换、透传/手机脱敏/邮箱脱敏/SHA256、丢弃），快照行与增量事件共用同一映射；主键列必须保留，发布与折叠按目标主键进行。
  - `manager.go`：每条流一个常驻 worker，启动时先重放未确认 WAL、必要时重建快照，再持续订阅；同工作空间 CDC 发布通过工作空间互斥串行化，避免多个流同时留下待确认发布。
- DuckLake 发布
  - `internal/ducklake/ducklake_runner.py` 新增 `publish_cdc`：在同一个 DuckLake 事务内完成按主键删除重插（增量）或整表重建（快照），校验主键非空/唯一，写 `publish_ledger` 与提交标识；复用现有快照解析与发布复用校验。
  - `internal/ducklake/manager.go` 新增 `PublishCDCPublication`、`kind=cdc` 的预检、恢复确认路由；复用原有 `before_commit` / `after_commit` 恢复流程。
- 控制面
  - 迁移 `0007_cdc.sql`：`cdc_jobs`、`cdc_batches`；`0008_cdc_column_mappings.sql`：`cdc_jobs.column_mappings_json`。
  - `internal/store/cdc.go`：任务/批次 CRUD、`ConfirmCDCPublication`（在同一 SQLite 事务中确认发布、登记资产版本、切换指针、确认批次并推进三个位点，带前序位点/批次条件防乱序）。
  - API：
    - `GET/POST /api/workspaces/{ws}/cdc-jobs`
    - `GET/PATCH/DELETE /api/workspaces/{ws}/cdc-jobs/{jobId}`
    - `POST /api/workspaces/{ws}/cdc-jobs/{jobId}/start|stop|reset`
    - `GET /api/workspaces/{ws}/cdc-jobs/{jobId}/batches`
  - 服务启动时自动恢复 `status=running` 的 CDC 任务。
- 前端：数据集成页分为「离线同步」「实时同步」两类任务，实时同步标签页管理 CDC 任务（新建并启动、启停、复位位点、批次与位点查看）；新建实时同步向导包含「字段映射」步骤（复用批量同步的字段映射编辑器）。

## 使用前提

- 工作空间启用 DuckLake（默认开启）；目标存储仅 DuckLake 本地 Parquet。
- 连接用途必须是 `sync`（同步入仓），分析直连连接禁止用于 CDC。
- 源端支持：MySQL/MariaDB（`binlog_format=ROW`、`binlog_row_image=FULL`、需要 `RELOAD`/`REPLICATION` 等权限）、PostgreSQL（`wal_level=logical`、需要复制权限创建 slot/publication）。
- 源表必须有主键；PostgreSQL 更新含未发送 TOAST 列时要求 `REPLICA IDENTITY FULL`。
- 每个已提交源事务落为一个 WAL 批次并触发一次 DuckLake 提交（跨事务微批合并尚未实现）。

## 当前边界与后续

- 在线 DDL / Schema 演化：检测到列变化或 DDL 会暂停该流并报错，需要复位位点后重新建立快照；尚未支持在线字段增删迁移。
- 字段映射变更：任务已开始同步后修改字段映射（重命名/删除/类型变更）尚未做目标表 schema 迁移，建议新建任务或清理目标表后复位位点。
- 无主键表、TRUNCATE、超大事务分片、死信队列尚未实现。
- 多实例部署的 leader 选举、slot 自动清理、长期容量压测（DuckLake 版本下）仍待补充。
- DuckLake S3 catalog/data 未验证，CDC 暂不支持。
- 并发流在 DuckLake 上共享 catalog 单写者锁，发布频率和快照增长需在后续容量专项中验证。
