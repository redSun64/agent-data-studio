# DuckLake 正式接入方案

独立样例已用 PostgreSQL、dlt、dbt-duckdb、SQLite catalog 和本地 Parquet 跑通。两次进程中断、按快照回读、同水位增量及位点对账均通过。样例将原始表和汇总表写入同一次提交，用于验证事务。正式系统沿用现有 DAG 语义，原始数据和模型结果分别发布。见[样例与验收记录](../samples/deps/ducklake/README.md)。

## 落地范围

- 首批按工作空间启用 DuckLake，使用独立 SQLite catalog 和本地 Parquet。旧资产版本继续按现有引用读取。先用新增 PostgreSQL 同步任务和 SQL 模型试运行，已有资产迁移通过独立回填与校验完成。
- Go 继续管理任务、位点、资产 ID、版本指针、授权、发布审批和工作流。DuckLake 管理表数据、文件及快照。首批用一个受 Go 管理的 Linux Python 执行器加载已验证的 DuckDB、DuckLake 和 SQLite 扩展，复用现有子进程执行框架。发布与读取只接受结构化操作、系统生成的表名和受控目录。扩展随镜像安装，固定版本并验收离线启动。
- 每个 catalog 仅有一个发布者。单机运行按 catalog 取得进程间锁，重启先处理未确认提交，再开放新发布。跨进程 dbt、Go 查询和同步暂存继续各自使用独立运行目录。
- S3、自动迁移、源端删除捕获以及多写者适配为后续工作。CDC 容量和端到端性能专项排在功能验收之后。

## 同步先发布原始资产

1. 在 `internal/sync` 保留现有连接用途检查、dlt 抽取、暂存 Parquet、水位线与重放逻辑。固定来源、定义版本、主键、起止水位及文件校验，沿用同水位边界读取并按主键合并。全量替换和水位增量均校验主键非空与唯一性。空批次处理与现有同步语义一并验收。
2. Go 持久化发布记录并生成稳定 `publication_id`。记录包含工作空间、任务与运行键、输入与候选哈希、预期父资产版本以及同步起止位点。对同一运行键，候选内容变化时返回冲突。
3. 发布器在一个 DuckLake 事务里写原始表、发布账本和提交标识。增量按主键合并，完整快照按既定契约替换。使用 `set_commit_message` 携带发布 ID，从 `snapshots()` 解析与该 ID 匹配的唯一快照。已在 VM 验证重新打开 catalog、产生较新提交后仍能按标识定位原提交。参见[DuckLake 快照](https://ducklake.select/docs/stable/duckdb/usage/snapshots)和[事务](https://ducklake.select/docs/stable/duckdb/advanced_features/transactions)。
4. 在 Go 控制库的同一事务中登记资产版本、切换当前指针、确认批次、更新位点和发布状态。扩展 `internal/store.ConfirmSyncBatch`，按预期前序批次、资产版本和位点做条件更新。相同水位可能对应不同批次，所以批次身份也参加比较。资产版本与发布 ID 的绑定由控制库唯一约束兜底。
5. Go 完成确认后，DAG 把该资产版本传给下游。下游模型失败时保留已发布原始资产，续跑模型复用该输入版本。

## dbt 构建与发布

1. `internal/models` 将运行快照中的 `asset_version_id` 解析到不可变存储引用。DuckLake 引用包含 catalog ID、schema、表名及 snapshot ID，兼容现有 Parquet 文件引用。
2. 首批通过执行器按指定快照导出输入到运行专属 Parquet，供现有临时 dbt 项目读取。增量模型用固定的上一成功模型版本恢复目标表。查询和 MCP 同样按版本读取，可复用由 catalog、表、快照确定的只读导出缓存。导出必须由 DuckLake 查询生成，使删除记录及历史表结构生效。参见[历史快照读取](https://ducklake.select/docs/stable/duckdb/usage/time_travel)。
3. 维持现有 `dbt build`、manifest、run_results、模型测试及受影响工具检查。成功后才得到候选产物，一个选择集的输出在同一 DuckLake 事务中发布，模型的业务可见版本在控制库中一起切换。视图延续定义与输入版本、可消费快照并存的语义。模型发布更新构建状态和资产版本。
4. 工作流重试用原运行固定的输入与模型定义。补跑使用独立 catalog 或隔离输出空间，正式资产指针与正式同步位点保持原值。

## 中断恢复与版本保留

| 中断时的位置 | 恢复动作 |
| --- | --- |
| 暂存或构建完成，DuckLake 事务未提交 | 校验暂存输入与候选产物并复用，按同一发布 ID 提交 |
| DuckLake 已提交，控制库未确认 | 通过发布账本和唯一提交标识找出准确的 snapshot ID，只补控制库确认 |
| 控制库已确认，调用方未收到成功 | 返回已有资产版本和运行结果 |
| 发布账本与候选哈希冲突，或前序指针冲突 | 保留现场、停止推进该 catalog 的待确认发布，运维从批次记录定位并处理 |

所有产品读取入口以控制库的已发布指针为准。DuckLake 已提交但应用未确认时，产品用户继续读取上一已确认版本。启用自动过期前，先汇总当前指针、历史版本保留期、在途查询、待发布、工具发布快照及补跑引用，并验证备份和恢复。备份覆盖 Go 控制库、DuckLake catalog 和 Parquet 文件，首批用暂停写入后的一致性备份。

## 实施与验收

1. **发布和读接口。** 增加存储引用、受控执行器、发布记录和中断恢复。复用现有 Parquet 读路径，验证同一 SQL 与 MCP 能读取新旧资产。
2. **接通真实任务。** 先接 PostgreSQL 同步，再接 dbt 选择集发布。验收同水位低主键、随后位点推进、提交前后退出、失败和旧批次重放。增加一个较晚快照，确认恢复仍能定位原快照。验证模型质量失败、增量目标恢复、历史版本查询和补跑隔离。
3. **试运行与恢复。** 用独立工作空间验证现有 DAG、SQL、MCP 和停机备份。使用新资产回归，验证旧资产和在途读。之后集中做并发、容量、文件增长、恢复耗时及长期稳定性测试。


## 正式接入实现与复现接口

### 工作空间启用（默认开启）

默认工作空间与新建工作空间均默认启用 DuckLake（创建时可显式传入 `ducklakeEnabled: false` 关闭），也可在「工作空间设置」页面直接开关、查看状态与执行恢复，或通过现有接口切换：

```bash
curl -sS -X PATCH "$ADS_BASE/api/workspaces/$WS" \
  -H 'Content-Type: application/json' \
  -d '{"ducklakeEnabled":true}'
```

启用后首次生成稳定 `ducklakeCatalogId`，状态接口可查看：

- `GET /api/workspaces/{ws}/ducklake/status`：启用状态、catalog/data 路径、是否停止推进、待确认发布列表、测试故障注入开关。
- `POST /api/workspaces/{ws}/ducklake/recover`：在 catalog 锁内先恢复已提交未确认的发布，不重新执行 dlt/dbt。
- `POST /api/workspaces/{ws}/ducklake/unblock`：运维核对批次/账本后人工解除 catalog 阻断（请求体可带 `reason`）。

受 Go 管理的本地布局：

- SQLite catalog：`$ADS_DATA_DIR/workspaces/<wsId>/ducklake/<catalogId>/catalog.sqlite`
- 本地 Parquet：`$ADS_DATA_DIR/workspaces/<wsId>/ducklake/<catalogId>/data/`
- 进程间 catalog 锁：`$ADS_DATA_DIR/workspaces/<wsId>/ducklake/<catalogId>.publish.lock`
- 固定快照导出缓存：`$ADS_DATA_DIR/workspaces/<wsId>/ducklake/export_cache/<catalogId>/<schema>.<table>.snapshot-<snapshotId>.parquet`

### 同步与模型发布

- 启用工作空间下，现有 PostgreSQL dlt 全量/水位增量暂存仍走原同步链路；DuckLake 首批仅接受本地暂存（`storageMode=local`），S3 同步在启用工作空间中明确拒绝。
- 同步发布先校验暂存文件哈希、主键非空/唯一、水位与定义哈希，生成稳定 `batch_key` 与 `publication_id`；DuckLake 事务写原始表、`publish_ledger` 与提交标识，Go SQLite 同一事务登记资产版本、切换指针、确认批次并推进位点（条件包含前序批次身份、水位与资产版本）。
- 模型构建通过执行器按固定输入版本导出运行目录 Parquet，继续使用临时 dbt-duckdb 项目与测试；成功后将闭包候选表、账本与提交标识写入同一 DuckLake 事务，再由 Go SQLite 同一事务切换全部模型资产版本并更新构建/模型状态。
- 查询、SQL 预览与现有 MCP 工具调用通过 `asset_versions.lake_ref_json` 的 catalog/schema/table/snapshot 引用按快照读取；旧本地 Parquet 资产继续按原路径读取。
- 补跑沿用独立 SQLite 副本与独立 backfill 数据目录，使用派生的隔离 catalog id；读取输入可从原 catalog 解析固定快照，输出与确认只写入补跑副本，不改变正式指针或位点。

### 仅测试故障注入与复现

故障注入默认关闭；仅独立 VM 测试启动服务时设置：

```bash
ADS_DUCKLAKE_ENABLE_FAULT_INJECT=1 ADS_DATA_DIR=/tmp/ads-ducklake go run ./cmd/ads
```

未设置该环境变量时请求中的 `testCrashPoint` 会被拒绝。启用后：`before_commit` 在 DuckLake COMMIT 前以 85 退出，`after_commit` 在 COMMIT 后、Go 控制库确认前以 86 退出（请求可用 `testCrashPoint`）：

```bash
# 同步：stage/build 由一次 run 完成；故障注入后保留暂存输入与发布记录
curl -sS -X POST "$ADS_BASE/api/workspaces/$WS/sync-jobs/$JOB/run" \
  -H 'Content-Type: application/json' -d '{"runKey":"batch-02","testCrashPoint":"before_commit"}'
# 同 runKey 重试：复用暂存输入与 publication_id，不重新 dlt
curl -sS -X POST "$ADS_BASE/api/workspaces/$WS/sync-jobs/$JOB/run" \
  -H 'Content-Type: application/json' -d '{"runKey":"batch-02"}'

# 模型：after_commit 后恢复只补控制库确认，不重新 dbt / 不新增快照
curl -sS -X POST "$ADS_BASE/api/workspaces/$WS/models/$MODEL/build" \
  -H 'Content-Type: application/json' -d '{"runKey":"build-02","testCrashPoint":"after_commit"}'
curl -sS -X POST "$ADS_BASE/api/workspaces/$WS/ducklake/recover"
```

执行器随镜像预装固定版本 `duckdb==2.0.1`、`dbt-duckdb==1.12.0`、`dlt==1.34.0` 与 DuckLake/SQLite 扩展目录（`ADS_DUCKDB_EXTENSION_DIR=/opt/ads-duckdb-ext`），运行时无需联网下载扩展。独立 VM 的试点结果见下节。


## 正式路径试点验收

通过 Go API 创建独立工作空间，设置 `ducklakeEnabled: true`。以只读 PostgreSQL 连接运行现有 dlt 同步，再发布 dbt 模型。整个测试使用独立 VM 容器、数据库与数据卷。编译 Go 服务并复用已验证的 Python 运行镜像和已缓存的 DuckLake 扩展。Linux 全量测试通过。

| 批次 | 原始表快照 | 模型快照 | 行数 / 已支付合计 | 对账结果 |
| --- | --- | --- | --- | --- |
| 首批 | 1 | 2 | 3 / 150 | 位点 09:05:00 |
| 同水位低主键 | 3 | 4 | 4 / 175 | 位点仍为 09:05:00，批次 ID 与键变更 |
| 下一水位 | 5 | 6 | 5 / 185 | 位点 09:06:00，批次 ID、批次键、账本发布 ID 一致 |

- 同步在提交前退出，产品仍读取首批，重启后重试同一运行键恢复。同步在提交后、控制库确认前退出，产品仍读取 4 行，重启后通过账本确认至 5 行。重放新旧运行键后，发布 ID 和快照集合保持一致，位点没有倒退。
- 模型在 DuckLake 提交后退出时，产品仍读取 175；服务重启补确认后读到 185。直接用资产保存的快照引用回读三个历史版本；初始六次发布均只对应一条账本记录。
- MCP 固定发布验证通过。数据加工更新至 200 时旧端点保持 185，发布新版读到 200，回滚后读到 185。DuckLake DAG 同步后自动建模至 205，补跑在隔离目录成功且正式版本与位点保持原值。dbt 唯一性测试失败时，失败模型未发布。
- 默认工作空间的文件导入、Parquet 查询、MCP 版本回滚与令牌撤销回归通过。故障注入关闭时请求在创建批次前被拒绝。四期迁移通过升级、回退及再次升级检查。

试点使用单写者、本地 Parquet，以及独立编译的服务。完整生产镜像从空缓存离线启动、增量模型长期运行、真实关机及文件回收需补验；测试退出覆盖的是发布进程中断和随后服务重启。
