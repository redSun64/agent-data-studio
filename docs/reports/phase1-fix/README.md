# 一期修复、复验与 CDC 实测

应用基线 `a4e946d`（生产模式隔离、CDC 解耦 WAL、无损背压、增量发布与分阶段对账），分页对账 `91a3d63`（状态扫描分页与重复主键检测）。保留 [第一次独立验收](../codex-6d1c482/README.md) 与 [接手前短测](preliminary/)（修复前构建，存在阶段归属偏差，仅供追溯）；下方数据来自修复后最终重跑。**独立复验栏位待 Codex 填写，本页不代填复验结论。**

## 修复项与落点

| 项 | 落点 | 说明 |
| --- | --- | --- |
| 生产模式不再回退原型 | `internal/api/static.go`、`web/src/lib/store.tsx`、`web/src/lib/api.ts`、`scripts/browser_failure_modes.mjs` | 服务端向 `index.html` 注入 `window.__ADS_MODE__="production"`；前端显式进入生产入口，401 显示认证表单，503/断网显示错误与重试，清除失效令牌，不加载 `SEED_WORKSPACES`、不写模拟数据、不覆盖本地草稿。 |
| CDC 分阶段统计 | `cmd/cdcbench/run.go`、`cmd/cdcbench/run_test.go` | 逐阶段记录 `scheduled/accepted/rejected/retry/paused/persisted/applied/published`，分阶段合计与总计对账；真实丢失 `accepted - persisted` 单列；`lossless` 为默认，阻塞与重试计入统计，`lossy` 仅显式指定并记录拒收。 |
| 无损背压与 WAL 回收 | `internal/cdc/wal.go`、`internal/cdc/engine.go`、`cmd/cdcbench/run.go` | 摄取只追加 WAL 并推进持久化位点，应用侧 tailer 增量消费；`--wal-quota-mb` 达阈值时封段并暂停消费，等发布回收；校验 WAL 尾部，损坏/缺段报错，恢复幂等。 |
| 合并、Parquet 发布与写放大 | `internal/cdc/state.go`、`internal/cdc/reader.go`、`internal/cdc/engine.go` | 记录 dirty key 后只导出增量（含 `_deleted/_seq`），视图按 `_seq` 取每键最新并过滤墓碑；达阈值时重写全部基文件（部分分区压缩在跨分区移动下会保留旧基文件脏行，已改为全局压缩）；旧版本链接保留。 |
| 并发查询与真实 dbt | `internal/cdc/state.go`（只读快照库）、`internal/cdc/reader.go`、`samples/deps/dbt-concurrent/`、`scripts/build-cdc-dbt-image.sh` | 并发压测通过只读快照库执行真实 `dbt build`；`CreateSnapshotDatabase` 供独立进程读取。 |
| 恢复、配额与故障证据 | `internal/cdc/wal.go`、`cmd/cdcbench/run.go`（`recover`） | 崩溃点覆盖日志落盘后、合并提交后、版本切换后和尾部不完整写入；另有配额耗尽、乱序、删除、跨分区、大批次与重复主键单测。 |

未引入新的重型组件，仍为单进程 Go + DuckDB + SQLite + Parquet。

## 服务端、浏览器与依赖

- 在 Linux VM 使用 git archive 导出的 a4e946d 干净构建镜像，健康接口确认提交号。两个独立容器、独立卷，通过回环端口和 SSH 隧道复验。运行 web 的生产构建、4 项模板测试及 Go 全部测试，分页改动后重新执行 Go 测试。
- 先运行 `node scripts/browser_failure_modes.mjs`。工作空间 503、401、无效令牌和健康检查断网均停留在生产入口，重试成功，演示草稿保持不变。令牌校验成功才进入会话存储。运行 `node scripts/browser_e2e.mjs` 验证空空间、上传、SQL 150、调试、端点发布、MCP 真实调用、匿名拒绝和清空浏览器存储后重载。
- 另一个容器执行 `python scripts/e2e_http.py --fixtures fixtures --phase all`，重启后运行 `--phase after-restart`。首版 150，追加后 175，回滚、吊销和重启复验通过。无权限跨空间返回 403，错误转换无半表，写入 SQL 和外部文件读取被拒绝。浏览器及 API 参数沿用 [自测说明](../../PHASE1_REPORT.md)。
- 独立构建运行 samples/deps 四组容器。dlt 样例从 6 行增至 7 行，dbt 汇总 A 店 175，Toolbox 运行绑定参数样例，go-workflows 中断恢复后第一步仅一次，第二步两次启动。
- [真实 dbt 负载](dbt3.json) 使用 5 万行，纯写 4 秒、并发 15 秒，dbt build 成功 3 次。千万行的独立构建负载是 DuckDB 等价查询，不能套用为真实 dbt 吞吐。
- 收尾时在 Linux VM 对仓库源码（与 `91a3d63` 一致）重跑 `go vet ./...` 与 `go test ./... -count=1`（`internal/api`、`internal/cdc`、`internal/tools` 通过），并在本机运行 `node --test web/tests/tool-sql.test.mjs`（4 项通过）。

## CDC 实测环境与口径

- VM：Debian 13 x86_64，8 vCPU，5.4 GiB 内存，持久磁盘；Docker 容器按括号内限额。
- 构建与运行：`go build -o bench ./cmd/cdcbench`；每档独立目录，主矩阵使用 `--rows 10000000 --dist mixed --partitions 8 --seed 42 --publish-interval 2s --backpressure-mode lossless`。完整参数见各 JSON 的 `config`。所有最终 JSON 已用 `python scripts/check_cdc_reports.py` 逐个核验通过；`preliminary/` 旧短测不在正式核验范围。
- 判定分离：`consistencyOK` 表示无进程错误、未排空超时、逐键对账通过、状态与已发布快照聚合一致、位点等于已接收数、无损模式拒收为 0；`loadTargetMet` 另要求发送达到目标（≥95%）、窗口积压未超 `max(2×batchRows, 2×rate×publishInterval)` 且排空不过慢。该阈值是工程判定，不是生产 SLA。

## 结果矩阵

| 报告 | 容器限额 | 数据/分布 | 施压 | 模式 | 调度 / 接收 / 拒收 / 重试 | 发送 / 应用 / 发布（事件/秒） | 可见 P50 / P95 (ms) | 积压增长 | 排空 (ms) | 对账 | 负载判定 |
| --- | --- | --- | --- | --- | --- | --- | --- | ---: | ---: | --- | --- |
| [long.json](long.json) | 4C/4GiB | 10M/mixed | 1000/s，预热 60s + 1800s | lossless | 1,860,000 / 1,860,000 / 0 / 0 | 1000 / 1001 / 999 | 2613 / 4680 | +1,041 | 2,155 | 通过 | 达标 |
| [steady.json](steady.json) | 3C/2400MiB | 10M/mixed | 2000/s，预热 60s + 600s | lossless | 1,320,000 / 1,320,000 / 0 / 0 | 2000 / 1997 / 1997 | 2816 / 5250 | +1,940 | 1,067 | 通过 | 达标 |
| [mixed.json](mixed.json) | 4C/4GiB | 10M/mixed | 5000/s，60s + 并发查询 15s | lossless | 375,000 / 375,000 / 0 / 0 | 纯写 5000 / 4833 / 4667；并发 5000 / 5333 / 5333 | 纯写 2498 / 4644；并发 2690 / 4341 | 纯写 +20,002；并发 −5,002 | 546 | 通过 | 未达标（纯写缓慢积压 20,002 > 20,000 阈值） |
| [saturation1.json](saturation1.json) / [2](saturation2.json) / [3](saturation3.json) | 4C/4GiB | 10M/mixed | 10000/s，10s ×3 | lossless | 每次 100,000 / 100,000 / 0 / 0 | 9990–9992 / 9000 / 8000（三次一致） | P50 2005–2046；P95 3363–3446 | +19,907～19,925 | 1,817–1,894 | 三次通过 | 三次达标（短窗口，临界） |
| [overloaded.json](overloaded.json) | 4C/4GiB | 10M/mixed | 50000/s，15s | lossy | 750,000 / 750,000 / 0 / 0 | 49970 / 17333 / 17333 | 17872 / 31605 | +489,589 | 31,548 | 通过 | 未达标（持续积压） |
| [over3.json](over3.json) | 2C/1GiB | 12k/mixed | 100000/s，2s | lossy（buffer 100） | 200,000 / 44,450 / 155,550 / 0 | 22165 / 19992 / 0 | 992 / 1933 | +44,349 | 112 | 通过 | 未达标（发生器拒收 77.8%） |
| [pressure3.json](pressure3.json) | 2C/1GiB | 12k/mixed | 20000/s，3s | lossless，WAL 配额 1MiB、段 0.25MB | 52,327（另 7,673 未按时生成）/ 52,327 / 0 / 67 | 16165 / 14665 / 11999 | 538 / 1038 | +12,500 | 720 | 通过 | 未达标（配额背压，无拒收） |
| [dbt3.json](dbt3.json) | 2C/1GiB | 50k/mixed | 1000/s，4s + 并发 15s | lossless + 真实 dbt | 19,000 / 19,000 / 0 / 0 | 并发 1001 / 1073 / 1206 | 并发 1337 / 3393 | −3,081 | 54 | 通过 | 达标（真实 dbt 3 次成功） |
| [rc3.json](rc3.json) | 2C/1GiB | recovery | 4 个故障点 | — | 4/4 verified，子进程均以 137 退出 | — | — | — | — | 全部通过 | — |

补充事实：

- **long（30 分钟连续运行）**：1,000/s 持续 1,860,000 事件，0 拒收/重试，对账通过；可见延迟 P99 5.53s；发布 784 次、`exportCopyAvgMs` 332ms；published 45.1MB / 81 个 Parquet，目录 312MB；累计写 4.82GB（测试集含 WAL 与 DuckDB 主库），WAL 回收 267MB；cgroup 峰值 3.31GiB/4GiB（进程 RSS 2.68GB）。
- **steady（10 分钟，3C/2400MiB）**：2000/s 持续 1,320,000 事件，对账通过；**cgroup 峰值 2,516,590,592 B 对限额 2,516,582,400 B 贴顶**（RSS 2.31GB），未 OOM；改用磁盘目录 + 分页对账后，修复前 /tmp 内存盘上该档 OOM 的现象不再出现；10 分钟累计写 7.50GB。
- **mixed（5,000/s 60s + 并发 15s）**：纯写窗口发布 4667/s 低于发送 5000/s，60s 内积压增长 20,002，刚超过 20,000 阈值，`sustainedBacklog=true`，故 `loadTargetMet=false`；并发 15s 期间发布 5333/s，积压回吐 5,002，排空 546ms。并发查询（15s，0 错误）：SQL 聚合 P95 68.3→467.7ms（+585%），MCP 参数查询 21.3→257.5ms（+1110%），独立构建 63.1→557.7ms（+784%）；cgroup 峰值 2.90GiB，写 765MB。
- **saturation（10,000/s ×3，每次 10s）**：三次均发送 ≈9,990/s、应用 9,000/s、发布 8,000/s、排空 1.82–1.89s、对账通过；三次积压增长 19,907–19,925，低于本档阈值 `2×10000×2s=40,000`，故 `loadTargetMet=true`，但队列峰值 29,911–33,910、排空约 1.9s，说明已处临界区，不能外推为长时稳定档。
- **overloaded（50,000/s 15s，lossy）**：接收侧全部 750,000 条（WAL 摄取与发生器同速，有界 channel 未溢出，拒收 0），但 apply/发布仅 17,333/s，WAL 积压约 50 万条、排空 31.5s，`loadTargetMet=false`；WAL 峰值约 96MiB（未设配额）。与 [over3](over3.json)（buffer 100、100k/s）形成对照：拒收为 155,550，已接收 44,450 条全部落盘发布，分阶段与总计一致。
- **pressure3（WAL 配额 1MiB，段 0.25MB，无损）**：配额触发 6 次 consume 暂停共 2.62s；有界 channel 重试 67 次共 2.13s；接收 52,327 条全部发布，无拒收、无真实丢失；生成器因无损阻塞未在 3s 窗口内产生 7,673 条（`unscheduledEvents`），`loadTargetMet=false`。WAL 峰值 1.11MB（约 1.06MiB，当前批次允许越过 1MiB 软阈值），回收 7.18MB。
- **dbt3（真实 dbt 并发）**：50k 行、1000/s；并发 15s 内 `dbt build` 成功 3 次（P50 4891ms、P95 5212ms；基线单次 4255ms），同时 SQL 聚合 / MCP 参数查询 / 独立构建 P95 分别为 83.6 / 82.4 / 86.7ms（并发 250 / 263 / 243 次，0 错误；基线仅 1 个样本，只作量级参考）。真实 dbt 仅在 5 万行下执行；千万行的 `independent_build` 是 DuckDB 等价负载，不能套用为真实 dbt 吞吐。
- **rc3（故障恢复）**：日志落盘后、合并提交后、版本切换后进程中止和尾部不完整写入 4 点全部 `verified`；Go 测试另覆盖完整帧校验错误、日志段缺失、乱序、删除、跨分区、大批次与重复主键检测。

## 复现方式

Linux 下 `go build -o bench ./cmd/cdcbench`；持久盘挂载到 `/src`，每档独立目录。主矩阵为 4 CPU / 4 GiB。示例：

```sh
./bench run --rows 10000000 --dir /src/long --rate 1000 --warmup 60s --duration 1800s --backpressure-mode lossless --out long.json
./bench run --rows 10000000 --dir /src/mixed --rate 5000 --duration 60s --concurrent-duration 15s --dist mixed --partitions 8 --publish-interval 2s --baseline-samples 8 --out mixed.json
./bench recover --dir /src/rc3 --out rc3.json
python scripts/check_cdc_reports.py docs/reports/phase1-fix/*.json
```

其余参数见各 JSON 的 `config`。压测程序退出码为 0 表示完成对账；容量/背压判定另读 `loadTargetMet` 与 `loadTargetDetail`。

## 未测与已知限制

- 1 亿行未测：VM 总内存 5.4 GiB、容器 4 GiB，10M 行时 cgroup 峰值 2.3–3.3 GiB（2400MiB 档贴顶），需扩容后单独验证，不认生产容量。
- 30 分钟连续运行仅在 1000/s（4C/4G）完成；CDC 协议所述“稳定档 30 分钟”未在 5000/s 跑满（5000/s 仅 60s + 并发 15s，且缓慢积压判未达标）；10,000/s 仅 3×10s 短窗口；2000/s 10 分钟是在 3C/2400MiB 贴顶内存下跑通。
- 真实源端 MySQL/PostgreSQL Binlog/WAL 采集、网络开销与原生恢复未计入（仅从采集输出边界进入压测）。
- 依赖四样例（dbt/dlt/Toolbox/go-workflows）的独立构建结果来自 Codex 复验会话，收尾时未重复构建；真实 dbt 并发压测本身已在本轮重新执行（见 [dbt3.json](dbt3.json)）。
- 浏览器脚本依赖临时安装的 `playwright-core`，未加入项目依赖；`preliminary/` 中短测存在阶段归属偏差，不作正式证据。
- 过载档较高的 WAL 堆积依赖显式磁盘配额控制；未配置 `--wal-quota-mb` 时由存储空间自然限流，生产需配合监控。

## 独立复验 · e9aa4a8

| 验收项 | 结果 | 证据/复现说明 | 验收人/时间 |
| --- | --- | --- | --- |
| 生产模式 401/503/断网不回退原型 | 通过 | `node scripts/browser_failure_modes.mjs`、`browser_e2e.mjs` | Codex · 2026-12-23 |
| CDC 分阶段统计与对账/负载分离判定 | 通过 | `mixed.json`、`overloaded.json`、`over3.json`、`pressure3.json` 等 | Codex · 2026-12-23 |
| 无损背压与 WAL 配额回收 | 通过 | `pressure3.json`、`go test ./internal/cdc` | Codex · 2026-12-23 |
| 稳态/饱和/过载与 30 分钟连续运行 | 容量验证完成 | `long.json`、`steady.json`、`saturation1-3.json` | Codex · 2026-12-23 |
| 真实 dbt 并发与故障恢复 | 通过 | `dbt3.json`、`rc3.json` | Codex · 2026-12-23 |

一期按功能和性能边界验证范围通过，可进入二期。e9aa4a8 仅补充文档与证据。HEAD 在 Linux 容器执行 go test -count=1 ./... 通过，模板测试 4/4 通过。应用镜像 a4e946d 复跑 Chrome 与 HTTP，导入、预览、发布、追加后 GMV 从 150 到 175、回滚、撤销令牌、重启读取和跨空间拒绝均通过。

本轮用 scripts/check_cdc_reports.py 校验本目录 11 份 JSON，其中 long、steady、mixed、overloaded、saturation1–3 的 SHA-256 与 VM 原始文件一致。沿用此前实跑的长测，未重复计时。千万行底表下，目标 1000 条/秒持续 30 分钟、2000 条/秒持续 10 分钟均完成，后者内存接近上限。5000 条/秒混测在纯写阶段积压增加 20002 条，超过 20000 条阈值，最终对账通过但负载未达标。万条档每轮仅 10 秒，实际发布约 8000 条/秒，不能据此承诺持续吞吐。亿行底表和真实源端日志采集仍待验证。
