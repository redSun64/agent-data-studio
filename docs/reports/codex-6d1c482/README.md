# 一期独立验收 · 6d1c482

结论为主链通过，整期待修复。实现 5a84cc9，文档 6d1c482。此结论保留 DeepSeek 自测记录。

## 复现与通过项

- 使用 Linux VM 从 HEAD 构建。Dockerfile 首次安装 ca-certificates 失败，同命令重试成功。健康接口确认生产模式及提交 6d1c482。Go 1.25 容器运行 go test -count=1 ./...，api、cdc、tools 通过。Web 生产构建及 4 项条件模板测试通过。
- 按 [自测报告](../../PHASE1_REPORT.md) 在两个全新容器分别运行 scripts/browser_e2e.mjs 和 scripts/e2e_http.py --fixtures fixtures --phase all，重启后再跑 --phase after-restart。空空间、CSV、SQL 150、工具调试、真实 MCP、追加 175、版本回滚、撤销 401、跨空间 403、错误类型原子回滚、清空浏览器存储后重载通过。另用同提交 embedweb 二进制测试 openpyxl 生成的两列工作簿，预览 200、导入 201。
- [恢复报告](recovery.json) 的日志落盘、合并提交、版本切换后中断及日志尾损坏均通过。

## 阻断项与复验条件

1. web/src/lib/store.tsx 1329–1347。Go 托管页面保持 /api/health 正常，用 Playwright 拦截 **/api/workspaces* 返回 503，刷新出现「零售运营数据空间」「本地原型」。生产入口需显式固定模式，鉴权失败引导认证，服务异常展示错误和重试。补 401、503、健康检查断网测试，均不得加载演示空间、模拟写入或覆盖本地草稿。
2. cmd/cdcbench/main.go 390–391、544–545、636。队列满直接丢弃，分阶段 droppedEvents 固定为零，总 backpressured 复用总丢弃计数。[过载档](r50000.json) 生成 749999，接收及入日志 138501，拒收 611498，verifyOK 只覆盖接收部分。区分发生器拒收、阻塞重试与已接收后丢失，逐阶段报告并核对总数。分开标记对账通过和负载达标。另测无损背压模式，证明未接收事件可重试且位点不跳过缺口。
3. 按 [一期压测协议](../../CDC.md) 补稳态、饱和边界重复和持续运行，增加真实 dbt 并发、磁盘配额、跨分区、乱序及大事务故障证据。亿行按资源条件另测。暂不认定生产容量。

## 实测数据

使用 cmd/cdcbench run，千万行、mixed、seed 42、8 分区、2 秒发布、基线 5 样本。独立目录，完整参数见各 JSON 的 config。共享 VM 有其他负载，短测用来定位瓶颈。

- [混合档](mixed.json) 4 CPU / 4 GiB，5000/s 纯写 60 秒、并发 15 秒。发布 4667 → 3296/s，事件可见 P95 5.83 → 10.24 秒，排空 6.68 秒，无拒收，对账通过。SQL 聚合 P95 56 → 190 ms，参数查询 13 → 138 ms。参数查询为基准程序内部负载，构建为 DuckDB 等价负载。
- [低资源档](r5000.json) 和过载档 3 CPU / 2400 MiB，各 15 秒，目标 5000 和 50000/s。独立测试不覆盖真实 Binlog/WAL、亿行和持续容量。dbt、dlt、Toolbox、go-workflows 样例本次仅查阅自测材料，未独立复跑。
