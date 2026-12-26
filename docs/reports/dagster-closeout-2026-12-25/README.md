# Dagster 重构收尾验收记录（2026-12-25）

## 交付基线

- 代码与最终镜像构建提交：`5d8df0c14b6a45456f6c47b94678666d3dffd56d`
- 文档补充提交：`66b43ce`、`c39119f`
- `ads-studio:local`：`sha256:d5e9fbb5236c709b94f41a83931e6d90fd242b2cbe9d97494e653b604e8874bc`
- `ads-dagster:local`：`sha256:968ae88de5f0a06cc79f5d0214e996eba75bb58c4a82938b406803dd686c7b7d`
- `postgres:18-alpine`：`sha256:10a5c69a83035ab5239f5620d708520e8b28f5aa1f2b20143e6024532edadfb5`

最终镜像的 `/api/health` 返回 `commit=5d8df0c14b6a45456f6c47b94678666d3dffd56d`。

## 最终构建已通过

| 项目 | 结果 |
|---|---|
| P0-01 `scripts/dagster_review/dispatch.py` | 通过：重启后同键重放复用原 Run，无重复派发/账本 |
| P0-02 `scripts/dagster_review/faults.py` 八项 | candidate/final/sync/model/dispatch/drop/same/conflict 全部通过 |
| `scripts/dagster_review/check_06.py` | 通过（含 JSON 原始证据加强校验） |
| P1 `scripts/dagster_review/trial.py` | 通过：08:00/09:00 两个真实窗口分别 2 行/1 行，正式资产与水位不变 |
| D1–D8 | 两轮独立空卷均 `FAILED: []` |
| R01–R04 | 两轮独立空卷均 `FAILED: []` |
| `scripts/dagster_review/daily.py` | T-1 与 T+0 自动调度及下游绑定通过 |
| `scripts/dagster_review/cold_start.py --serial 2 --pairs 1` | 4/4 独立空卷 `exit=0 PASS` |
| `scripts/verify_dagster_e2e.py` | 最终持久栈 `SUMMARY: failures=0` |
| Go | `go test ./... -count=1`、`go vet ./...` 通过 |
| Frontend | `pnpm build`（tsc + vite）通过；`node --test tests/tool-sql.test.mjs` 4/4 |
| Browser | Chrome/Playwright 工作流、13:00 隔离试跑、数据目录、调度页；试跑 HTTP 200、两节点成功、无页面异常 |
| MCP | 当前 `v1.1.0` `tools/call` 返回 4/1200；固定旧快照 `v1.2.0` 返回 777/777，同时 Studio 当前 SQL 为 4/1200 |

## 关键实现

- 迁移 `0020_dagster_dispatch_recovery.sql`：手动请求 `release_id/plan_json`、分组 Run Link、真实 Dagster attempt 账本。
- `LaunchManualRun` 在派发前持久化完整分组计划；`ReconcileAll` 按 `ads/launch_key` 找回已派发 Run，补链接与响应，同键复用、异参 409。
- sync 故障在实际 DuckLake 写入后、COMMIT 前挂起并落 marker；dbt 故障在真实子进程 `NodeStart` 期间挂起；测试故障只注入首次业务尝试。
- `RunDAGTrial` 真正解析并传递 `logicalPeriod`；`RunContext`、dlt 过滤变量和 dbt `--vars` 增加周期及窗口。
- `ReconcileAll` 在 loaded/active/全部 Schedule 状态一致后才标记 active；Schedule 与 Sensor 共用暂停窗口。
- `dagster_execution_attempts` 与业务执行账本分离；重试复用已提交结果时仍记录新 Run 尝试。

## 未完成 / 未签收

- 严格场景 03 双周期：本轮未在最终构建上重跑。用户明确不等待两小时自然时钟；受控时钟试验未纳入交付。
- R05–R11、N02–N07 的全量实机矩阵。
- 场景 01/02/04/05/07/08 的完整浏览器逐项走查。

这些项目保留在 [TODO](../../TODO.md) 与 [CURRENT_HANDOFF](../../CURRENT_HANDOFF.md) 中；历史通过记录不替代本轮最终构建复测，不能宣布八项全部通过。

## 原始证据

脱敏证据包（不在 Git 中，避免提交原始运行附件）：

`E:\agent-home\ads-evidence\dagster-closeout-2026-12-25-evidence.zip`

包含 `faults.csv` 与 44 个故障原始证据、D1–D8/R01–R04 两轮日志、daily/cold_start/端到端日志、浏览器截图、MCP 当前与固定旧版本调用、构建与提交日志。
