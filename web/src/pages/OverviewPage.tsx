import { FileUp, Database, Workflow, ArrowUpRight, SquareTerminal, Table2, Activity } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Head, useDesk } from "@/components/workbench";
import { statuses } from "@/lib/flows";
export function OverviewPage() {
  const { w, go, dispatch } = useDesk();
  const actions = [
    { icon: FileUp, name: "导入文件", desc: "从 Excel 或 CSV 建表", run: () => go("import") },
    {
      icon: Database,
      name: "连接数据源",
      desc: "直连建工具，或同步数据",
      run: () => go("connections", "new"),
    },
    { icon: SquareTerminal, name: "SQL 开发", desc: "查询资产并生成模型", run: () => go("sql") },
    { icon: Workflow, name: "编排工作流", desc: "组织任务与设置调度", run: () => go("flows") },
  ];
  return (
    <div className="space-y-8">
      <Head title="工作台">
        <span className="sub">{w.name}</span>
      </Head>
      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        {actions.map((x) => (
          <button
            key={x.name}
            onClick={x.run}
            className="group rounded-xl border p-4 text-left hover:border-teal-600/50 hover:bg-muted/30"
          >
            <div className="flex justify-between mb-4">
              <x.icon className="text-teal-600" size={21} />
              <ArrowUpRight size={16} className="text-muted-foreground group-hover:text-teal-600" />
            </div>
            <div className="font-medium">{x.name}</div>
            <div className="sub mt-1">{x.desc}</div>
          </button>
        ))}
      </div>
      <div className="grid lg:grid-cols-[1.6fr_1fr] gap-8">
        <section>
          <Head title="最近运行">
            <Button size="sm" variant="ghost" onClick={() => go("runs")}>
              全部实例 →
            </Button>
          </Head>
          {w.runInstances.slice(0, 6).map((r) => (
            <button key={r.id} className="line w-full hover:bg-muted" onClick={() => go("runs", r.id)}>
              <Activity size={15} />
              <span className="flex-1 truncate text-left">{r.targetName}</span>
              <span className="sub">{r.startedAt}</span>
              <span className={r.status === "failed" ? "text-red-500" : "text-teal-600"}>
                {statuses[r.status]}
              </span>
            </button>
          ))}
          {!w.runInstances.length && <p className="sub">尚无运行记录，直连工具无需同步。</p>}
        </section>
        <section>
          <Head title="数据资产">
            <Button size="sm" variant="ghost" onClick={() => go("assets")}>
              查看全部 →
            </Button>
          </Head>
          {w.assets.slice(0, 5).map((a) => (
            <button key={a.id} className="line w-full hover:bg-muted" onClick={() => go("assets", a.id)}>
              <Table2 size={15} />
              <span className="flex-1 text-left truncate">{a.name}</span>
              <span className="sub">{a.rowCount.toLocaleString()} 行</span>
            </button>
          ))}
          {!w.assets.length && (
            <Button variant="outline" onClick={() => go("tools")}>
              开发直连工具
            </Button>
          )}
        </section>
      </div>
      <div className="flex gap-2 flex-wrap">
        {!!w.dlqRecords.length && (
          <Button variant="outline" onClick={() => go("pipelines")}>
            {w.dlqRecords.length} 条同步异常待处理
          </Button>
        )}
        <Button variant="outline" onClick={() => dispatch({ type: "SET_CHANGE_DRAWER", open: true })}>
          审核 Agent 变更
        </Button>
      </div>
    </div>
  );
}
export function SettingsPage() {
  const { w, dispatch, go } = useDesk();
  return (
    <>
      <Head title="工作空间设置" />
      <div className="line">
        存储档位（模拟）
        {(["L0", "L1", "L2"] as const).map((tier) => (
          <Button
            key={tier}
            variant={w.storageTier === tier ? "default" : "outline"}
            onClick={() =>
              dispatch({
                type: "SET_STORAGE_TIER",
                tier,
                controlPlane: tier === "L0" ? "sqlite" : "postgres",
              })
            }
          >
            {tier}
          </Button>
        ))}
      </div>
      <div className="line">
        <Button variant="outline" onClick={() => go("connections", "storage")}>
          平台存储
        </Button>
        <Button variant="outline" onClick={() => go("agent")}>
          Agent 策略
        </Button>
        <Button variant="outline" onClick={() => go("yaml")}>
          YAML 配置
        </Button>
        <Button variant="outline" onClick={() => go("logs")}>
          审计与日志
        </Button>
      </div>
    </>
  );
}
