import { useState } from "react";
import { toast } from "sonner";
import { Plus, Play, Trash2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Checkbox } from "@/components/ui/checkbox";
import { Textarea } from "@/components/ui/textarea";
import { Graph } from "@/components/flow-graph";
import { Head, ListItem, useDesk } from "@/components/workbench";
import { execute, options, labels, layout, suggest, validate } from "@/lib/flows";
import { id, today } from "@/lib/query";
import type { Flow, Step } from "@/types/studio";
export function FlowPage() {
  const { w, state, go, patch } = useDesk(),
    flows = w.flows ?? [];
  const [f, set] = useState<Flow>(
    () =>
      w.runInstances.find((x) => x.id === state.focus)?.flow ??
      flows.find((x) => x.id === state.focus) ??
      flows.find((x) => x.steps.some((s) => s.kind === "model" && s.ref === state.focus)) ??
      ((!state.focus && flows[0]) || suggest(w, state.focus ?? w.models[0]?.id)),
  );
  const [active, select] = useState(""),
    [busy, wait] = useState(false),
    [date, pick] = useState(f.steps.some((s) => s.ref.startsWith("mdl-")) ? "2026-12-21" : today()),
    [dirty, mark] = useState(false);
  const node = f.steps.find((s) => s.id === active);
  function update(v: Partial<Flow>) {
    set({ ...f, ...v });
    mark(true);
  }
  function change(steps: Step[]) {
    try {
      layout(steps);
      update({ steps });
    } catch (e) {
      toast.error(String(e));
    }
  }
  function modify(v: Partial<Step>) {
    change(f.steps.map((s) => (s === node ? { ...s, ...v } : s)));
  }
  function switchFlow(next: Flow) {
    if (dirty && !confirm("放弃未保存的工作流修改？")) return;
    set(next);
    pick(next.steps.some((s) => s.ref.startsWith("mdl-")) ? "2026-12-21" : today());
    select("");
    mark(false);
  }
  function save(publish = false) {
    try {
      validate(w, f);
      if (flows.some((x) => x.id !== f.id && x.name === f.name))
        throw Error("已存在同名工作流，请更名或打开已有工作流");
      if (!f.time) throw Error("请选择调度时间");
      const next = { ...f, revision: f.revision + 1, enabled: publish };
      patch({ flows: [next, ...flows.filter((x) => x.id !== f.id)] });
      set(next);
      mark(false);
      toast.success(publish ? "已启用模拟调度" : "已保存，调度未启用");
    } catch (e) {
      toast.error(String(e));
    }
  }
  async function test() {
    wait(true);
    try {
      const { run, assets } = await execute(w, f, date);
      patch({ assets, runInstances: [run, ...w.runInstances] });
      go("runs", run.id);
    } catch (e) {
      toast.error(String(e));
    } finally {
      wait(false);
    }
  }
  const choices = options(w);
  return (
    <>
      <Head title="工作流">
        <Button size="sm" variant="outline" onClick={() => switchFlow(suggest(w))}>
          <Plus />
          新建
        </Button>
        <Button size="sm" variant="outline" disabled={busy || !date} onClick={test}>
          <Play />
          试运行
        </Button>
        <Button size="sm" variant="outline" onClick={() => save()}>
          {f.enabled ? "保存并停调" : "保存草稿"}
        </Button>
        <Button size="sm" onClick={() => save(true)}>
          发布调度
        </Button>
      </Head>
      <div className="desk workflow">
        <aside>
          <h3>已保存</h3>
          {flows.map((x) => (
            <ListItem active={x.id === f.id} key={x.id} onClick={() => switchFlow(x)}>
              {x.name}
            </ListItem>
          ))}
          {Object.entries(labels).map(([k, label]) => (
            <section key={k}>
              <h3>{label}</h3>
              {choices
                .filter((x) => x.kind === k)
                .map((x) => (
                  <ListItem
                    key={x.ref}
                    onClick={() => {
                      const key = id();
                      change(
                        layout([
                          ...f.steps,
                          {
                            ...x,
                            id: key,
                            parents: node ? [node.id] : [],
                            x: 0,
                            y: 0,
                            min: 1,
                            sql: x.kind === "query" ? "SELECT 1" : undefined,
                          },
                        ]),
                      );
                      select(key);
                    }}
                  >
                    <Plus />
                    <span className="truncate">{x.label}</span>
                  </ListItem>
                ))}
            </section>
          ))}
        </aside>
        <article className="space-y-3">
          <div className="flex items-center gap-2">
            <Input
              aria-label="工作流名称"
              value={f.name}
              onChange={(e) => update({ name: e.target.value })}
            />
            <span className="sub shrink-0">{dirty ? "未保存" : f.enabled ? "已启用" : "草稿"}</span>
            <Button size="sm" variant="outline" onClick={() => change(layout(f.steps))}>
              自动布局
            </Button>
          </div>
          <div className="h-[44vh] min-h-72">
            <Graph
              steps={f.steps}
              active={active}
              select={(key) => select(key === active ? "" : key)}
              change={change}
            />
          </div>
          <p className="sub">从左侧添加节点，默认接在选中节点后。拖动圆点连线，双击连线移除。</p>
          <div className="flex flex-wrap items-center gap-3">
            <label>
              每日调度
              <Input type="time" value={f.time} onChange={(e) => update({ time: e.target.value })} />
            </label>
            <label>
              试跑业务日
              <Input type="date" value={date} onChange={(e) => pick(e.target.value)} />
            </label>
            <Button size="sm" variant="outline" onClick={() => go("schedule")}>
              调度任务
            </Button>
          </div>
          {node && (
            <div className="border-t pt-3 space-y-3">
              <div className="flex gap-2 items-center">
                <strong>
                  {labels[node.kind]} · {node.label}
                </strong>
                {node.kind === "model" && (
                  <Button size="sm" variant="outline" onClick={() => go("sql", node.ref)}>
                    编辑模型
                  </Button>
                )}
                {node.kind === "ready" && <span className="sub">资产存在，CDC 运行且延迟 ≤ 60 秒</span>}
                {node.kind === "check" && (
                  <label>
                    最少行数
                    <Input
                      type="number"
                      min={0}
                      value={node.min}
                      onChange={(e) => modify({ min: Math.max(0, +e.target.value) })}
                    />
                  </label>
                )}
                <Button
                  size="sm"
                  variant="ghost"
                  className="ml-auto"
                  onClick={() => {
                    change(
                      f.steps
                        .filter((x) => x !== node)
                        .map((x) => ({ ...x, parents: x.parents.filter((k) => k !== node.id) })),
                    );
                    select("");
                  }}
                >
                  <Trash2 />
                  移除
                </Button>
              </div>
              {node.kind === "query" && (
                <Textarea value={node.sql} onChange={(e) => modify({ sql: e.target.value })} />
              )}
              <div className="flex flex-wrap gap-3 items-center">
                上游{" "}
                {f.steps
                  .filter((x) => x !== node)
                  .map((x) => (
                    <label className="flex items-center gap-1" key={x.id}>
                      <Checkbox
                        checked={node.parents.includes(x.id)}
                        onCheckedChange={(v) =>
                          modify({
                            parents: v ? [...node.parents, x.id] : node.parents.filter((k) => k !== x.id),
                          })
                        }
                      />
                      {x.label}
                    </label>
                  ))}
              </div>
            </div>
          )}
        </article>
      </div>
    </>
  );
}
