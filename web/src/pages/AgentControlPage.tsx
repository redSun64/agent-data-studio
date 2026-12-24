import { useState } from "react";
import { Bot, CheckCircle2, KeyRound, Play, Shield, Sparkles } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { CopyButton, PageHeader } from "@/components/studio-bits";
import { api } from "@/lib/api";
import { useStudio } from "@/lib/store";
import type { AutonomyPolicy } from "@/types/studio";

const POLICIES: { id: AutonomyPolicy; title: string; desc: string; tag: string }[] = [
  { id: "review_required", title: "草稿待审（推荐默认）", desc: "Agent 可探源、建管道/工具草稿与试跑，但所有变更汇总到审核队列，人工确认后应用。", tag: "生产推荐" },
  { id: "safe_auto_apply", title: "受控自动应用", desc: "非破坏性变更（新增草稿、试跑通过的只读工具）可自动应用，删表/重置位点/发布仍需人工。", tag: "内部高效" },
  { id: "sandbox_auto", title: "沙箱全托管", desc: "仅限测试/PoC 空间，Agent 可直接完成全链路建管道与发布。", tag: "仅限沙箱" },
];

const MCP_TOOLS = [
  { group: "发现与引导", items: ["get_workspace_context", "get_guide", "list_connections", "discover_catalog", "describe_table", "sample_rows"] },
  { group: "工作流与模型草稿", items: ["validate_workflow", "dry_run_workflow", "upsert_workflow_draft", "validate_model", "upsert_model_draft", "upsert_tool_draft"] },
  { group: "变更与审计", items: ["submit_change_request", "get_change_diff", "list_change_requests", "list_audit_events", "list_runs", "get_run"] },
];

export function AgentControlPage() {
  const { workspace, dispatch, production, refreshWorkspace } = useStudio();
  const [keyLabel, setKeyLabel] = useState("fde-agent-key");
  const [simRunning, setSimRunning] = useState(false);
  const [simSteps, setSimSteps] = useState<{ label: string; detail: string }[]>([]);

  const origin = typeof window !== "undefined" ? window.location.origin : "http://127.0.0.1:8080";
  const controlMcpJson = JSON.stringify(
    {
      mcpServers: {
        [`ads-control-${workspace.slug}`]: {
          url: `${origin}/control-mcp/${workspace.slug}`,
          headers: { Authorization: "Bearer <WORKSPACE_API_KEY>" },
        },
      },
    },
    null,
    2
  );

  const runSimulation = () => {
    if (simRunning) return;
    if (production) {
      const name = `agent_demo_${Date.now().toString(36)}`;
      if (
        !confirm(
          `将向工作空间「${workspace.slug}」的真实审核队列提交 1 条测试变更申请：\n\n• 目标类型：工作流（workflow）\n• 名称：${name}\n• 内容：只读查询节点 SELECT 1 AS ok（未启用调度）\n• 影响：不会自动创建或发布，需人工审核批准\n\n确定提交？`,
        )
      ) {
        return;
      }
      setSimRunning(true);
      setSimSteps([]);
      void (async () => {
        try {
          const workflow = {
            name,
            description: "Agent 通过 Control MCP 提交的只读查询工作流草稿",
            steps: [
              {
                id: "query-1",
                kind: "query",
                ref: "query",
                label: "只读校验查询",
                parents: [],
                sql: "SELECT 1 AS ok",
              },
            ],
            cron: "0 3 * * *",
            time: "03:00",
            timezone: "Asia/Shanghai",
            enabled: false,
            revision: 0,
          };
          setSimSteps([
            { label: "get_workspace_context", detail: `工作空间 ${workspace.slug} · 自主权=${workspace.autonomyPolicy}` },
            { label: "validate_workflow", detail: "ads.io/v1 DAG、cron、时区与资源引用校验通过" },
            { label: "dry_run_workflow", detail: "Dry-run 通过：1 个只读查询节点" },
          ]);
          const cr = await api.createChangeRequest(workspace.id, {
            title: `新增工作流 ${name}（Control MCP 草稿）`,
            summary: "Agent 提交的只读查询工作流草稿，等待人工审核后才会应用。",
            agentName: "fde-copilot",
            targetType: "workflow",
            action: "create",
            risk: "low",
            proposed: workflow,
          });
          setSimSteps((prev) => [
            ...prev,
            { label: "upsert_workflow_draft", detail: `已写入待审变更 ${String(cr.id || "")}（未发布）` },
          ]);
          await refreshWorkspace(workspace.id);
          toast.success("Agent 草稿已提交至审核队列，批准前不会发布");
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        } finally {
          setSimRunning(false);
        }
      })();
      return;
    }
    const script = [
      { label: "get_workspace_context", detail: `识别引擎 dialect=duckdb · 自主权=${workspace.autonomyPolicy}` },
      { label: "discover_catalog(local_duckdb)", detail: "发现 4 张表：raw_orders, raw_customers, dim_stores, mart_daily_sales" },
      { label: "preview_sql", detail: "生成按大区统计高等级会员复购 SQL 并验证 28 ms 通过" },
      { label: "upsert_tool_draft(query_vip_repurchase_summary)", detail: "已写入声明式 YAML 草稿（0 语法/方言冲突）" },
      { label: "submit_change_request", detail: "已提交至变更审核队列，等待 FDE 确认！" },
    ];
    script.forEach((step, idx) => {
      setTimeout(() => {
        setSimSteps((prev) => [...prev, step]);
        if (idx === script.length - 1) {
          dispatch({
            type: "ADD_CHANGE_REQUEST",
            cr: {
              id: `cr-sim-${Date.now()}`,
              title: "新增工具 query_vip_repurchase_summary（演练生成）",
              summary: "Agent 自动探测 DuckDB 资产并生成带参数绑定的会员复购汇总工具草稿，试跑通过。",
              agentName: "fde-copilot-sim",
              targetType: "tool",
              action: "create",
              risk: "low",
              status: "pending",
              createdAt: "刚刚",
              validationPassed: true,
              validationNotes: ["DuckDB 方言校验通过", "只读 SELECT 且已绑定 :region 参数", "未修改现有线上 Endpoint"],
              dryRunReport: [
                { label: "Dry-run 耗时", value: "28 ms" },
                { label: "预览行数", value: "3 行" },
                { label: "风险等级", value: "低" },
              ],
              yamlBefore: "# (新增资源)",
              yamlAfter: `kind: Tool\nmetadata:\n  name: query_vip_repurchase_summary\n  sourceMode: warehouse\nspec:\n  connection: local_duckdb\n  dialect: duckdb\n  parameters:\n    - name: region\n      type: string\n      default: "华东"`,
              applyKind: "add_simulated_tool",
            },
          });
          setSimRunning(false);
          toast.success("演练完成！Agent 已提交新变更至审核队列");
        }
      }, (idx + 1) * 520);
    });
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title="AI 协同与 Control MCP"
        description="Agent-First 核心入口：UI 与 Agent 共享同一份 Spec 与校验引擎；通过自主权策略平衡全自动效率与安全门禁。"
        actions={
          <Button
            size="sm"
            variant={production ? "outline" : "default"}
            className="gap-1.5"
            onClick={runSimulation}
            disabled={simRunning}
          >
            <Play className="h-3.5 w-3.5" />
            {simRunning ? "提交中…" : production ? "发送连通性测试申请" : "演练 Agent 自动建草稿"}
          </Button>
        }
      />

      {simSteps.length > 0 && (
        <Card className="border-emerald-500/30 bg-emerald-500/5">
          <CardHeader className="pb-2 flex flex-row items-center justify-between">
            <CardTitle className="flex items-center gap-2 text-xs font-semibold">
              <Sparkles className="h-3.5 w-3.5 text-emerald-600" />
              Control MCP 执行回执
            </CardTitle>
            {!simRunning && (
              <Button size="sm" variant="outline" className="h-7 text-2xs" onClick={() => dispatch({ type: "SET_CHANGE_DRAWER", open: true })}>
                打开审核队列批准
              </Button>
            )}
          </CardHeader>
          <CardContent className="space-y-1.5">
            {simSteps.map((s) => (
              <div key={s.label} className="flex items-start gap-2 text-2xs">
                <CheckCircle2 className="mt-0.5 h-3.5 w-3.5 shrink-0 text-emerald-500" />
                <div>
                  <span className="font-mono font-medium">{s.label}</span>
                  <span className="ml-2 text-muted-foreground">{s.detail}</span>
                </div>
              </div>
            ))}
          </CardContent>
        </Card>
      )}

      {/* Autonomy Policy */}
      <div className="space-y-2.5">
        <div className="flex items-center gap-1.5 text-xs font-semibold">
          <Shield className="h-4 w-4" /> 工作空间自主权策略（Autonomy Policy）
        </div>
        <div className="grid gap-3 md:grid-cols-3">
          {POLICIES.map((p) => {
            const active = workspace.autonomyPolicy === p.id;
            return (
              <button
                key={p.id}
                onClick={() => {
                  dispatch({ type: "SET_AUTONOMY_POLICY", policy: p.id });
                  if (!production) toast.success(`自主权策略已切换为：${p.title}`);
                }}
                className={`rounded-lg border p-4 text-left transition-colors ${
                  active ? "border-primary bg-muted/45" : "hover:bg-muted/25"
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold">{p.title}</span>
                  <Badge variant={active ? "default" : "outline"} className="text-3xs">{p.tag}</Badge>
                </div>
                <p className="mt-1.5 text-2xs leading-relaxed text-muted-foreground">{p.desc}</p>
              </button>
            );
          })}
        </div>
      </div>

      {/* Control MCP Connection + API Key */}
      <div className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader className="pb-3 flex flex-row items-center justify-between">
            <div>
              <CardTitle className="flex items-center gap-2 text-sm">
                <Bot className="h-4 w-4" /> 接入 Control MCP
              </CardTitle>
              <CardDescription className="text-2xs">给 Claude Code / Codex / Agent 内部助手使用</CardDescription>
            </div>
            <CopyButton text={controlMcpJson} label="复制 JSON" size="xs" />
          </CardHeader>
          <CardContent className="space-y-3">
            <pre className="overflow-x-auto rounded-md border bg-muted/35 p-3 font-mono text-3xs leading-relaxed">
              {controlMcpJson}
            </pre>
            <div className="text-2xs text-muted-foreground">
              内置 <span className="font-mono text-foreground">get_guide</span> 与{" "}
              <span className="font-mono text-foreground">SKILL.md</span>：连接即自动教会 Agent
              「先探源 → 判别直连或 CDC → dry_run 校验 → 提交变更申请」工作流。
            </div>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="flex items-center gap-2 text-sm">
              <KeyRound className="h-4 w-4" /> Workspace Control API Key
            </CardTitle>
            <CardDescription className="text-2xs">与业务 Endpoint Token 物理分离，永不暴露源库密码</CardDescription>
          </CardHeader>
          <CardContent className="space-y-3">
            <div className="flex gap-2">
              <Input value={keyLabel} onChange={(e) => setKeyLabel(e.target.value)} className="h-8 text-xs" placeholder="Key 备注" />
              <Button
                size="sm"
                className="h-8"
                onClick={() => {
                  dispatch({
                    type: "ISSUE_API_KEY",
                    label: keyLabel || "agent-key",
                    scopes: ["catalog:read", "pipeline:draft", "tool:draft", "dry_run"],
                  });
                  if (!production) toast.success(`已签发 Control Key：${keyLabel}`);
                }}
              >
                生成 Key
              </Button>
            </div>
            <div className="divide-y rounded-md border">
              {workspace.apiKeys.length === 0 ? (
                <div className="p-4 text-center text-2xs text-muted-foreground">暂无 Control API Key</div>
              ) : (
                workspace.apiKeys.map((k) => (
                  <div key={k.id} className="flex items-center justify-between gap-2 px-3 py-2 text-2xs">
                    <div className="min-w-0">
                      <div className="flex items-center gap-2">
                        <span className={k.revoked ? "line-through text-muted-foreground" : "font-medium"}>{k.label}</span>
                        <code className="font-mono text-3xs text-muted-foreground">{k.prefix}</code>
                      </div>
                      <div className="mt-0.5 font-mono text-3xs text-muted-foreground">{k.scopes.join(" · ")}</div>
                    </div>
                    {k.revoked ? (
                      <Badge variant="outline" className="text-3xs">已撤销</Badge>
                    ) : (
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-6 text-3xs text-muted-foreground hover:text-destructive"
                        onClick={() => dispatch({ type: "REVOKE_API_KEY", keyId: k.id })}
                      >
                        撤销
                      </Button>
                    )}
                  </div>
                ))
              )}
            </div>
          </CardContent>
        </Card>
      </div>

      {/* Tool Catalog */}
      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-sm">Control MCP 工具面清单（正交 · 渐进发现 · 结构化报错）</CardTitle>
        </CardHeader>
        <CardContent className="grid gap-3 md:grid-cols-2">
          {MCP_TOOLS.map((g) => (
            <div key={g.group} className="rounded-md border p-3 space-y-2">
              <div className="text-2xs font-semibold">{g.group}</div>
              <div className="flex flex-wrap gap-1.5">
                {g.items.map((name) => (
                  <Badge key={name} variant="secondary" className="font-mono text-3xs font-normal">
                    {name}
                  </Badge>
                ))}
              </div>
            </div>
          ))}
        </CardContent>
      </Card>
    </div>
  );
}
