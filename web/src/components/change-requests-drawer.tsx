import { Bot, CheckCircle2, ShieldAlert, XCircle, Check } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { useStudio } from "@/lib/store";

export function ChangeRequestsDrawer() {
  const { state, workspace, dispatch, production } = useStudio();
  const pending = workspace.changeRequests.filter((c) => c.status === "pending");
  const history = workspace.changeRequests.filter((c) => c.status !== "pending");

  const handleDecision = (id: string, decision: "approved" | "rejected", title: string) => {
    dispatch({ type: "REVIEW_CHANGE_REQUEST", id, decision });
    if (!production) {
      if (decision === "approved") {
        toast.success(`已批准并应用：${title}`);
      } else {
        toast.info(`已驳回：${title}`);
      }
    }
  };

  return (
    <Sheet open={state.changeDrawerOpen} onOpenChange={(open) => dispatch({ type: "SET_CHANGE_DRAWER", open })}>
      <SheetContent className="w-full sm:max-w-2xl flex flex-col p-0">
        <SheetHeader className="border-b px-6 py-4">
          <SheetTitle className="flex items-center gap-2">
            <Bot className="h-4 w-4" />
            Agent 变更审核队列
            <Badge variant={pending.length ? "default" : "secondary"} className="tabular-nums">
              {pending.length} 待审
            </Badge>
          </SheetTitle>
          <SheetDescription>
            通过 Control MCP 提交的所有管道与工具草稿均在此进行 Diff、Dry-run 校验与人工确认。
          </SheetDescription>
        </SheetHeader>
        <ScrollArea className="flex-1 px-6 py-4">
          <div className="space-y-4">
            {pending.length === 0 && (
              <div className="rounded-lg border border-dashed p-8 text-center text-xs text-muted-foreground">
                {production
                  ? "当前没有待审核的 Agent 变更。可前往「AI 协同」页提交 Agent 草稿，或通过 Control MCP 提交变更申请。"
                  : "当前没有待审核的 Agent 变更。可前往「AI 协同」页点击「演练 Agent 流程」生成一条示例变更。"}
              </div>
            )}
            {pending.map((cr) => (
              <div key={cr.id} className="rounded-lg border bg-card p-4 space-y-3">
                <div className="flex items-start justify-between gap-3">
                  <div className="space-y-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge variant="outline" className="font-mono text-3xs">{cr.targetType}</Badge>
                      <Badge
                        variant="outline"
                        className={
                          cr.risk === "low"
                            ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300 text-3xs"
                            : "border-amber-500/30 bg-amber-500/10 text-amber-700 dark:text-amber-300 text-3xs"
                        }
                      >
                        {cr.risk === "low" ? "低风险" : cr.risk === "medium" ? "中风险" : "高风险"}
                      </Badge>
                      <span className="font-mono text-3xs text-muted-foreground">by {cr.agentName} · {cr.createdAt}</span>
                    </div>
                    <h3 className="text-sm font-semibold">{cr.title}</h3>
                    <p className="text-xs text-muted-foreground leading-relaxed">{cr.summary}</p>
                  </div>
                </div>

                <div className="grid gap-2 sm:grid-cols-3">
                  {cr.dryRunReport.map((item) => (
                    <div key={item.label} className="rounded-md border bg-muted/40 px-2.5 py-2">
                      <div className="text-3xs text-muted-foreground">{item.label}</div>
                      <div className="font-mono text-xs font-medium tabular-nums">{item.value}</div>
                    </div>
                  ))}
                </div>

                <div className="space-y-1">
                  <div className="text-3xs font-medium text-muted-foreground">预检结果</div>
                  <div className="flex flex-wrap gap-x-4 gap-y-1">
                    {cr.validationNotes.map((n) => (
                      <span key={n} className="inline-flex items-center gap-1 text-2xs text-foreground">
                        {cr.validationPassed ? (
                          <CheckCircle2 className="h-3.5 w-3.5 text-emerald-500 shrink-0" />
                        ) : (
                          <ShieldAlert className="h-3.5 w-3.5 text-amber-500 shrink-0" />
                        )}
                        {n}
                      </span>
                    ))}
                  </div>
                </div>

                <div className="grid gap-2 sm:grid-cols-2">
                  <div className="rounded-md border bg-muted/30 p-2.5">
                    <div className="mb-1 font-mono text-3xs text-muted-foreground">- 变更前</div>
                    <pre className="overflow-x-auto font-mono text-3xs leading-relaxed text-muted-foreground">{cr.yamlBefore}</pre>
                  </div>
                  <div className="rounded-md border border-emerald-500/25 bg-emerald-500/5 p-2.5">
                    <div className="mb-1 font-mono text-3xs text-emerald-700 dark:text-emerald-300">+ 变更后</div>
                    <pre className="overflow-x-auto font-mono text-3xs leading-relaxed text-foreground">{cr.yamlAfter}</pre>
                  </div>
                </div>

                <div className="flex items-center justify-end gap-2 pt-1">
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => handleDecision(cr.id, "rejected", cr.title)}
                  >
                    <XCircle className="mr-1.5 h-3.5 w-3.5" />
                    驳回
                  </Button>
                  <Button
                    size="sm"
                    onClick={() => handleDecision(cr.id, "approved", cr.title)}
                  >
                    <Check className="mr-1.5 h-3.5 w-3.5" />
                    批准并应用草稿
                  </Button>
                </div>
              </div>
            ))}

            {history.length > 0 && (
              <div className="space-y-2 pt-2">
                <div className="text-2xs font-medium text-muted-foreground">已处理记录</div>
                {history.map((cr) => (
                  <div key={cr.id} className="flex items-center justify-between rounded-md border px-3 py-2 text-xs">
                    <div className="space-y-0.5">
                      <div className="font-medium">{cr.title}</div>
                      <div className="font-mono text-3xs text-muted-foreground">{cr.agentName} · {cr.createdAt}</div>
                    </div>
                    <Badge variant={cr.status === "approved" ? "secondary" : "outline"}>
                      {cr.status === "approved" ? "已批准" : "已驳回"}
                    </Badge>
                  </div>
                ))}
              </div>
            )}
          </div>
        </ScrollArea>
      </SheetContent>
    </Sheet>
  );
}
