import { useMemo, useState } from "react";
import {
  ArrowRight,
  ChevronDown,
  ChevronRight,
  FileUp,
  Folder,
  FolderOpen,
  FolderPlus,
  Layers,
  MoreHorizontal,
  Search,
  SquareTerminal,
  Table2,
  Wrench,
} from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Grid, Head, ListItem, useDesk } from "@/components/workbench";
import { makeTool } from "@/lib/query";
import { cn } from "@/lib/utils";
import type { DataAsset } from "@/types/studio";

const ORIGIN_LABEL: Record<DataAsset["origin"], string> = {
  file: "导入表",
  pipeline: "同步表",
  sql_model: "加工表",
  direct: "外部表",
};

const FOLDER_TONE = (name: string) => {
  if (name.startsWith("ODS")) return "text-sky-600 dark:text-sky-400";
  if (name.startsWith("DIM")) return "text-violet-600 dark:text-violet-400";
  if (name.startsWith("DWD")) return "text-teal-600 dark:text-teal-400";
  if (name.startsWith("ADS")) return "text-amber-600 dark:text-amber-400";
  return "text-muted-foreground";
};

export function AssetsPage() {
  const { w, state, dispatch, go, patch } = useDesk();
  const all = w.assets;
  const folders = useMemo(() => {
    const base = w.assetFolders?.length
      ? w.assetFolders
      : ["ODS / 贴源层", "DIM / 维度层", "DWD / 明细层", "ADS / 应用层"];
    const extras = [...new Set(all.map((a) => a.folder).filter((x): x is string => Boolean(x)))].filter(
      (x) => !base.includes(x),
    );
    return [...base, ...extras];
  }, [w.assetFolders, all]);

  const [selectedFolder, setSelectedFolder] = useState<string>("all");
  const [expanded, setExpanded] = useState<string[]>(() => folders);
  const [active, setActive] = useState(state.focus);
  const [q, setQ] = useState("");
  const [origin, setOrigin] = useState("all");
  const [newFolderOpen, setNewFolderOpen] = useState(false);
  const [newFolderName, setNewFolderName] = useState("");

  const a = all.find((x) => x.id === active);
  const m = w.models.find((x) => x.id === a?.modelId);
  const p = w.pipelines.find((x) => x.id === a?.pipelineId);
  const tools = w.tools.filter((t) => t.connectionId === a?.connectionId && t.content.includes(a.name));

  const matches = useMemo(() => {
    const keyword = q.trim().toLowerCase();
    return all.filter((x) => {
      if (selectedFolder !== "all" && (x.folder || "未分类") !== selectedFolder) return false;
      if (origin !== "all" && x.origin !== origin) return false;
      if (!keyword) return true;
      return [x.schema + "." + x.name, x.description, x.folder, ...x.columns.map((c) => c.name)]
        .join(" ")
        .toLowerCase()
        .includes(keyword);
    });
  }, [all, selectedFolder, origin, q]);

  const toggleExpand = (folder: string) => {
    setExpanded((prev) => (prev.includes(folder) ? prev.filter((f) => f !== folder) : [...prev, folder]));
  };

  const createTool = (asset: DataAsset) =>
    dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(asset) });

  const moveAssetToFolder = (assetId: string, folder: string) => {
    patch({ assets: all.map((x) => (x.id === assetId ? { ...x, folder } : x)) });
    toast.success(`已移至目录「${folder}」`);
  };

  const handleAddFolder = () => {
    const trimmed = newFolderName.trim();
    if (!trimmed) return toast.error("请输入目录名称");
    if (folders.includes(trimmed)) return toast.error("目录已存在");
    patch({ assetFolders: [...folders, trimmed] });
    setExpanded((prev) => [...prev, trimmed]);
    setSelectedFolder(trimmed);
    setNewFolderName("");
    setNewFolderOpen(false);
    toast.success(`已创建目录「${trimmed}」`);
  };

  return (
    <>
      <Head
        title="数据资产"
        description="按分层或业务目录管理当前工作空间的导入表、同步表与加工结果（默认存储于 DuckDB）。"
      >
        <Button size="sm" variant="outline" onClick={() => setNewFolderOpen(true)}>
          <FolderPlus />
          新建目录
        </Button>
        <Button size="sm" onClick={() => go("import")}>
          <FileUp />
          导入文件
        </Button>
      </Head>

      <div className="grid min-h-[540px] min-w-0 overflow-hidden rounded-xl border bg-card lg:grid-cols-[240px_minmax(0,1fr)]">
        {/* Left DataWorks-style directory tree */}
        <aside className="flex flex-col border-b bg-muted/15 p-2.5 lg:border-r lg:border-b-0">
          <div className="mb-2 flex items-center justify-between px-2 pt-1">
            <span className="text-[12px] font-semibold text-foreground">资产目录</span>
            <button
              onClick={() => setNewFolderOpen(true)}
              title="新建目录"
              className="rounded p-1 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
            >
              <FolderPlus className="h-3.5 w-3.5" />
            </button>
          </div>

          <button
            onClick={() => setSelectedFolder("all")}
            className={cn(
              "flex h-8 w-full items-center gap-2 rounded-lg px-2 text-left text-[13px] transition-colors",
              selectedFolder === "all"
                ? "bg-teal-600/10 font-medium text-teal-800 dark:text-teal-300"
                : "text-foreground hover:bg-muted",
            )}
          >
            <Layers className="h-3.5 w-3.5 shrink-0" />
            <span className="flex-1 truncate">全部资产</span>
            <span className="text-[12px] text-muted-foreground tabular-nums">{all.length}</span>
          </button>

          <div className="mt-1.5 flex-1 space-y-0.5 overflow-y-auto">
            {folders.map((folder) => {
              const items = all.filter((x) => (x.folder || "ODS / 贴源层") === folder);
              const isOpen = expanded.includes(folder);
              const isActive = selectedFolder === folder;
              return (
                <div key={folder}>
                  <div
                    className={cn(
                      "group flex h-8 items-center gap-1 rounded-lg px-1.5 transition-colors",
                      isActive
                        ? "bg-teal-600/10 text-teal-800 dark:text-teal-300"
                        : "text-foreground hover:bg-muted",
                    )}
                  >
                    <button
                      onClick={() => toggleExpand(folder)}
                      aria-label={isOpen ? `收起 ${folder}` : `展开 ${folder}`}
                      className="rounded p-0.5 text-muted-foreground hover:text-foreground"
                    >
                      {isOpen ? (
                        <ChevronDown className="h-3.5 w-3.5" />
                      ) : (
                        <ChevronRight className="h-3.5 w-3.5" />
                      )}
                    </button>
                    <button
                      onClick={() => setSelectedFolder(folder)}
                      className="flex min-w-0 flex-1 items-center gap-2 text-left text-[13px]"
                    >
                      {isOpen ? (
                        <FolderOpen className={cn("h-3.5 w-3.5 shrink-0", FOLDER_TONE(folder))} />
                      ) : (
                        <Folder className={cn("h-3.5 w-3.5 shrink-0", FOLDER_TONE(folder))} />
                      )}
                      <span className={cn("flex-1 truncate", isActive && "font-medium")}>{folder}</span>
                      <span className="pr-1 text-[12px] text-muted-foreground tabular-nums">
                        {items.length}
                      </span>
                    </button>
                  </div>

                  {isOpen && items.length > 0 && (
                    <div className="ml-4 space-y-0.5 border-l pl-2 py-0.5">
                      {items.map((tbl) => (
                        <button
                          key={tbl.id}
                          onClick={() => setActive(tbl.id)}
                          className={cn(
                            "flex h-7 w-full items-center gap-2 rounded-md px-2 text-left text-[12px] transition-colors hover:bg-muted",
                            active === tbl.id ? "bg-muted font-medium text-foreground" : "text-muted-foreground",
                          )}
                        >
                          <Table2 className="h-3 w-3 shrink-0 text-teal-600/80" />
                          <span className="truncate">{tbl.name}</span>
                        </button>
                      ))}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </aside>

        {/* Right table view */}
        <section className="flex min-w-0 flex-col">
          <div className="flex flex-wrap items-center justify-between gap-2.5 border-b px-4 py-3">
            <div className="flex min-w-0 items-center gap-2">
              <span className="truncate text-[14px] font-semibold">
                {selectedFolder === "all" ? "全部资产" : selectedFolder}
              </span>
              <Badge variant="secondary" className="tabular-nums">
                {matches.length} 张表
              </Badge>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <div className="relative">
                <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                <Input
                  className="w-52 pl-8"
                  placeholder="搜索表名、说明或字段"
                  value={q}
                  onChange={(e) => setQ(e.target.value)}
                />
              </div>
              <Select value={origin} onValueChange={setOrigin}>
                <SelectTrigger className="w-28">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">全部类型</SelectItem>
                  <SelectItem value="file">导入表</SelectItem>
                  <SelectItem value="pipeline">同步表</SelectItem>
                  <SelectItem value="sql_model">加工表</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="flex-1 overflow-x-auto">
            <Table>
              <TableHeader className="bg-muted/30">
                <TableRow className="hover:bg-muted/30">
                  <TableHead>表名</TableHead>
                  <TableHead>目录</TableHead>
                  <TableHead>存储介质</TableHead>
                  <TableHead>类型</TableHead>
                  <TableHead className="text-right">行数</TableHead>
                  <TableHead>最近更新</TableHead>
                  <TableHead className="text-right">操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {matches.map((x) => (
                  <TableRow key={x.id}>
                    <TableCell>
                      <button
                        className="flex min-w-0 items-center gap-2.5 text-left"
                        onClick={() => setActive(x.id)}
                      >
                        <span className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md bg-teal-600/10 text-teal-700 dark:text-teal-300">
                          <Table2 className="h-3.5 w-3.5" />
                        </span>
                        <div className="min-w-0">
                          <div className="truncate font-medium text-foreground hover:underline">{x.name}</div>
                          <div className="max-w-60 truncate text-[12px] text-muted-foreground">
                            {x.description || `${x.schema} · ${x.columns.length} 个字段`}
                          </div>
                        </div>
                      </button>
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline" className="font-normal">
                        {x.folder || "ODS / 贴源层"}
                      </Badge>
                    </TableCell>
                    <TableCell className="text-[12px] text-muted-foreground">
                      {w.connections.find((c) => c.id === x.connectionId)?.name ?? x.storageEngine}
                    </TableCell>
                    <TableCell className="text-[12px] text-muted-foreground">
                      {ORIGIN_LABEL[x.origin]}
                    </TableCell>
                    <TableCell className="text-right tabular-nums text-[12px]">
                      {x.rowCount.toLocaleString()}
                    </TableCell>
                    <TableCell className="text-[12px] text-muted-foreground">{x.freshnessLabel}</TableCell>
                    <TableCell className="text-right">
                      <div className="inline-flex items-center justify-end gap-1">
                        <Button variant="outline" size="xs" onClick={() => setActive(x.id)}>
                          详情
                        </Button>
                        <Button variant="ghost" size="xs" onClick={() => go("sql", x.id)}>
                          SQL 加工
                        </Button>
                        <Button variant="ghost" size="xs" onClick={() => createTool(x)}>
                          建工具
                        </Button>
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <Button variant="ghost" size="icon-xs" aria-label={`${x.name} 更多操作`}>
                              <MoreHorizontal />
                            </Button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end" className="w-44">
                            <DropdownMenuLabel className="text-[12px] text-muted-foreground">
                              {x.name}
                            </DropdownMenuLabel>
                            <DropdownMenuSub>
                              <DropdownMenuSubTrigger className="text-[12px]">
                                移动到目录
                              </DropdownMenuSubTrigger>
                              <DropdownMenuSubContent>
                                {folders.map((folder) => (
                                  <DropdownMenuItem
                                    key={folder}
                                    className="text-[12px]"
                                    onClick={() => moveAssetToFolder(x.id, folder)}
                                  >
                                    {folder}
                                  </DropdownMenuItem>
                                ))}
                              </DropdownMenuSubContent>
                            </DropdownMenuSub>
                            <DropdownMenuSeparator />
                            <DropdownMenuItem
                              className="text-[12px]"
                              onClick={() => go("flows", x.modelId ?? x.id)}
                            >
                              编排工作流
                            </DropdownMenuItem>
                          </DropdownMenuContent>
                        </DropdownMenu>
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>

            {!matches.length && (
              <div className="space-y-3 p-12 text-center">
                <p className="text-[13px] text-muted-foreground">
                  {all.length
                    ? "当前目录或筛选条件下暂无数据表。"
                    : "暂无工作空间资产。导入文件或同步外部表后会出现在这里。"}
                </p>
                {!all.length && (
                  <Button size="sm" variant="outline" onClick={() => go("pipelines")}>
                    前往数据集成
                  </Button>
                )}
              </div>
            )}
          </div>
        </section>
      </div>

      {/* Asset Detail Sheet */}
      <Sheet open={Boolean(a)} onOpenChange={(v) => !v && setActive(undefined)}>
        <SheetContent className="overflow-auto sm:max-w-3xl">
          {a && (
            <div key={a.id}>
              <SheetHeader className="border-b pb-4">
                <SheetTitle className="flex items-center gap-2 text-[16px]">
                  <Table2 className="h-4 w-4 text-teal-600" />
                  {a.schema}.{a.name}
                </SheetTitle>
                <SheetDescription className="text-[12px]">
                  {ORIGIN_LABEL[a.origin]} ·{" "}
                  {w.connections.find((c) => c.id === a.connectionId)?.name ?? a.storageEngine} ·{" "}
                  {a.rowCount.toLocaleString()} 行 · {a.freshnessLabel}
                </SheetDescription>
              </SheetHeader>

              <div className="space-y-4 p-5">
                <div className="grid gap-3 sm:grid-cols-[1fr_180px]">
                  <form
                    className="flex gap-2"
                    onSubmit={(e) => {
                      e.preventDefault();
                      const description = String(new FormData(e.currentTarget).get("description")).trim();
                      patch({ assets: all.map((x) => (x.id === a.id ? { ...x, description } : x)) });
                      toast.success("说明已保存");
                    }}
                  >
                    <Input
                      defaultValue={a.description}
                      name="description"
                      placeholder="填写表的业务说明"
                    />
                    <Button type="submit" size="sm" variant="outline">
                      保存说明
                    </Button>
                  </form>

                  <Select
                    value={a.folder || "ODS / 贴源层"}
                    onValueChange={(folder) => moveAssetToFolder(a.id, folder)}
                  >
                    <SelectTrigger className="w-full">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {folders.map((folder) => (
                        <SelectItem key={folder} value={folder}>
                          {folder}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="flex flex-wrap gap-2">
                  <Button size="sm" variant="outline" onClick={() => go("sql", a.id)}>
                    <SquareTerminal />
                    SQL 加工
                  </Button>
                  <Button size="sm" onClick={() => createTool(a)}>
                    <Wrench />
                    创建工具
                  </Button>
                  <Button size="sm" variant="outline" onClick={() => go("flows", a.modelId ?? a.id)}>
                    编排工作流
                  </Button>
                </div>

                <Tabs defaultValue="rows">
                  <TabsList>
                    <TabsTrigger value="rows">数据预览</TabsTrigger>
                    <TabsTrigger value="schema">字段结构 ({a.columns.length})</TabsTrigger>
                    <TabsTrigger value="lineage">血缘与服务</TabsTrigger>
                  </TabsList>

                  <TabsContent value="rows" className="mt-3">
                    <Grid columns={a.columns} rows={a.sampleRows} />
                  </TabsContent>

                  <TabsContent value="schema" className="mt-3">
                    <div className="overflow-hidden rounded-lg border">
                      <Table>
                        <TableHeader className="bg-muted/30">
                          <TableRow className="hover:bg-muted/30">
                            <TableHead>字段名</TableHead>
                            <TableHead>类型</TableHead>
                            <TableHead>约束</TableHead>
                            <TableHead>说明</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {a.columns.map((c) => (
                            <TableRow key={c.name}>
                              <TableCell className="font-medium">{c.name}</TableCell>
                              <TableCell className="text-[12px] text-muted-foreground">{c.type}</TableCell>
                              <TableCell>
                                {c.primaryKey ? (
                                  <Badge variant="secondary">主键</Badge>
                                ) : c.nullable ? (
                                  <span className="text-[12px] text-muted-foreground">可空</span>
                                ) : (
                                  <span className="text-[12px] text-muted-foreground">非空</span>
                                )}
                              </TableCell>
                              <TableCell className="text-[12px] text-muted-foreground">
                                {c.comment || "—"}
                              </TableCell>
                            </TableRow>
                          ))}
                        </TableBody>
                      </Table>
                    </div>
                  </TabsContent>

                  <TabsContent value="lineage" className="mt-3">
                    <div className="grid gap-3 rounded-lg border bg-muted/15 p-4 md:grid-cols-[1fr_auto_1fr_auto_1fr] md:items-center">
                      <div className="space-y-1.5 rounded-lg border bg-card p-3">
                        <div className="text-[12px] font-medium text-muted-foreground">上游来源</div>
                        {p && (
                          <ListItem
                            onClick={() => {
                              dispatch({ type: "SELECT_PIPELINE", id: p.id });
                              go("pipelines");
                            }}
                          >
                            管道 · {p.name}
                          </ListItem>
                        )}
                        {m?.upstreamAssetIds.map((k) => (
                          <ListItem key={k} onClick={() => setActive(k)}>
                            {all.find((x) => x.id === k)?.name ?? "缺失上游"}
                          </ListItem>
                        ))}
                        {!p && !m?.upstreamAssetIds.length && (
                          <div className="text-[12px] text-muted-foreground">本地导入或根节点</div>
                        )}
                      </div>

                      <ArrowRight className="mx-auto h-4 w-4 text-muted-foreground" />

                      <div className="rounded-lg border border-teal-600/40 bg-teal-600/5 p-3 text-center">
                        <div className="text-[12px] text-teal-700 dark:text-teal-300">当前资产</div>
                        <div className="mt-0.5 text-[13px] font-semibold">{a.name}</div>
                        <div className="mt-0.5 text-[12px] text-muted-foreground tabular-nums">
                          {a.rowCount.toLocaleString()} 行
                        </div>
                      </div>

                      <ArrowRight className="mx-auto h-4 w-4 text-muted-foreground" />

                      <div className="space-y-1.5 rounded-lg border bg-card p-3">
                        <div className="text-[12px] font-medium text-muted-foreground">下游消费</div>
                        {w.models
                          .filter((x) => x.upstreamAssetIds.includes(a.id))
                          .map((x) => (
                            <ListItem key={x.id} onClick={() => go("sql", x.id)}>
                              模型 · {x.name}
                            </ListItem>
                          ))}
                        {tools.map((t) => (
                          <div key={t.id}>
                            <ListItem
                              onClick={() => {
                                dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: t.connectionId });
                                dispatch({ type: "SELECT_TOOL", id: t.id });
                                go("tools");
                              }}
                            >
                              工具 · {t.name}
                            </ListItem>
                          </div>
                        ))}
                        {!w.models.some((x) => x.upstreamAssetIds.includes(a.id)) && !tools.length && (
                          <div className="text-[12px] text-muted-foreground">暂无下游引用</div>
                        )}
                      </div>
                    </div>
                  </TabsContent>
                </Tabs>
              </div>
            </div>
          )}
        </SheetContent>
      </Sheet>

      {/* New Folder Dialog */}
      <Dialog open={newFolderOpen} onOpenChange={setNewFolderOpen}>
        <DialogContent className="sm:max-w-sm">
          <DialogHeader>
            <DialogTitle>新建资产目录</DialogTitle>
            <DialogDescription>参考数仓分层或业务域组织表资产，如「DWS / 汇总层」。</DialogDescription>
          </DialogHeader>
          <Input
            autoFocus
            value={newFolderName}
            placeholder="例如：DWS / 汇总层"
            onChange={(e) => setNewFolderName(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && handleAddFolder()}
          />
          <DialogFooter>
            <Button variant="outline" onClick={() => setNewFolderOpen(false)}>
              取消
            </Button>
            <Button onClick={handleAddFolder}>创建目录</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
