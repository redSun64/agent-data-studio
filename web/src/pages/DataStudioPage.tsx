import { useEffect, useMemo, useRef, useState } from "react";
import {
  ArrowRight,
  ChevronDown,
  ChevronRight,
  FileCode2,
  FileUp,
  Folder,
  FolderOpen,
  FolderPlus,
  KeyRound,
  Layers,
  Link2,
  Pencil,
  Play,
  Plus,
  Save,
  Search,
  Sparkles,
  SquareTerminal,
  Table2,
  Trash2,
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
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { CodeEditor } from "@/components/code-editor";
import { DbIcon } from "@/components/db-icon";
import { ImpactDialog, type ImpactResponse } from "@/components/impact-dialog";
import { AssetProvenanceBar } from "@/components/asset-provenance-bar";
import { TaskScheduleDialog } from "@/components/task-schedule-dialog";
import { Grid, Head, ListItem, Pick, useDesk } from "@/components/workbench";
import {
  catalog,
  id,
  makeTool,
  output,
  query,
  quote,
  table,
  validName,
  type Result,
} from "@/lib/query";
import { cn } from "@/lib/utils";
import { useStudio } from "@/lib/store";
import { todayInTimezone } from "@/lib/schedule";
import { api } from "@/lib/api";
import type { DataAsset, ModelTest, SqlModel } from "@/types/studio";

export type StudioMode = "catalog" | "sql" | "models";

const UNGROUPED_KEY = "__none__";
const UNGROUPED_LABEL = "未分组";

const ORIGIN_LABEL: Record<DataAsset["origin"], string> = {
  file: "导入表",
  pipeline: "同步表",
  sql_model: "加工表",
  direct: "外部表",
};

const MATERIALIZATION_OPTIONS: [string, string][] = [
  ["table", "数据表"],
  ["view", "视图"],
  ["incremental", "增量表"],
];

export function DataStudioPage({ mode }: { mode: StudioMode }) {
  const { w, go, dispatch, state, patch, isCurrent } = useDesk();
  const { production, refreshWorkspace } = useStudio();
  const all = catalog(w);
  const allAssets = w.assets;
  const defaultStore = w.connections.find((x) => x.isDefaultDestination);
  const isModels = mode === "models";
  const isSql = mode === "sql";
  const isCatalog = mode === "catalog";

  const firstModel = isModels
    ? (w.models.find((m) => m.id === state.focus) ?? w.models[0])
    : undefined;
  const firstAsset = all.find((a) => a.id === state.focus);
  const initialBase = firstAsset ?? allAssets[0];
  const initialSql = (a?: DataAsset) => (a ? "SELECT *\nFROM " + table(a) : "SELECT 1 AS value");

  const folders = useMemo(() => {
    const base = w.assetFolders ?? [];
    const extras = [
      ...allAssets.map((a) => a.folder),
      ...w.models.map((m) => m.folder),
    ].filter((x): x is string => Boolean(x) && !base.includes(x!));
    return [...new Set([...base, ...extras])];
  }, [w.assetFolders, allAssets, w.models]);

  const folderOptions = useMemo(
    (): [string, string][] => [[UNGROUPED_KEY, UNGROUPED_LABEL], ...folders.map((f): [string, string] => [f, f])],
    [folders],
  );

  const [openedAssetId, setOpenedAssetId] = useState<string | undefined>(() => {
    if (!isCatalog) return undefined;
    if (state.focus && all.some((a) => a.id === state.focus)) return state.focus;
    return all[0]?.id;
  });
  const [openFolders, setOpenFolders] = useState<string[]>(() => [
    ...folders,
    UNGROUPED_KEY,
    "main",
    "public",
    "erp_core",
    "MDM",
  ]);
  const [openTables, setOpenTables] = useState<string[]>([]);
  const [newFolderOpen, setNewFolderOpen] = useState(false);
  const [newFolderName, setNewFolderName] = useState("");
  const [scheduleModelOpen, setScheduleModelOpen] = useState(false);
  const [impactTarget, setImpactTarget] = useState<{
    action: "delete" | "update";
    modelId: string;
    modelName: string;
    payload?: Record<string, unknown>;
  } | null>(null);
  const [impactData, setImpactData] = useState<ImpactResponse | null>(null);
  const [impactLoading, setImpactLoading] = useState(false);
  const [folderDialogMode, setFolderDialogMode] = useState<"create" | "rename">("create");
  const [renamingFolder, setRenamingFolder] = useState("");

  // SQL / model editor state
  const [sql, write] = useState(firstModel?.sql ?? initialSql(initialBase));
  const [model, edit] = useState<SqlModel | undefined>(firstModel);
  const [name, rename] = useState(firstModel?.name ?? "dm_" + (initialBase?.name ?? "result"));
  const [conn, connect] = useState(
    firstModel?.destinationId ?? firstAsset?.connectionId ?? defaultStore?.id ?? "",
  );
  const [kind, type] = useState(firstModel?.materialization ?? "table");
  const [outputFolder, setOutputFolder] = useState<string>(() => {
    const existing = firstModel ? allAssets.find((a) => a.modelId === firstModel.id) : undefined;
    return firstModel?.folder || existing?.folder || UNGROUPED_KEY;
  });
  const [modelDialogOpen, setModelDialogOpen] = useState(false);
  const [draftModelName, setDraftModelName] = useState("");
  const [draftModelDesc, setDraftModelDesc] = useState("");
  const [draftModelFolder, setDraftModelFolder] = useState<string>(UNGROUPED_KEY);
  const [draftModelKind, setDraftModelKind] = useState<SqlModel["materialization"]>("table");
  const [draftModelFromCurrent, setDraftModelFromCurrent] = useState(false);
  const [q, search] = useState("");
  const [result, setResult] = useState<Result>();
  const [busy, wait] = useState(false);
  const [error, fail] = useState("");
  const [params, bind] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      (firstModel?.params ?? []).filter((p) => !p.value.startsWith("$")).map((p) => [p.name, p.value]),
    ),
  );
  const [tests, setTests] = useState<ModelTest[]>(firstModel?.tests ?? []);
  const [newTestCol, setNewTestCol] = useState("");
  const [newTestType, setNewTestType] = useState<ModelTest["type"]>("not_null");

  function loadSql(text: string, key: string, n: string, m?: SqlModel) {
    write(text);
    connect(key);
    rename(n);
    edit(m);
    type(m?.materialization ?? "table");
    setTests(m?.tests ?? []);
    const existingAsset = m ? allAssets.find((a) => a.modelId === m.id) : undefined;
    setOutputFolder(m?.folder || existingAsset?.folder || UNGROUPED_KEY);
    if (existingAsset) setOpenedAssetId(existingAsset.id);
    setResult(undefined);
    fail("");
    bind(
      Object.fromEntries(
        (m?.params ?? []).filter((p) => !p.value.startsWith("$")).map((p) => [p.name, p.value]),
      ),
    );
  }

  // Sync workspace/page focus into the active view.
  useEffect(() => {
    if (isCatalog) {
      const a = state.focus ? all.find((x) => x.id === state.focus) : undefined;
      if (a) {
        setOpenedAssetId(a.id);
        if (a.connectionId && a.connectionId !== conn) connect(a.connectionId);
      } else if (!openedAssetId || !all.some((x) => x.id === openedAssetId)) {
        setOpenedAssetId(all[0]?.id);
      }
      return;
    }
    if (isSql) {
      if (!state.focus) return;
      const a = all.find((x) => x.id === state.focus);
      if (a) {
        setOpenedAssetId(a.id);
        loadSql(initialSql(a), a.connectionId, "dm_" + a.name);
      }
      return;
    }
    if (state.focus) {
      const m = w.models.find((x) => x.id === state.focus);
      if (m && m.id !== model?.id) loadSql(m.sql, m.destinationId, m.name, m);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, state.focus]);

  const insert = useRef<(s: string) => void>(() => {});
  const c = w.connections.find((x) => x.id === conn);
  const isSource = c?.role === "source";
  const variables = [...new Set([...sql.matchAll(/\$\{(\w+)\}/g)].map((x) => x[1]))];
  const values = Object.fromEntries(
    variables.map((k) => [k, params[k] ?? (k === "bizdate" ? todayInTimezone() : "")]),
  );
  const queries = w.queries ?? [];
  const built = w.assets.find((a) => a.modelId && a.modelId === model?.id);
  const activeAsset = all.find((x) => x.id === openedAssetId);
  const isDirectAsset = activeAsset?.origin === "direct";

  const assetTree = useMemo(() => {
    const keyword = q.trim().toLowerCase();
    const matchText = (parts: (string | undefined)[]) =>
      !keyword || parts.join(" ").toLowerCase().includes(keyword);
    const map = new Map<string, DataAsset[]>();

    if (!isSource) {
      for (const f of folders) {
        if (!keyword) map.set(f, []);
      }
      const visibleAssets = all.filter(
        (a) =>
          a.connectionId === conn &&
          matchText([a.name, a.folder, a.description, ...a.columns.map((k) => k.name)]),
      );
      for (const item of visibleAssets) {
        const linkedModel = item.modelId ? w.models.find((m) => m.id === item.modelId) : undefined;
        const group = item.folder || linkedModel?.folder || UNGROUPED_KEY;
        const list = map.get(group) ?? [];
        list.push(item);
        map.set(group, list);
      }
      const entries = [...map.entries()];
      const ungrouped = entries.find(([k]) => k === UNGROUPED_KEY);
      return [
        ...entries.filter(([k]) => k !== UNGROUPED_KEY),
        ...(ungrouped && ungrouped[1].length > 0 ? [ungrouped] : []),
      ];
    }

    const visibleSources = all.filter(
      (a) =>
        a.connectionId === conn &&
        matchText([a.name, a.schema, a.description, ...a.columns.map((k) => k.name)]),
    );
    for (const item of visibleSources) {
      const group = item.schema || "default";
      const list = map.get(group) ?? [];
      list.push(item);
      map.set(group, list);
    }
    return [...map.entries()];
  }, [all, w.models, conn, q, isSource, folders]);

  const groupedModels = useMemo(() => {
    const keyword = q.trim().toLowerCase();
    const map = new Map<string, SqlModel[]>();
    if (!keyword) {
      for (const f of w.assetFolders ?? []) {
        if (f) map.set(f, []);
      }
    }
    for (const m of w.models) {
      if (keyword && ![m.name, m.folder, m.description].join(" ").toLowerCase().includes(keyword)) {
        continue;
      }
      const group = m.folder || UNGROUPED_KEY;
      const list = map.get(group) ?? [];
      list.push(m);
      map.set(group, list);
    }
    const entries = [...map.entries()];
    const ungrouped = entries.find(([k]) => k === UNGROUPED_KEY);
    return [
      ...entries.filter(([k]) => k !== UNGROUPED_KEY),
      ...(ungrouped && ungrouped[1].length > 0 ? [ungrouped] : []),
    ];
  }, [w.models, w.assetFolders, q]);

  function openCatalogAsset(assetId: string) {
    if (isCatalog) setOpenedAssetId(assetId);
    else go("catalog", assetId);
  }

  function toggleFolder(folder: string) {
    setOpenFolders((prev) => (prev.includes(folder) ? prev.filter((x) => x !== folder) : [...prev, folder]));
  }

  function toggleTable(tableId: string) {
    setOpenTables((prev) => (prev.includes(tableId) ? prev.filter((x) => x !== tableId) : [...prev, tableId]));
  }

  function moveAssetToFolder(assetId: string, folderKey: string) {
    const nextFolder = folderKey === UNGROUPED_KEY ? undefined : folderKey;
    const targetAsset = allAssets.find((x) => x.id === assetId);
    if (production) {
      void (async () => {
        try {
          await api.patchAsset(w.id, assetId, { folder: nextFolder ?? "" });
          if (targetAsset?.modelId) {
            const linked = w.models.find((m) => m.id === targetAsset.modelId);
            if (linked) await api.updateModel(w.id, linked.id, { ...linked, folder: nextFolder, revision: linked.revision + 1 });
          }
          await refreshWorkspace(w.id);
          toast.success(nextFolder ? `已移至目录「${nextFolder}」` : "已移至未分组");
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    patch({
      assets: allAssets.map((x) => (x.id === assetId ? { ...x, folder: nextFolder } : x)),
      models: targetAsset?.modelId
        ? w.models.map((m) => (m.id === targetAsset.modelId ? { ...m, folder: nextFolder } : m))
        : w.models,
    });
    if (model && model.id === targetAsset?.modelId) {
      setOutputFolder(folderKey);
      edit({ ...model, folder: nextFolder });
    }
    toast.success(nextFolder ? `已移至目录「${nextFolder}」` : "已移至「未分组」");
  }

  function moveCurrentModelFolder(folderKey: string) {
    setOutputFolder(folderKey);
    if (!model) return;
    const nextFolder = folderKey === UNGROUPED_KEY ? undefined : folderKey;
    if (production) {
      void (async () => {
        try {
          const saved = (await api.updateModel(w.id, model.id, { ...model, folder: nextFolder, revision: model.revision + 1 })) as unknown as SqlModel;
          await refreshWorkspace(w.id);
          edit(saved);
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    edit({ ...model, folder: nextFolder });
    patch({
      models: w.models.map((m) => (m.id === model.id ? { ...m, folder: nextFolder } : m)),
      assets: allAssets.map((a) => (a.modelId === model.id ? { ...a, folder: nextFolder } : a)),
    });
  }

  function openCreateFolder() {
    setFolderDialogMode("create");
    setRenamingFolder("");
    setNewFolderName("");
    setNewFolderOpen(true);
  }

  function openRenameFolder(folder: string) {
    setFolderDialogMode("rename");
    setRenamingFolder(folder);
    setNewFolderName(folder);
    setNewFolderOpen(true);
  }

  function handleAddFolder() {
    const trimmed = newFolderName.trim();
    if (!trimmed) return toast.error("请输入目录名称");
    if (trimmed === UNGROUPED_LABEL) return toast.error("「未分组」为内置分组，请使用其他名称");
    if (folderDialogMode === "rename") {
      const from = renamingFolder;
      if (!from) return;
      if (trimmed === from) {
        setNewFolderOpen(false);
        return;
      }
      if (folders.includes(trimmed)) return toast.error("目录已存在");
      if (production) {
        void (async () => {
          try {
            await api.renameAssetFolder(w.id, from, trimmed);
            await refreshWorkspace(w.id);
            setOpenFolders((prev) =>
              prev.includes(from) ? [...new Set(prev.map((f) => (f === from ? trimmed : f)))] : prev,
            );
            setOutputFolder((cur) => (cur === from ? trimmed : cur));
            setNewFolderOpen(false);
            toast.success(`已重命名目录「${from}」为「${trimmed}」`);
          } catch (e) {
            toast.error(e instanceof Error ? e.message : String(e));
          }
        })();
        return;
      }
      patch({
        assetFolders: [...new Set(folders.map((f) => (f === from ? trimmed : f)))],
        assets: allAssets.map((a) => (a.folder === from ? { ...a, folder: trimmed } : a)),
        models: w.models.map((m) => (m.folder === from ? { ...m, folder: trimmed } : m)),
      });
      setOpenFolders((prev) =>
        prev.includes(from) ? [...new Set(prev.map((f) => (f === from ? trimmed : f)))] : prev,
      );
      setOutputFolder((cur) => (cur === from ? trimmed : cur));
      setNewFolderOpen(false);
      toast.success(`已重命名目录「${from}」为「${trimmed}」`);
      return;
    }
    if (folders.includes(trimmed)) return toast.error("目录已存在");
    if (production) {
      void (async () => {
        try {
          await api.patchWorkspace(w.id, { assetFolders: [...folders, trimmed] });
          await refreshWorkspace(w.id);
          setOpenFolders((prev) => [...prev, trimmed]);
          setNewFolderName("");
          setNewFolderOpen(false);
          toast.success(`已创建目录「${trimmed}」`);
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    patch({ assetFolders: [...folders, trimmed] });
    setOpenFolders((prev) => [...prev, trimmed]);
    setNewFolderName("");
    setNewFolderOpen(false);
    toast.success(`已创建目录「${trimmed}」`);
  }

  function handleDeleteFolder(folder: string) {
    const modelCount = w.models.filter((m) => m.folder === folder).length;
    const assetCount = allAssets.filter((a) => a.folder === folder).length;
    if (modelCount + assetCount > 0) {
      if (!confirm(`删除目录「${folder}」？其中 ${modelCount} 个模型、${assetCount} 张表将移至「未分组」。`)) return;
    }
    if (production) {
      void (async () => {
        try {
          await api.deleteAssetFolder(w.id, folder);
          await refreshWorkspace(w.id);
          setOpenFolders((prev) => prev.filter((f) => f !== folder));
          setOutputFolder((cur) => (cur === folder ? UNGROUPED_KEY : cur));
          toast.success(
            modelCount + assetCount > 0
              ? `已删除目录「${folder}」，内容已移至「未分组」`
              : `已删除目录「${folder}」`,
          );
        } catch (e) {
          toast.error(e instanceof Error ? e.message : String(e));
        }
      })();
      return;
    }
    patch({
      assetFolders: folders.filter((f) => f !== folder),
      assets: allAssets.map((a) => (a.folder === folder ? { ...a, folder: "" } : a)),
      models: w.models.map((m) => (m.folder === folder ? { ...m, folder: "" } : m)),
    });
    setOpenFolders((prev) => prev.filter((f) => f !== folder));
    setOutputFolder((cur) => (cur === folder ? UNGROUPED_KEY : cur));
    toast.success(`已删除目录「${folder}」`);
  }

  const createToolFromAsset = (asset: DataAsset) =>
    dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(asset) });

  function openSaveModelDialog(fromCurrent: boolean, presetFolder?: string) {
    const suggested = fromCurrent ? name || "new_sql_model" : "new_sql_model";
    setDraftModelFromCurrent(fromCurrent);
    setDraftModelName(suggested);
    setDraftModelDesc("");
    setDraftModelFolder(presetFolder ?? (fromCurrent ? outputFolder : UNGROUPED_KEY));
    setDraftModelKind(kind);
    setModelDialogOpen(true);
  }

  async function handleSaveModelDraft() {
    const mName = draftModelName.trim();
    if (!validName(mName)) {
      toast.error("模型名需以字母或下划线开头，仅含字母/数字/下划线");
      return;
    }
    if (w.models.some((x) => x.name.toLowerCase() === mName.toLowerCase())) {
      toast.error(`已存在同名 SQL 模型「${mName}」`);
      return;
    }
    const targetConn = defaultStore?.id ?? "local-duckdb";
    const targetObj = w.connections.find((x) => x.id === targetConn);
    if (!targetObj) {
      toast.error("缺少可用的目标存储介质");
      return;
    }
    const resolvedFolder = draftModelFolder === UNGROUPED_KEY ? undefined : draftModelFolder;
    const nextSql = draftModelFromCurrent
      ? sql
      : `SELECT *\nFROM ${allAssets[0] ? table(allAssets[0]) : "main.raw_orders"}\nLIMIT 100`;
    const newModel: SqlModel = {
      id: id(),
      name: mName,
      description: draftModelDesc.trim() || mName,
      folder: resolvedFolder,
      destinationId: targetConn,
      dialect: targetObj.dialect,
      sql: nextSql,
      upstreamAssetIds: [],
      materialization: draftModelKind,
      triggerMode: "manual",
      params: [],
      tests,
      revision: 1,
      lastBuiltAt: "",
      lastDurationMs: 0,
      rowCount: 0,
      status: "draft",
    };
    if (production) {
      try {
        const saved = (await api.createModel(w.id, newModel)) as unknown as SqlModel;
        await refreshWorkspace(w.id);
        setModelDialogOpen(false);
        go("models", saved.id);
        toast.success(`已保存 SQL 模型草稿「${mName}」`);
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    dispatch({ type: "ADD_MODEL", model: newModel });
    if (resolvedFolder) setOpenFolders((prev) => (prev.includes(resolvedFolder) ? prev : [...prev, resolvedFolder]));
    setModelDialogOpen(false);
    go("models", newModel.id);
    toast.success(
      `已保存 SQL 模型草稿「${mName}」${resolvedFolder ? `到「${resolvedFolder}」` : ""}`,
    );
  }

  function saveSavedQuery() {
    const trimmed = name.trim();
    if (!trimmed || !sql.trim()) return;
    if (production) {
      void (async () => {
        try {
          await api.saveQuery(w.id, { name: trimmed, sql, connectionId: conn });
          await refreshWorkspace?.(w.id);
          toast.success("已保存到「已保存查询」");
        } catch (e) {
          toast.error(e instanceof Error ? e.message : "保存查询失败");
        }
      })();
      return;
    }
    patch({
      queries: [{ name: trimmed, sql, connectionId: conn }, ...queries.filter((x) => x.name !== trimmed)],
    });
    rename(trimmed);
    toast.success("已保存到「已保存查询」");
  }

  async function deleteSavedQuery(x: { id?: string; name: string }) {
    if (!confirm(`删除已保存查询「${x.name}」？`)) return;
    if (production) {
      try {
        if (x.id) await api.deleteSavedQuery(w.id, x.id);
        await refreshWorkspace(w.id);
        toast.success("已删除已保存查询");
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    patch({ queries: queries.filter((item) => item.name !== x.name) });
    toast.success("已删除已保存查询");
  }

  async function executeProductionModelBuild(payload: Record<string, unknown>) {
    const targetModel = model;
    const saved = (targetModel
      ? await api.updateModel(w.id, targetModel.id, payload)
      : await api.createModel(w.id, payload)) as unknown as SqlModel;
    try {
      await api.buildModel(w.id, saved.id, undefined);
    } catch (e) {
      await refreshWorkspace(w.id).catch(() => undefined);
      const msg = e instanceof Error ? e.message : String(e);
      fail(msg);
      toast.error(msg);
      return;
    }
    const ws2 = await refreshWorkspace(w.id);
    const updatedModel = ws2?.models.find((m) => m.id === saved.id);
    if (updatedModel) edit(updatedModel);
    const builtAsset = ws2?.assets.find((a) => a.modelId === saved.id);
    if (builtAsset) setOpenedAssetId(builtAsset.id);
    try {
      const qr = await api.query(w.id, `SELECT * FROM main.${quote(name)} LIMIT 100`);
      setResult({ columns: qr.columns, rows: qr.rows, inputs: qr.inputs });
    } catch {
      // query result is optional after publish; table detail shows sample rows.
    }
    toast.success(`dbt 构建并发布成功：${name}`);
  }

  async function previewModelImpact(action: "delete" | "update", target: SqlModel, payload?: Record<string, unknown>) {
    setImpactTarget({ action, modelId: target.id, modelName: target.name, payload });
    setImpactData(null);
    setImpactLoading(true);
    try {
      const imp = await api.getImpact(w.id, "model", target.id);
      setImpactData(imp);
    } catch {
      setImpactData({
        kind: "model", id: target.id, items: [], byKind: { asset: 0, model: 0, workflow: 0, tool: 0 },
        counts: { total: 0 }, complete: false, truncated: false,
        warnings: ["影响分析请求失败，无法确认无下游依赖"], note: "基于资产血缘、模型输入、所用表 SQL 标识符与 MCP 工具匹配（字段级影响为可能）",
      });
    } finally {
      setImpactLoading(false);
    }
  }

  async function confirmModelImpact() {
    if (!impactTarget) return;
    const t = impactTarget;
    setImpactTarget(null);
    if (t.action === "delete") {
      try {
        await api.deleteModel(w.id, t.modelId);
        await refreshWorkspace(w.id);
        if (model?.id === t.modelId) edit(undefined);
        toast.success(`模型「${t.modelName}」已下线/删除`);
      } catch (e) {
        toast.error(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    if (t.payload) {
      wait(true);
      fail("");
      try {
        await executeProductionModelBuild(t.payload);
      } catch (e) {
        fail(e instanceof Error ? e.message : String(e));
      } finally {
        wait(false);
      }
    }
  }

  async function run(action: "preview" | "build" | "tool") {
    wait(true);
    fail("");
    setResult(undefined);
    try {
      const start = performance.now();
      if (production && action === "preview" && (model || /\{\{|\{%/.test(sql))) {
        const pvars = Object.fromEntries(variables.map((k) => [k, values[k]]));
        const pr = await api.previewModel(w.id, {
          modelId: model?.id,
          sql,
          params: Object.entries(pvars).map(([n, v]) => ({ name: n, value: String(v ?? ""), source: "manual" })),
          bindings: pvars,
          maxRows: 200,
        });
        if (!isCurrent()) return;
        setResult({ columns: pr.columns, rows: pr.rows, inputs: pr.inputs });
        return;
      }
      if (production && action === "build") {
        if (!validName(name) || w.models.some((x) => x.id !== model?.id && x.name.toLowerCase() === name.toLowerCase()))
          throw Error("请使用唯一的模型名，以字母或下划线开头");
        const resolvedFolder = outputFolder === UNGROUPED_KEY ? "" : outputFolder;
        const payload = {
          ...(model ?? {}),
          id: model?.id,
          name,
          description: model?.description || name,
          folder: resolvedFolder || undefined,
          destinationId: "local-duckdb",
          dialect: "duckdb",
          materialization: kind,
          sql,
          triggerMode: model?.triggerMode ?? "manual",
          params: variables.map((k) => ({ name: k, value: values[k], source: "manual" })),
          tests,
          revision: (model?.revision ?? 0) + 1,
          status: model?.status ?? "draft",
        };
        const modelChanged =
          Boolean(model) &&
          (model!.sql !== sql ||
            model!.name !== name ||
            model!.materialization !== kind ||
            JSON.stringify(model!.tests ?? []) !== JSON.stringify(tests));
        if (model && modelChanged) {
          await previewModelImpact("update", model, payload);
          return;
        }
        await executeProductionModelBuild(payload);
        return;
      }
      const r = await query(w, conn, sql, values);
      if (!isCurrent()) return;
      setResult(r);
      if (action === "tool") {
        if (built && sql === model?.sql) {
          dispatch({ type: "CREATE_TOOL_AND_OPEN", tool: makeTool(built) });
          return;
        }
        const a = all.find((x) => r.inputs.includes(x.id));
        if (!a) throw Error("请选择资产查询");
        dispatch({
          type: "CREATE_TOOL_AND_OPEN",
          tool: makeTool(
            a,
            sql.replace(/'?\$\{(\w+)\}'?/g, ":$1"),
            variables.map((k) => ({
              name: k,
              type: "string",
              required: true,
              defaultValue: values[k],
              description: k,
            })),
          ),
        });
      }
      if (action === "build" && c) {
        if (!validName(name) || w.models.some((x) => x.id !== model?.id && x.name === name))
          throw Error("请使用唯一的模型名，以字母或下划线开头");
        const resolvedFolder = outputFolder === UNGROUPED_KEY ? "" : outputFolder;
        const m: SqlModel = {
          id: model?.id ?? id(),
          name,
          description: model?.description || name,
          folder: resolvedFolder || undefined,
          destinationId: conn,
          dialect: c.dialect,
          sql,
          upstreamAssetIds: r.inputs,
          materialization: kind,
          triggerMode: model?.triggerMode ?? "manual",
          cron: model?.cron,
          params: variables.map((k) => ({ name: k, value: values[k], source: "manual" })),
          revision: (model?.revision ?? 0) + 1,
          lastBuiltAt: "刚刚",
          lastDurationMs: Math.round(performance.now() - start),
          rowCount: r.rows.length,
          status: "published",
        };
        const a = output(w, m, r, resolvedFolder);
        dispatch({ type: "SAVE_MODEL", model: m, asset: a, workspaceId: w.id });
        edit(m);
        setOpenedAssetId(a.id);
        toast.success(
          a.folder ? `已物化至「${a.folder}」· ${name}` : `已物化数据表「${name}」`,
        );
      }
    } catch (e) {
      fail(String(e));
    } finally {
      wait(false);
    }
  }

  function join(a: DataAsset) {
    const left = all.find(
      (x) =>
        x.connectionId === conn && (sql.includes(table(x)) || sql.includes("." + x.name)) && x.id !== a.id,
    );
    const field = a.columns.find(
      (f) => !f.name.startsWith("_") && left?.columns.some((k) => k.name === f.name),
    );
    if (!left || !field) return toast.error("没有找到同名字段，请手动编写关联条件");
    if (sql !== initialSql(left) && !confirm("用新的 JOIN 草稿替换当前查询？")) return;
    setResult(undefined);
    write(
      "SELECT l.*, " +
        (a.columns
          .filter((f) => !left.columns.some((k) => k.name === f.name))
          .map((f) => "r." + quote(f.name))
          .join(", ") || "r.*") +
        "\nFROM " +
        table(left) +
        " l\nLEFT JOIN " +
        table(a) +
        " r ON l." +
        quote(field.name) +
        " = r." +
        quote(field.name),
    );
  }

  const assetModel = w.models.find((x) => x.id === activeAsset?.modelId);
  const assetPipeline = w.pipelines.find((x) => x.id === activeAsset?.pipelineId);
  const assetTools = activeAsset
    ? w.tools.filter((t) => t.connectionId === activeAsset.connectionId && t.content.includes(activeAsset.name))
    : [];

  async function createExampleModels() {
    const raw = w.assets.find((a) => a.origin === "pipeline") ?? w.assets[0];
    if (!raw) {
      toast.error("请先导入或同步一张源表");
      return;
    }
    wait(true);
    try {
      const stgSql = `{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='delete+insert') }}\nselect\n  cast(order_id as bigint) as order_id,\n  cast(order_date as date) as order_date,\n  cast(store as varchar) as store,\n  cast(amount as bigint) as amount,\n  cast(status as varchar) as status,\n  cast(updated_at as timestamp) as updated_at\nfrom {{ source('assets', '${raw.name}') }}\n{% if is_incremental() %}\nwhere cast(updated_at as timestamp) >= (select coalesce(max(updated_at), timestamp '1970-01-01') from {{ this }})\n{% endif %}`;
      const martSql = `select store, sum(amount) as gmv, count(*) as order_cnt\nfrom {{ ref('stg_orders') }}\nwhere status = 'paid'\ngroup by 1`;
      const base = {
        destinationId: "local-duckdb",
        dialect: "duckdb",
        params: [],
        upstreamAssetIds: [],
        triggerMode: "manual",
        status: "draft",
      };
      const existingStg = w.models.find((m) => m.name.toLowerCase() === "stg_orders");
      const stgPayload = {
        ...base,
        ...(existingStg ?? {}),
        name: "stg_orders",
        description: "清洗订单：类型修正与主键唯一",
        materialization: "incremental",
        sql: stgSql,
        tests: [
          { type: "unique", column: "order_id" },
          { type: "not_null", column: "order_id" },
          { type: "not_null", column: "store" },
          { type: "not_null", column: "amount" },
        ],
        revision: (existingStg?.revision ?? 0) + 1,
      };
      const savedStg = (existingStg
        ? await api.updateModel(w.id, existingStg.id, stgPayload)
        : await api.createModel(w.id, stgPayload)) as unknown as SqlModel;
      const existingMart = w.models.find((m) => m.name.toLowerCase() === "mart_store_sales");
      const martPayload = {
        ...base,
        ...(existingMart ?? {}),
        name: "mart_store_sales",
        description: "门店支付金额汇总",
        materialization: "view",
        sql: martSql,
        tests: [
          { type: "unique", column: "store" },
          { type: "not_null", column: "store" },
          { type: "not_null", column: "gmv" },
        ],
        revision: (existingMart?.revision ?? 0) + 1,
      };
      await (existingMart
        ? api.updateModel(w.id, existingMart.id, martPayload)
        : api.createModel(w.id, martPayload));
      await refreshWorkspace(w.id);
      loadSql(stgSql, "local-duckdb", "stg_orders", savedStg);
      setTests(stgPayload.tests as ModelTest[]);
      toast.success("已创建示例模型 stg_orders（增量）与 mart_store_sales（视图）");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      wait(false);
    }
  }

  useEffect(() => {
    if (isCatalog) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "Enter") {
        e.preventDefault();
        if (!busy) void run("preview");
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, busy, sql, conn, params]);

  const pageTitle = isCatalog ? "数据目录" : isSql ? "SQL 编辑器" : "数据建模";
  const pageDescription = isCatalog
    ? production
      ? "查找工作空间数据资产与外部只读表，浏览字段结构、数据样本与上下游血缘。"
      : "查找工作空间表资产与外部只读表，浏览字段结构、数据样本与血缘关系。"
    : isSql
      ? "编写并执行只读 SQL 查询，查看结果与输入资产，管理已保存查询；需要持久化加工时再保存为 SQL 模型。"
      : production
        ? "管理 SQL 模型的定义、物化方式与质量测试，通过 dbt-duckdb 隔离构建并发布资产版本。"
        : "管理 SQL 模型定义、输出方式与质量测试，物化后生成可查询的数据资产。";

  return (
    <>
      <Head title={pageTitle} description={pageDescription}>
        {isModels && production && allAssets.length > 0 && !model && (
          <Button
            size="sm"
            variant="outline"
            disabled={busy}
            onClick={() => void createExampleModels()}
            title="向当前工作空间创建 stg_orders 与 mart_store_sales 示例模型"
          >
            <Sparkles />
            创建示例模型
          </Button>
        )}
        {!isSql && (
          <Button size="sm" variant="outline" onClick={openCreateFolder}>
            <FolderPlus />
            新建目录
          </Button>
        )}
        {isCatalog && (
          <Button size="sm" variant="outline" onClick={() => go("import")}>
            <FileUp />
            导入文件
          </Button>
        )}
        {isSql && (
          <>
            <Button
              size="sm"
              variant="outline"
              onClick={() => loadSql("SELECT 1 AS value", conn, "dm_result")}
            >
              <Plus />
              新建查询
            </Button>
            <Button size="sm" disabled={busy} onClick={() => run("preview")}>
              <Play />
              运行预览
              <kbd className="ml-1 hidden rounded bg-primary-foreground/15 px-1 py-0.5 font-mono text-[11px] font-normal leading-none sm:inline-block">
                Ctrl↵
              </kbd>
            </Button>
          </>
        )}
        {isModels && (
          <Button size="sm" onClick={() => openSaveModelDialog(false)}>
            <Plus />
            新建模型
          </Button>
        )}
      </Head>

      <div className="grid min-h-[600px] min-w-0 overflow-hidden rounded-xl border bg-card lg:grid-cols-[272px_minmax(0,1fr)]">
        {/* Left: Explorer / Model list */}
        <aside className="flex flex-col border-b bg-muted/15 lg:border-r lg:border-b-0">
          {isModels ? (
            <>
              <div className="space-y-2 border-b p-2.5">
                <div className="relative">
                  <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                  <Input
                    className="pl-8"
                    placeholder="搜索模型名称或说明"
                    value={q}
                    onChange={(e) => search(e.target.value)}
                  />
                </div>
              </div>
              <div className="flex-1 space-y-4 overflow-y-auto p-2">
                <section>
                  <div className="mb-1 flex items-center justify-between px-2">
                    <span className="text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                      SQL 模型
                    </span>
                    <div className="flex items-center gap-0.5">
                      <button
                        onClick={openCreateFolder}
                        title="新建目录"
                        className="rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                      >
                        <FolderPlus className="h-3.5 w-3.5" />
                      </button>
                      <button
                        onClick={() => openSaveModelDialog(false)}
                        title="新建 SQL 模型"
                        className="rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                      >
                        <Plus className="h-3.5 w-3.5" />
                      </button>
                    </div>
                  </div>
                  <div className="space-y-0.5">
                    {groupedModels.map(([group, entries]) => {
                      const isUngrouped = group === UNGROUPED_KEY;
                      const label = isUngrouped ? UNGROUPED_LABEL : group;
                      const isFolderOpen = openFolders.includes(group) || q.trim().length > 0;
                      return (
                        <div key={group}>
                          <div className="group/folder flex h-7 w-full items-center gap-1 rounded-md px-1.5 transition-colors hover:bg-muted">
                            <button
                              onClick={() => toggleFolder(group)}
                              className="flex min-w-0 flex-1 items-center gap-1.5 text-left text-[12px] font-medium text-foreground"
                            >
                              {isFolderOpen ? (
                                <ChevronDown className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                              ) : (
                                <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                              )}
                              {isFolderOpen ? (
                                <FolderOpen
                                  className={cn(
                                    "h-3.5 w-3.5 shrink-0",
                                    isUngrouped ? "text-muted-foreground/70" : "text-teal-600/80 dark:text-teal-400",
                                  )}
                                />
                              ) : (
                                <Folder
                                  className={cn(
                                    "h-3.5 w-3.5 shrink-0",
                                    isUngrouped ? "text-muted-foreground/70" : "text-muted-foreground",
                                  )}
                                />
                              )}
                              <span className="flex-1 truncate">{label}</span>
                            </button>
                            <div className="hidden items-center gap-0.5 group-hover/folder:flex">
                              <button
                                onClick={() => openSaveModelDialog(false, isUngrouped ? UNGROUPED_KEY : group)}
                                title={`在「${label}」中新建 SQL 模型`}
                                className="rounded p-0.5 text-muted-foreground hover:bg-background hover:text-foreground"
                              >
                                <Plus className="h-3 w-3" />
                              </button>
                              {!isUngrouped && (
                                <>
                                  <button
                                    onClick={() => openRenameFolder(group)}
                                    title={`重命名目录「${label}」`}
                                    className="rounded p-0.5 text-muted-foreground hover:bg-background hover:text-foreground"
                                  >
                                    <Pencil className="h-3 w-3" />
                                  </button>
                                  <button
                                    onClick={() => handleDeleteFolder(group)}
                                    title={`删除目录「${label}」`}
                                    className="rounded p-0.5 text-muted-foreground hover:bg-background hover:text-destructive"
                                  >
                                    <Trash2 className="h-3 w-3" />
                                  </button>
                                </>
                              )}
                            </div>
                            <span className="pr-1 text-[12px] text-muted-foreground tabular-nums group-hover/folder:hidden">
                              {entries.length}
                            </span>
                          </div>
                          {isFolderOpen && entries.length > 0 && (
                            <div className="ml-3 space-y-0.5 border-l py-0.5 pl-1.5">
                              {entries.map((m) => {
                                const isActive = model?.id === m.id;
                                const desc = m.description && m.description !== m.name ? m.description : "";
                                return (
                                  <button
                                    key={m.id}
                                    onClick={() => dispatch({ type: "SET_PAGE", page: "models", focus: m.id })}
                                    title={desc ? `${m.name}\n${desc}` : m.name}
                                    className={cn(
                                      "flex w-full flex-col rounded-md py-1.5 pl-[24px] pr-1.5 text-left transition-colors",
                                      isActive
                                        ? "bg-teal-600/10 text-teal-800 dark:text-teal-300"
                                        : "text-foreground hover:bg-muted",
                                    )}
                                  >
                                    <div className="flex w-full items-center gap-1.5">
                                      <SquareTerminal className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                                      <span
                                        className={cn(
                                          "min-w-0 flex-1 truncate font-mono text-[12.5px] leading-[18px]",
                                          isActive && "font-medium",
                                        )}
                                      >
                                        {m.name}
                                      </span>
                                      <span className="shrink-0 text-[11.5px] text-muted-foreground">
                                        {m.status === "published"
                                          ? "已物化"
                                          : m.status === "modified"
                                            ? "已修改"
                                            : "草稿"}
                                      </span>
                                    </div>
                                    {desc && (
                                      <div className="mt-0.5 truncate pl-5 text-[11.5px] leading-[16px] text-muted-foreground">
                                        {desc}
                                      </div>
                                    )}
                                  </button>
                                );
                              })}
                            </div>
                          )}
                        </div>
                      );
                    })}
                    {w.models.length === 0 && (
                      <div className="px-2 py-4 text-center text-[12px] text-muted-foreground">
                        暂无 SQL 模型
                      </div>
                    )}
                  </div>
                </section>
              </div>
            </>
          ) : (
            <>
              <div className="space-y-2 border-b p-2.5">
                <Pick
                  label="存储介质 / 连接"
                  value={conn}
                  options={w.connections
                    .filter(
                      (x) =>
                        x.role === "destination" ||
                        (x.allowDirectQuery === true && !["none", "redis"].includes(x.dialect)),
                    )
                    .sort((a, b) => a.role.localeCompare(b.role))
                    .map((x) => [
                      x.id,
                      <span className="inline-flex min-w-0 items-center gap-2">
                        <DbIcon kind={x.kind} size="xs" />
                        <span className="truncate">
                          {(x.role === "source"
                            ? "外部只读 · "
                            : x.kind === "duckdb"
                              ? "存储介质 · "
                              : `外部介质 · `) + x.name}
                        </span>
                      </span>,
                    ])}
                  onChange={(v) => {
                    connect(v);
                    if (isCatalog) {
                      const first = all.find((x) => x.connectionId === v);
                      if (first) go("catalog", first.id);
                      else setOpenedAssetId(undefined);
                    } else {
                      const target = w.connections.find((x) => x.id === v);
                      if (target?.role === "source") {
                        loadSql(initialSql(all.find((x) => x.connectionId === v)), v, "dm_result");
                      }
                    }
                  }}
                />
                <div className="relative">
                  <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
                  <Input
                    className="pl-8"
                    placeholder="搜索目录、表或字段"
                    value={q}
                    onChange={(e) => search(e.target.value)}
                  />
                </div>
              </div>

              <div className="flex-1 space-y-4 overflow-y-auto p-2">
                <section>
                  <div className="mb-1 flex items-center justify-between px-2">
                    <span className="text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                      {isSource ? "外部表 · 只读" : "目录"}
                    </span>
                    {!isSource && (
                      <div className="flex items-center gap-0.5">
                        <button
                          onClick={openCreateFolder}
                          title="新建目录"
                          className="rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
                        >
                          <FolderPlus className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    )}
                  </div>

                  <div className="space-y-0.5">
                    {assetTree.map(([group, entries]) => {
                      const isUngrouped = group === UNGROUPED_KEY;
                      const label = isUngrouped ? UNGROUPED_LABEL : group;
                      const isFolderOpen = openFolders.includes(group) || q.trim().length > 0;
                      return (
                        <div key={group}>
                          <div className="group/folder flex h-7 w-full items-center gap-1 rounded-md px-1.5 transition-colors hover:bg-muted">
                            <button
                              onClick={() => toggleFolder(group)}
                              title={isUngrouped ? "未分组为内置分组，不可重命名或删除" : undefined}
                              className="flex min-w-0 flex-1 items-center gap-1.5 text-left text-[12px] font-medium text-foreground"
                            >
                              {isFolderOpen ? (
                                <ChevronDown className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                              ) : (
                                <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                              )}
                              {isFolderOpen ? (
                                <FolderOpen
                                  className={cn(
                                    "h-3.5 w-3.5 shrink-0",
                                    isUngrouped ? "text-muted-foreground/70" : "text-teal-600/80 dark:text-teal-400",
                                  )}
                                />
                              ) : (
                                <Folder
                                  className={cn(
                                    "h-3.5 w-3.5 shrink-0",
                                    isUngrouped ? "text-muted-foreground/70" : "text-muted-foreground",
                                  )}
                                />
                              )}
                              <span className="flex-1 truncate">{label}</span>
                            </button>
                            {!isSource && !isUngrouped && (
                              <div className="hidden items-center gap-0.5 group-hover/folder:flex">
                                <button
                                  onClick={() => openRenameFolder(group)}
                                  title={`重命名目录「${label}」`}
                                  className="rounded p-0.5 text-muted-foreground hover:bg-background hover:text-foreground"
                                >
                                  <Pencil className="h-3 w-3" />
                                </button>
                                <button
                                  onClick={() => handleDeleteFolder(group)}
                                  title={`删除目录「${label}」`}
                                  className="rounded p-0.5 text-muted-foreground hover:bg-background hover:text-destructive"
                                >
                                  <Trash2 className="h-3 w-3" />
                                </button>
                              </div>
                            )}
                            <span className="pr-1 text-[12px] text-muted-foreground tabular-nums group-hover/folder:hidden">
                              {entries.length}
                            </span>
                          </div>

                          {isFolderOpen && entries.length > 0 && (
                            <div className="ml-3 space-y-0.5 border-l py-0.5 pl-1.5">
                              {entries.map((a) => {
                                const linkedModel = a.modelId
                                  ? w.models.find((m) => m.id === a.modelId)
                                  : undefined;
                                const desc =
                                  (a.description && a.description !== a.name ? a.description : "") ||
                                  (linkedModel?.description && linkedModel.description !== linkedModel.name
                                    ? linkedModel.description
                                    : "");
                                const isTableOpen = openTables.includes(a.id) || q.trim().length > 0;
                                const isTableActive = isCatalog && openedAssetId === a.id;

                                return (
                                  <div key={a.id}>
                                    <div
                                      className={cn(
                                        "flex items-start gap-1 rounded-md px-1 py-1.5 transition-colors hover:bg-muted",
                                        isTableActive ? "bg-teal-600/10 text-teal-800 dark:text-teal-300" : "",
                                      )}
                                    >
                                      <button
                                        onClick={() => toggleTable(a.id)}
                                        className="mt-0.5 rounded p-0.5 text-muted-foreground hover:text-foreground"
                                        aria-label={isTableOpen ? `收起字段 ${a.name}` : `展开字段 ${a.name}`}
                                      >
                                        {isTableOpen ? (
                                          <ChevronDown className="h-3 w-3" />
                                        ) : (
                                          <ChevronRight className="h-3 w-3" />
                                        )}
                                      </button>
                                      <button
                                        onClick={() => {
                                          if (isCatalog) go("catalog", a.id);
                                          else loadSql(initialSql(a), conn, "dm_" + a.name);
                                        }}
                                        className="flex min-w-0 flex-1 flex-col text-left"
                                        title={
                                          desc
                                            ? `${a.name}\n${desc} · ${a.columns.length} 列`
                                            : `${a.name} · ${a.columns.length} 列`
                                        }
                                      >
                                        <div className="flex w-full items-center gap-1.5">
                                          <Table2 className="h-3.5 w-3.5 shrink-0 text-teal-600" />
                                          <span
                                            className={cn(
                                              "min-w-0 flex-1 truncate font-mono text-[12.5px] leading-[18px]",
                                              isTableActive && "font-medium",
                                            )}
                                          >
                                            {a.name}
                                          </span>
                                          {linkedModel ? (
                                            <span
                                              title="已物化的 SQL 模型"
                                              className="shrink-0 pr-0.5 text-[11.5px] font-medium text-emerald-700 dark:text-emerald-400"
                                            >
                                              SQL
                                            </span>
                                          ) : null}
                                        </div>
                                        {desc && (
                                          <div className="mt-0.5 truncate pl-5 pr-0.5 text-[11.5px] leading-[16px] text-muted-foreground">
                                            {desc}
                                          </div>
                                        )}
                                      </button>
                                    </div>

                                    {isTableOpen && (
                                      <div className="mt-0.5 mb-1.5 ml-3 space-y-1 border-l border-teal-600/20 pl-2">
                                        <div className="flex flex-wrap items-center gap-1 pt-0.5">
                                          {isSql ? (
                                            <>
                                              <button
                                                onClick={() => loadSql(initialSql(a), conn, "dm_" + a.name)}
                                                className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] font-medium text-foreground hover:border-teal-600/40 hover:text-teal-700 dark:hover:text-teal-300"
                                              >
                                                <Sparkles className="h-2.5 w-2.5" />
                                                查询
                                              </button>
                                              <button
                                                onClick={() => insert.current(table(a))}
                                                className="inline-flex h-5 items-center rounded border bg-background px-1.5 text-[12px] text-muted-foreground hover:text-foreground"
                                              >
                                                插入表
                                              </button>
                                              <button
                                                onClick={() => join(a)}
                                                className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] text-muted-foreground hover:text-foreground"
                                              >
                                                <Link2 className="h-2.5 w-2.5" />
                                                JOIN
                                              </button>
                                            </>
                                          ) : (
                                            <>
                                              <button
                                                onClick={() => go("sql", a.id)}
                                                className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] font-medium text-foreground hover:border-teal-600/40 hover:text-teal-700 dark:hover:text-teal-300"
                                              >
                                                <SquareTerminal className="h-2.5 w-2.5" />
                                                SQL 查询
                                              </button>
                                              {linkedModel && (
                                                <button
                                                  onClick={() => go("models", linkedModel.id)}
                                                  className="inline-flex h-5 items-center gap-1 rounded border bg-background px-1.5 text-[12px] text-muted-foreground hover:text-foreground"
                                                >
                                                  <SquareTerminal className="h-2.5 w-2.5" />
                                                  编辑模型
                                                </button>
                                              )}
                                            </>
                                          )}
                                        </div>

                                        <div className="space-y-px">
                                          {a.columns.map((f) => {
                                            const fieldBody = (
                                              <>
                                                {f.primaryKey ? (
                                                  <KeyRound className="h-3 w-3 shrink-0 text-amber-500" />
                                                ) : (
                                                  <span className="mr-1 ml-0.5 h-1.5 w-1.5 shrink-0 rounded-full bg-muted-foreground/35" />
                                                )}
                                                <span
                                                  className="min-w-0 flex-1 truncate text-[12px] text-foreground/85 group-hover:text-foreground"
                                                  title={f.name}
                                                >
                                                  {f.name}
                                                </span>
                                                <span
                                                  className="max-w-[92px] shrink-0 truncate font-mono text-[11.5px] uppercase text-muted-foreground"
                                                  title={f.type}
                                                >
                                                  {f.type
                                                    .replace(/\(.*\)/, "")
                                                    .replace(/timestamp with time zone/i, "TIMESTAMPTZ")
                                                    .replace(/timestamp without time zone/i, "TIMESTAMP")
                                                    .replace(/character varying/i, "VARCHAR")
                                                    .replace(/double precision/i, "DOUBLE")}
                                                </span>
                                              </>
                                            );
                                            return isSql ? (
                                              <button
                                                key={f.name}
                                                onClick={() => insert.current(quote(f.name))}
                                                title={`点击插入字段 ${f.name}`}
                                                className="group flex h-6 w-full items-center gap-1.5 rounded px-1.5 text-left hover:bg-muted"
                                              >
                                                {fieldBody}
                                              </button>
                                            ) : (
                                              <div
                                                key={f.name}
                                                title={`${f.name} · ${f.type}`}
                                                className="group flex h-6 w-full items-center gap-1.5 rounded px-1.5 text-left"
                                              >
                                                {fieldBody}
                                              </div>
                                            );
                                          })}
                                        </div>
                                      </div>
                                    )}
                                  </div>
                                );
                              })}
                            </div>
                          )}
                        </div>
                      );
                    })}
                    {assetTree.length === 0 && (
                      <div className="px-2 py-4 text-center text-[12px] text-muted-foreground">
                        暂无目录或表
                      </div>
                    )}
                  </div>
                </section>

                {/* Saved queries (SQL editor only) */}
                {isSql && (
                  <section>
                    <div className="mb-1 px-2 text-[12px] font-semibold tracking-[0.02em] text-muted-foreground">
                      已保存查询
                    </div>
                    <div className="space-y-0.5">
                      {queries.length === 0 && (
                        <div className="px-2 py-1 text-[12px] text-muted-foreground">
                          保存当前查询后会出现在这里
                        </div>
                      )}
                      {queries.map((x) => (
                        <div
                          key={x.id ?? x.name}
                          className="group/query flex items-center gap-1 rounded-md hover:bg-muted"
                        >
                          <button
                            onClick={() => loadSql(x.sql, x.connectionId || conn, x.name)}
                            className="flex h-7 min-w-0 flex-1 items-center gap-2 px-2 text-left text-[12px]"
                          >
                            <FileCode2 className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                            <span className="truncate">{x.name}</span>
                          </button>
                          <button
                            onClick={() => void deleteSavedQuery(x)}
                            title="删除已保存查询"
                            aria-label={`删除已保存查询 ${x.name}`}
                            className="mr-1 rounded p-1 text-muted-foreground opacity-0 transition-opacity hover:text-destructive group-hover/query:opacity-100"
                          >
                            <Trash2 className="h-3 w-3" />
                          </button>
                        </div>
                      ))}
                    </div>
                  </section>
                )}
              </div>
            </>
          )}
        </aside>

        {/* Right: Mode workspace */}
        <section className="flex min-w-0 flex-col">
          {/* Catalog: asset detail */}
          {isCatalog &&
            (activeAsset ? (
              <div key={activeAsset.id} className="min-w-0 flex-1 space-y-4 overflow-y-auto p-5">
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2">
                      <h2 className="flex min-w-0 items-center gap-2 font-mono text-[16px] font-semibold">
                        <Table2 className="h-4 w-4 shrink-0 text-teal-600" />
                        <span className="truncate" title={`${activeAsset.schema}.${activeAsset.name}`}>
                          {activeAsset.schema}.{activeAsset.name}
                        </span>
                      </h2>
                      <Button
                        size="xs"
                        variant="ghost"
                        className="h-6 px-1.5 text-[11px] text-muted-foreground"
                        onClick={() => {
                          void navigator.clipboard?.writeText(`${activeAsset.schema}.${activeAsset.name}`);
                          toast.success("已复制完整表名");
                        }}
                      >
                        复制表名
                      </Button>
                    </div>
                    <p className="mt-0.5 text-[12px] text-muted-foreground tabular-nums">
                      {ORIGIN_LABEL[activeAsset.origin]} ·{" "}
                      {w.connections.find((k) => k.id === activeAsset.connectionId)?.name ??
                        activeAsset.storageEngine}{" "}
                      · {activeAsset.rowCount.toLocaleString()} 行 · {activeAsset.freshnessLabel}
                    </p>
                  </div>
                  <div className="flex flex-wrap gap-2">
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={() =>
                        assetModel
                          ? go("models", assetModel.id)
                          : go("sql", activeAsset.id)
                      }
                    >
                      <SquareTerminal />
                      {assetModel ? "编辑模型" : "SQL 查询"}
                    </Button>
                    <Button size="sm" onClick={() => createToolFromAsset(activeAsset)}>
                      <Wrench />
                      创建工具
                    </Button>
                    {!isDirectAsset && (
                      <Button
                        size="sm"
                        variant="outline"
                        onClick={() => go("flows", activeAsset.modelId ?? activeAsset.id)}
                      >
                        编排工作流
                      </Button>
                    )}
                  </div>
                </div>

                {!isDirectAsset && (
                  <AssetProvenanceBar
                    wsId={w.id}
                    assetId={activeAsset.id}
                    onOpenModel={(mid) => go("models", mid)}
                    onOpenOps={() => go("runs")}
                  />
                )}

                {!isDirectAsset ? (
                  <div className="grid gap-3 sm:grid-cols-[1fr_180px]">
                    <form
                      className="flex gap-2"
                      onSubmit={(e) => {
                        e.preventDefault();
                        const description = String(new FormData(e.currentTarget).get("description")).trim();
                        if (production) {
                          void (async () => {
                            try {
                              await api.patchAsset(w.id, activeAsset.id, { description });
                              await refreshWorkspace(w.id);
                              toast.success("说明已保存");
                            } catch (err) {
                              toast.error(err instanceof Error ? err.message : String(err));
                            }
                          })();
                          return;
                        }
                        patch({
                          assets: allAssets.map((x) => (x.id === activeAsset.id ? { ...x, description } : x)),
                          models: activeAsset.modelId
                            ? w.models.map((m) => (m.id === activeAsset.modelId ? { ...m, description } : m))
                            : w.models,
                        });
                        toast.success("说明已保存");
                      }}
                    >
                      <Input
                        defaultValue={activeAsset.description}
                        name="description"
                        placeholder="填写表的业务说明"
                      />
                      <Button type="submit" size="sm" variant="outline">
                        保存说明
                      </Button>
                    </form>

                    <Select
                      value={activeAsset.folder || UNGROUPED_KEY}
                      onValueChange={(folder) => moveAssetToFolder(activeAsset.id, folder)}
                    >
                      <SelectTrigger className="w-full">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {folderOptions.map(([val, lbl]) => (
                          <SelectItem key={val} value={val}>
                            {lbl}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                ) : (
                  <div className="rounded-lg border border-dashed bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                    外部只读表，不写入工作空间资产目录；可查看字段、样本并发起 SQL 查询或创建直连工具。
                  </div>
                )}

                <Tabs defaultValue="rows">
                  <TabsList>
                    <TabsTrigger value="rows">数据预览</TabsTrigger>
                    <TabsTrigger value="schema">字段结构 ({activeAsset.columns.length})</TabsTrigger>
                    <TabsTrigger value="lineage">血缘与服务</TabsTrigger>
                  </TabsList>

                  <TabsContent value="rows" className="mt-3">
                    <Grid columns={activeAsset.columns} rows={activeAsset.sampleRows} />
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
                          {activeAsset.columns.map((col) => (
                            <TableRow key={col.name}>
                              <TableCell className="font-medium">{col.name}</TableCell>
                              <TableCell className="font-mono text-[12px] text-muted-foreground">{col.type}</TableCell>
                              <TableCell>
                                {col.primaryKey ? (
                                  <Badge variant="secondary">主键</Badge>
                                ) : (
                                  <span className="text-[12px] text-muted-foreground">
                                    {col.nullable ? "可空" : "非空"}
                                  </span>
                                )}
                              </TableCell>
                              <TableCell className="text-[12px] text-muted-foreground">
                                {col.comment || "—"}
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
                        {assetPipeline && (
                          <ListItem
                            onClick={() => {
                              dispatch({ type: "SELECT_PIPELINE", id: assetPipeline.id });
                              go("pipelines");
                            }}
                          >
                            管道 · {assetPipeline.name}
                          </ListItem>
                        )}
                        {assetModel?.upstreamAssetIds.map((k) => (
                          <ListItem key={k} onClick={() => openCatalogAsset(k)}>
                            {allAssets.find((x) => x.id === k)?.name ?? "缺失上游"}
                          </ListItem>
                        ))}
                        {!assetPipeline && !assetModel?.upstreamAssetIds.length && (
                          <div className="text-[12px] text-muted-foreground">
                            {isDirectAsset ? "外部只读表（未入仓）" : "本地导入或根节点"}
                          </div>
                        )}
                      </div>

                      <ArrowRight className="mx-auto h-4 w-4 text-muted-foreground" />

                      <div className="rounded-lg border border-teal-600/40 bg-teal-600/5 p-3 text-center">
                        <div className="text-[12px] text-teal-700 dark:text-teal-300">当前资产</div>
                        <div className="mt-0.5 text-[13px] font-semibold">{activeAsset.name}</div>
                        <div className="mt-0.5 text-[12px] text-muted-foreground tabular-nums">
                          {activeAsset.rowCount.toLocaleString()} 行
                        </div>
                      </div>

                      <ArrowRight className="mx-auto h-4 w-4 text-muted-foreground" />

                      <div className="space-y-1.5 rounded-lg border bg-card p-3">
                        <div className="text-[12px] font-medium text-muted-foreground">下游消费</div>
                        {w.models
                          .filter((x) => x.upstreamAssetIds.includes(activeAsset.id))
                          .map((x) => (
                            <ListItem key={x.id} onClick={() => go("models", x.id)}>
                              模型 · {x.name}
                            </ListItem>
                          ))}
                        {assetTools.map((t) => (
                          <ListItem
                            key={t.id}
                            onClick={() => {
                              dispatch({ type: "SET_TOOL_FILTER_CONN", connectionId: t.connectionId });
                              dispatch({ type: "SELECT_TOOL", id: t.id });
                              go("tools");
                            }}
                          >
                            工具 · {t.name}
                          </ListItem>
                        ))}
                        {!w.models.some((x) => x.upstreamAssetIds.includes(activeAsset.id)) &&
                          !assetTools.length && (
                            <div className="text-[12px] text-muted-foreground">暂无下游引用</div>
                          )}
                      </div>
                    </div>
                  </TabsContent>
                </Tabs>
              </div>
            ) : (
              <div className="flex flex-1 flex-col items-center justify-center gap-3 p-12 text-center">
                <Table2 className="h-6 w-6 text-muted-foreground" />
                <div className="text-sm font-medium">选择左侧数据表开始浏览</div>
                <p className="max-w-md text-[12.5px] leading-[19px] text-muted-foreground">
                  查看字段结构、样本数据与上下游血缘；切换连接可浏览外部只读表。
                </p>
                <div className="flex flex-wrap justify-center gap-2">
                  <Button size="sm" variant="outline" onClick={() => go("import")}>
                    <FileUp /> 导入文件
                  </Button>
                  <Button size="sm" variant="outline" onClick={() => go("sql")}>
                    <SquareTerminal /> 打开 SQL 编辑器
                  </Button>
                </div>
              </div>
            ))}

          {/* SQL editor */}
          {isSql && (
            <div className="min-w-0 flex-1 space-y-3.5 p-4">
              <div className="flex flex-wrap items-center gap-2">
                <Badge variant="outline" className="shrink-0">
                  只读查询
                </Badge>
                <Input
                  className="min-w-44 flex-1"
                  aria-label="保存查询名称"
                  placeholder="查询名称（保存查询用）"
                  value={name}
                  onChange={(e) => rename(e.target.value)}
                />
                <Button
                  size="sm"
                  variant="outline"
                  disabled={!name.trim() || !sql.trim()}
                  onClick={saveSavedQuery}
                >
                  <Save />
                  保存查询
                </Button>
                <Button size="sm" variant="outline" onClick={() => openSaveModelDialog(true)}>
                  <Plus />
                  保存为 SQL 模型
                </Button>
              </div>

              {isSource && (
                <div className="flex flex-wrap items-center gap-2 rounded-lg border border-amber-500/25 bg-amber-500/5 px-3 py-2 text-[12px] text-amber-800 dark:text-amber-300">
                  <span>外部只读查询，结果不进入资产目录。</span>
                  {c?.allowSync && (
                    <Button
                      size="xs"
                      variant="link"
                      className="h-auto p-0"
                      onClick={() => go("pipelines", "sync/" + c.id)}
                    >
                      同步到目标介质 →
                    </Button>
                  )}
                </div>
              )}

              <div className="overflow-hidden rounded-lg border">
                <CodeEditor
                  value={sql}
                  height={272}
                  onReady={(fn) => (insert.current = fn)}
                  onChange={(s) => {
                    setResult(undefined);
                    write(s);
                  }}
                />
              </div>

              <div className="flex flex-wrap items-end justify-between gap-3">
                <div className="flex flex-wrap items-end gap-2.5">
                  {variables.map((k) => (
                    <label key={k} className="space-y-1 text-[12px] text-muted-foreground">
                      <span className="block">{k}</span>
                      <Input
                        className="w-36"
                        value={values[k]}
                        onChange={(e) => {
                          bind({ ...params, [k]: e.target.value });
                          setResult(undefined);
                        }}
                      />
                    </label>
                  ))}
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  <Button variant="outline" disabled={busy} size="sm" onClick={() => run("tool")}>
                    <Wrench />
                    基于结果创建工具
                  </Button>
                </div>
              </div>

              <div className="text-[12px] text-muted-foreground">
                {production
                  ? "平台内置存储 / 外部只读直连真实查询；需要持久化加工与调度时，请保存为 SQL 模型。"
                  : "SQLite 本地样本模拟 · 单连接查询 · 跨库请先同步 · 视图以快照预览"}
              </div>

              {busy && <div className="text-[12px] text-muted-foreground">正在执行查询…</div>}
              {error && (
                <p
                  role="alert"
                  className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive"
                >
                  {error}
                </p>
              )}
              {result && (
                <div className="space-y-2.5">
                  <div className="flex flex-wrap items-center gap-2 text-[12px] text-muted-foreground">
                    <span>{isSource ? "识别外部表" : "输入资产"}</span>
                    {result.inputs.map((k) => (
                      <Badge
                        key={k}
                        variant="secondary"
                        className="cursor-pointer hover:bg-muted"
                        onClick={() => (isSource ? go("connections", c?.id) : go("catalog", k))}
                      >
                        {all.find((a) => a.id === k)?.name}
                      </Badge>
                    ))}
                  </div>
                  <Grid columns={result.columns} rows={result.rows} />
                </div>
              )}
            </div>
          )}

          {/* Modeling view */}
          {isModels &&
            (model ? (
              <div className="min-w-0 flex-1 space-y-4 overflow-y-auto p-4">
                <div className="flex flex-wrap items-center gap-2">
                  <Badge
                    variant={model.status === "published" ? "secondary" : "outline"}
                    className={cn(
                      "shrink-0",
                      model.status === "published" &&
                        "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300",
                    )}
                  >
                    {model.status === "published"
                      ? "SQL 模型 · 已物化"
                      : model.status === "modified"
                        ? "SQL 模型 · 已修改"
                        : "SQL 模型 · 草稿"}
                  </Badge>
                  <Input
                    className="min-w-44 flex-1"
                    aria-label="模型名称"
                    placeholder="模型名称（唯一表名）"
                    value={name}
                    onChange={(e) => rename(e.target.value)}
                  />
                  <Button variant="outline" size="sm" disabled={busy} onClick={() => run("preview")}>
                    <Play />
                    运行预览
                  </Button>
                  <Button disabled={busy} size="sm" onClick={() => run("build")}>
                    保存并物化
                  </Button>
                </div>

                <div className="grid gap-3 sm:grid-cols-3">
                  <div className="space-y-1 text-[12px] text-muted-foreground">
                    <span className="block">所属目录</span>
                    <Pick
                      label="所属目录"
                      value={outputFolder}
                      options={folderOptions}
                      onChange={moveCurrentModelFolder}
                    />
                  </div>
                  <div className="space-y-1 text-[12px] text-muted-foreground">
                    <span className="block">物化方式</span>
                    <Pick
                      label="物化方式"
                      value={kind}
                      options={MATERIALIZATION_OPTIONS}
                      onChange={(v) => type(v as typeof kind)}
                    />
                  </div>
                  <div className="space-y-1 text-[12px] text-muted-foreground">
                    <span className="block">业务说明</span>
                    <Input
                      value={model.description}
                      placeholder="说明统计口径或用途"
                      onChange={(e) => edit({ ...model, description: e.target.value })}
                    />
                  </div>
                </div>

                <div className="overflow-hidden rounded-lg border">
                  <CodeEditor
                    value={sql}
                    height={272}
                    onReady={(fn) => (insert.current = fn)}
                    onChange={(s) => {
                      setResult(undefined);
                      write(s);
                    }}
                  />
                </div>

                <div className="flex flex-wrap items-end gap-2.5">
                  {variables.map((k) => (
                    <label key={k} className="space-y-1 text-[12px] text-muted-foreground">
                      <span className="block">{k}</span>
                      <Input
                        className="w-36"
                        value={values[k]}
                        onChange={(e) => {
                          bind({ ...params, [k]: e.target.value });
                          setResult(undefined);
                        }}
                      />
                    </label>
                  ))}
                </div>

                <div className="flex flex-wrap items-center gap-2 rounded-lg border bg-muted/20 px-3 py-2 text-[12px] text-muted-foreground">
                  <span className="font-medium text-foreground">模型测试</span>
                  {tests.map((t) => (
                    <Badge
                      key={t.column + t.type}
                      variant="secondary"
                      className="cursor-pointer"
                      title="点击移除"
                      onClick={() => setTests((prev) => prev.filter((x) => !(x.column === t.column && x.type === t.type)))}
                    >
                      {t.type}({t.column}) ×
                    </Badge>
                  ))}
                  <Input
                    className="h-7 w-32 text-[12px]"
                    placeholder="字段名"
                    value={newTestCol}
                    onChange={(e) => setNewTestCol(e.target.value)}
                  />
                  <Select
                    value={newTestType}
                    onValueChange={(value) => setNewTestType(value as ModelTest["type"])}
                  >
                    <SelectTrigger className="h-7 w-32 text-[12px]" aria-label="模型测试类型">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="not_null" className="text-[12px]">
                        not_null
                      </SelectItem>
                      <SelectItem value="unique" className="text-[12px]">
                        unique
                      </SelectItem>
                    </SelectContent>
                  </Select>
                  <Button
                    size="xs"
                    variant="outline"
                    onClick={() => {
                      const col = newTestCol.trim();
                      if (!col) return toast.error("请输入测试字段名");
                      if (tests.some((t) => t.column === col && t.type === newTestType)) return;
                      setTests((prev) => [...prev, { type: newTestType, column: col }]);
                      setNewTestCol("");
                    }}
                  >
                    添加测试
                  </Button>
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <Button variant="outline" disabled={busy} size="sm" onClick={() => run("tool")}>
                    <Wrench />
                    {built && sql === model.sql ? "基于结果建工具" : "基于结果创建工具"}
                  </Button>
                  {production && model && (
                    <Button size="sm" variant="outline" onClick={() => setScheduleModelOpen(true)}>
                      独立调度
                    </Button>
                  )}
                  {built && (
                    <>
                      <Button size="sm" variant="outline" onClick={() => go("catalog", built.id)}>
                        查看资产
                      </Button>
                      <Button size="sm" variant="outline" onClick={() => go("flows", model.id)}>
                        编排工作流
                      </Button>
                      {production && (
                        <Button size="sm" variant="outline" onClick={() => void previewModelImpact("delete", model)}>
                          下线/删除模型
                        </Button>
                      )}
                    </>
                  )}
                </div>

                <div className="text-[12px] text-muted-foreground">
                  {production
                    ? "模型保存后由 dbt-duckdb 隔离构建并执行 unique / not_null 测试，通过后发布不可变资产版本。"
                    : "本地样本模式：运行预览不会写入资产，点击「保存并物化」后生成本地数据表。"}
                </div>

                {busy && <div className="text-[12px] text-muted-foreground">正在执行…</div>}
                {error && (
                  <p
                    role="alert"
                    className="rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2 text-[12px] text-destructive"
                  >
                    {error}
                  </p>
                )}
                {result && (
                  <div className="space-y-2.5">
                    <div className="flex flex-wrap items-center gap-2 text-[12px] text-muted-foreground">
                      <span>输入资产</span>
                      {result.inputs.map((k) => (
                        <Badge
                          key={k}
                          variant="secondary"
                          className="cursor-pointer hover:bg-muted"
                          onClick={() => go("catalog", k)}
                        >
                          {all.find((a) => a.id === k)?.name}
                        </Badge>
                      ))}
                    </div>
                    <Grid columns={result.columns} rows={result.rows} />
                  </div>
                )}
              </div>
            ) : (
              <div className="flex flex-1 flex-col items-center justify-center gap-3 p-12 text-center">
                <Layers className="h-6 w-6 text-muted-foreground" />
                <div className="text-sm font-medium">尚未创建 SQL 模型</div>
                <p className="max-w-md text-[12.5px] leading-[19px] text-muted-foreground">
                  SQL 模型将经过验证的加工逻辑固化为可物化、可测试、可发布的资产版本。可以先从左侧新建模型或创建示例模型开始。
                </p>
                <div className="flex flex-wrap justify-center gap-2">
                  <Button size="sm" onClick={() => openSaveModelDialog(false)}>
                    <Plus /> 新建模型
                  </Button>
                  {production && allAssets.length > 0 && (
                    <Button size="sm" variant="outline" disabled={busy} onClick={() => void createExampleModels()}>
                      <Sparkles /> 创建示例模型
                    </Button>
                  )}
                </div>
              </div>
            ))}
        </section>
      </div>

      {/* New / Save as SQL Model Dialog */}
      <Dialog open={modelDialogOpen} onOpenChange={setModelDialogOpen}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{draftModelFromCurrent ? "保存为 SQL 模型" : "新建 SQL 模型"}</DialogTitle>
            <DialogDescription>
              保存为 SQL 模型草稿并加入所选目录；点击「保存并物化」后生成同名数据表。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3 py-1">
            <div className="space-y-1.5">
              <Label className="text-[12px]">模型名称（唯一表名）</Label>
              <Input
                autoFocus
                value={draftModelName}
                placeholder="例如：order_daily_summary"
                onChange={(e) => setDraftModelName(e.target.value)}
              />
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label className="text-[12px]">所属目录（可选）</Label>
                <Pick
                  label="所属目录"
                  value={draftModelFolder}
                  options={folderOptions}
                  onChange={setDraftModelFolder}
                />
              </div>
              <div className="space-y-1.5">
                <Label className="text-[12px]">输出方式</Label>
                <Pick
                  label="输出方式"
                  value={draftModelKind}
                  options={MATERIALIZATION_OPTIONS}
                  onChange={(v) => setDraftModelKind(v as SqlModel["materialization"])}
                />
              </div>
            </div>
            <div className="space-y-1.5">
              <Label className="text-[12px]">业务说明（可选）</Label>
              <Input
                value={draftModelDesc}
                placeholder="说明该模型的统计口径或用途"
                onChange={(e) => setDraftModelDesc(e.target.value)}
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" onClick={() => setModelDialogOpen(false)}>
              取消
            </Button>
            <Button onClick={handleSaveModelDraft}>保存为草稿模型</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* New Folder Dialog */}
      <Dialog open={newFolderOpen} onOpenChange={setNewFolderOpen}>
        <DialogContent className="sm:max-w-sm">
          <DialogHeader>
            <DialogTitle>{folderDialogMode === "rename" ? "重命名目录" : "新建目录"}</DialogTitle>
            <DialogDescription>
              {folderDialogMode === "rename"
                ? "重命名后，该目录下的 SQL 模型与数据表会一并迁移到新名称。"
                : "用于给 SQL 模型和数据表分组，如「销售分析」「财务报表」；分层不是强制的。"}
            </DialogDescription>
          </DialogHeader>
          <Input
            autoFocus
            value={newFolderName}
            placeholder="例如：运营分析"
            onFocus={(e) => e.currentTarget.select()}
            onChange={(e) => setNewFolderName(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && handleAddFolder()}
          />
          <DialogFooter>
            <Button variant="outline" onClick={() => setNewFolderOpen(false)}>
              取消
            </Button>
            <Button onClick={handleAddFolder}>{folderDialogMode === "rename" ? "保存" : "创建目录"}</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {production && model && (
        <TaskScheduleDialog
          open={scheduleModelOpen}
          onOpenChange={setScheduleModelOpen}
          wsId={w.id}
          wsSlug={w.slug}
          kind="model"
          refId={model.id}
          defaultName={model.name}
          defaultOutputName={`${w.slug}.${model.name}`}
          onSaved={() => void refreshWorkspace(w.id).catch(() => undefined)}
        />
      )}

      <ImpactDialog
        open={Boolean(impactTarget)}
        title={
          impactTarget?.action === "delete"
            ? `下线/删除模型影响预览 · ${impactTarget?.modelName ?? ""}`
            : `字段与输出变更影响预览（字段级影响为可能） · ${impactTarget?.modelName ?? ""}`
        }
        description={
          impactTarget?.action === "delete"
            ? "删除或下线模型后已发布资产表会保留，但可能影响以下直接或间接下游（含 MCP 工具与依赖路径）："
            : "检测到模型定义/输出字段或测试变更；以下列出可能受影响的下游表、模型、工作流与 MCP 工具，确认后将构建并发布新版本："
        }
        impact={impactData}
        loading={impactLoading}
        confirmLabel={impactTarget?.action === "delete" ? "确认下线/删除" : "确认保存并构建"}
        destructive={impactTarget?.action === "delete"}
        onCancel={() => setImpactTarget(null)}
        onConfirm={() => void confirmModelImpact()}
        onJump={(kind, id) => {
          setImpactTarget(null);
          if (kind === "asset") go("catalog", id);
          else if (kind === "model") go("models", id);
          else if (kind === "workflow") go("flows", id);
          else if (kind === "tool") go("apps", id);
        }}
      />
    </>
  );
}
