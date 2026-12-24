import { Button } from "@/components/ui/button";
import { Select, SelectTrigger, SelectValue, SelectContent, SelectItem } from "@/components/ui/select";
import { TableHeader, TableHead, TableBody, TableRow, TableCell } from "@/components/ui/table";
import { useStudio } from "@/lib/store";
import type { DataAsset, NavPageId } from "@/types/studio";
import { useEffect, useRef, type ReactNode } from "react";
export function useDesk() {
  const { workspace: w, state, dispatch, production, refreshWorkspace } = useStudio();
  const active = useRef(true);
  useEffect(() => {
    active.current = true;
    return () => {
      active.current = false;
    };
  }, []);
  const isCurrent = () => active.current;
  return {
    w,
    isCurrent,
    state,
    dispatch,
    go: (page: NavPageId, focus?: string) => active.current && dispatch({ type: "SET_PAGE", page, focus }),
    patch: (changes: Partial<typeof w>) =>
      active.current && dispatch({ type: "PATCH", changes, workspaceId: w.id }),
    production,
    refreshWorkspace,
  };
}
export function Pick({
  value,
  options,
  onChange,
  label,
  className,
}: {
  value: string;
  options: [string, ReactNode][];
  onChange: (v: string) => void;
  label: string;
  className?: string;
}) {
  return (
    <Select value={value} onValueChange={onChange}>
      <SelectTrigger aria-label={label} className={className ?? "w-full min-w-0 text-[13px]"}>
        <SelectValue placeholder={label} />
      </SelectTrigger>
      <SelectContent>
        {options.map(([k, v]) => (
          <SelectItem key={k} value={k}>
            {v ?? k}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}
export function Head({
  title,
  description,
  children,
}: {
  title: string;
  description?: string;
  children?: ReactNode;
}) {
  return (
    <div className="mb-5 flex flex-wrap items-center justify-between gap-3 border-b pb-3.5">
      <div className="min-w-0 space-y-0.5">
        <h1 className="text-[22px] leading-[30px] font-semibold tracking-[-0.02em] text-foreground 2xl:text-[24px] 2xl:leading-[32px]">
          {title}
        </h1>
        {description ? <p className="text-[13px] leading-[20px] font-normal text-muted-foreground">{description}</p> : null}
      </div>
      {children ? <div className="flex flex-wrap items-center gap-2">{children}</div> : null}
    </div>
  );
}
export function Grid({ columns, rows }: { columns: DataAsset["columns"]; rows: DataAsset["sampleRows"] }) {
  return (
    <div className="min-w-0 overflow-hidden rounded-lg border bg-card">
      <div className="ads-grid-scroll max-h-80 overflow-auto">
        <table data-slot="table" className="w-max min-w-full caption-bottom text-[14px]">
          <TableHeader className="sticky top-0 z-10 bg-muted/95 backdrop-blur">
            <TableRow className="hover:bg-transparent">
              {columns.map((c) => (
                <TableHead key={c.name} className="whitespace-nowrap">
                  <span className="text-foreground">{c.name}</span>{" "}
                  <span className="ml-1 font-mono text-[11.5px] font-normal text-muted-foreground">{c.type}</span>
                </TableHead>
              ))}
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.slice(0, 100).map((r, i) => (
              <TableRow key={i}>
                {columns.map((c) => {
                  const raw = r[c.name];
                  const text =
                    raw == null
                      ? ""
                      : typeof raw === "object"
                        ? JSON.stringify(raw)
                        : String(raw);
                  const display = text.length > 120 ? `${text.slice(0, 120)}…` : text;
                  return (
                    <TableCell
                      key={c.name}
                      className="max-w-64 truncate whitespace-nowrap tabular-nums"
                      title={text || undefined}
                    >
                      {raw == null ? (
                        <span className="font-mono text-[12px] text-muted-foreground/70">NULL</span>
                      ) : (
                        display
                      )}
                    </TableCell>
                  );
                })}
              </TableRow>
            ))}
          </TableBody>
        </table>
      </div>
      <p className="border-t bg-muted/20 px-3.5 py-2 text-[12px] text-muted-foreground tabular-nums">
        {rows.length} 行样本{rows.length > 100 ? " · 展示前 100 行" : ""} · {columns.length} 列（可左右拖动底部滚动条查看全部字段）
      </p>
    </div>
  );
}
export function ListItem({
  active,
  children,
  onClick,
  className,
}: {
  active?: boolean;
  children: ReactNode;
  onClick: () => void;
  className?: string;
}) {
  return (
    <Button
      size="sm"
      variant={active ? "secondary" : "ghost"}
      className={
        "w-full justify-start font-normal min-w-0 h-8 px-2.5 text-[13px] " + (className ?? "")
      }
      onClick={onClick}
    >
      {typeof children === "string" ? (
        <span className="truncate" title={children}>
          {children}
        </span>
      ) : (
        children
      )}
    </Button>
  );
}
