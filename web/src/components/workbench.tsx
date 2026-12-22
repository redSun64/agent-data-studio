import { Button } from "@/components/ui/button";
import { Select, SelectTrigger, SelectValue, SelectContent, SelectItem } from "@/components/ui/select";
import { Table, TableHeader, TableHead, TableBody, TableRow, TableCell } from "@/components/ui/table";
import { useStudio } from "@/lib/store";
import type { DataAsset, NavPageId } from "@/types/studio";
import { useEffect, useRef, type ReactNode } from "react";
export function useDesk() {
  const { workspace: w, state, dispatch } = useStudio();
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
  };
}
export function Pick({
  value,
  options,
  onChange,
  label,
}: {
  value: string;
  options: string[][];
  onChange: (v: string) => void;
  label: string;
}) {
  return (
    <Select value={value} onValueChange={onChange}>
      <SelectTrigger aria-label={label} className="w-full min-w-0 text-xs">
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
export function Head({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="flex items-center gap-2 flex-wrap mb-5">
      <h1 className="text-xl font-semibold mr-auto">{title}</h1>
      {children}
    </div>
  );
}
export function Grid({ columns, rows }: { columns: DataAsset["columns"]; rows: DataAsset["sampleRows"] }) {
  return (
    <div className="max-h-80 overflow-auto rounded-lg border">
      <Table>
        <TableHeader>
          <TableRow className="bg-muted/50">
            {columns.map((c) => (
              <TableHead key={c.name}>
                {c.name} <span className="text-muted-foreground text-3xs">{c.type}</span>
              </TableHead>
            ))}
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.slice(0, 100).map((r, i) => (
            <TableRow key={i}>
              {columns.map((c) => (
                <TableCell key={c.name} className="max-w-64 truncate">
                  {String(r[c.name] ?? "NULL")}
                </TableCell>
              ))}
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <p className="sub px-3 py-2">
        {rows.length} 行样本{rows.length > 100 ? " · 展示前 100 行" : ""}
      </p>
    </div>
  );
}
export function ListItem({
  active,
  children,
  onClick,
}: {
  active?: boolean;
  children: ReactNode;
  onClick: () => void;
}) {
  return (
    <Button
      size="sm"
      variant={active ? "secondary" : "ghost"}
      className="w-full justify-start font-normal min-w-0"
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
