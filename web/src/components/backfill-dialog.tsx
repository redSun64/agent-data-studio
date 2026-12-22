import { useEffect, useState } from "react";
import { CalendarRange, Play } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import type { Pipeline } from "@/types/studio";

interface Props {
  open: boolean;
  pipeline: Pipeline;
  onOpenChange: (open: boolean) => void;
  onSubmit: (payload: {
    streams: string[];
    startDate: string;
    endDate: string;
    concurrency: number;
  }) => void;
}

export function BackfillDialog({ open, pipeline, onOpenChange, onSubmit }: Props) {
  const [selected, setSelected] = useState<string[]>([]);
  const [startDate, setStartDate] = useState("2026-12-15");
  const [endDate, setEndDate] = useState("2026-12-21");
  const [concurrency, setConcurrency] = useState("2");

  useEffect(() => {
    if (open) {
      setSelected(pipeline.streams.map((s) => `${s.sourceSchema}.${s.sourceTable}`));
    }
  }, [open, pipeline]);

  const toggle = (key: string) => {
    setSelected((prev) => (prev.includes(key) ? prev.filter((x) => x !== key) : [...prev, key]));
  };

  const handleConfirm = () => {
    if (!selected.length) {
      toast.error("请至少选择一张需要补数的表");
      return;
    }
    onSubmit({
      streams: selected,
      startDate,
      endDate,
      concurrency: Number(concurrency) || 2,
    });
    onOpenChange(false);
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2 text-sm">
            <CalendarRange className="h-4 w-4" />
            补数据（Backfill） · <span className="font-mono">{pipeline.name}</span>
          </DialogTitle>
          <DialogDescription className="text-2xs">
            按业务日期窗口重跑指定表，目标端采用幂等 Upsert / 分区覆盖，不会影响实时主位点。
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4 py-1">
          <div className="space-y-2">
            <Label className="text-2xs">选择参与补数的表 ({selected.length}/{pipeline.streams.length})</Label>
            <div className="space-y-1.5 rounded-md border p-2.5">
              {pipeline.streams.map((s) => {
                const key = `${s.sourceSchema}.${s.sourceTable}`;
                return (
                  <label key={s.id} className="flex cursor-pointer items-center gap-2 rounded px-1.5 py-1 hover:bg-muted/40">
                    <Checkbox checked={selected.includes(key)} onCheckedChange={() => toggle(key)} />
                    <span className="font-mono text-2xs">{key}</span>
                    <span className="ml-auto font-mono text-3xs text-muted-foreground">→ {s.targetTable}</span>
                  </label>
                );
              })}
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <Label className="text-2xs">开始日期</Label>
              <Input type="date" value={startDate} onChange={(e) => setStartDate(e.target.value)} className="h-8 font-mono text-xs" />
            </div>
            <div className="space-y-1.5">
              <Label className="text-2xs">结束日期</Label>
              <Input type="date" value={endDate} onChange={(e) => setEndDate(e.target.value)} className="h-8 font-mono text-xs" />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label className="text-2xs">并发批次数</Label>
            <Select value={concurrency} onValueChange={setConcurrency}>
              <SelectTrigger className="h-8 text-xs">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="1">1 并发（最稳妥，保护源库）</SelectItem>
                <SelectItem value="2">2 并发（默认推荐）</SelectItem>
                <SelectItem value="4">4 并发（高速回溯）</SelectItem>
              </SelectContent>
            </Select>
          </div>
        </div>

        <DialogFooter>
          <Button variant="outline" size="sm" onClick={() => onOpenChange(false)}>取消</Button>
          <Button size="sm" className="gap-1.5" onClick={handleConfirm}>
            <Play className="h-3.5 w-3.5" /> 提交补数据实例
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
