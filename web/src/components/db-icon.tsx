import { FileSpreadsheet, Globe, HardDrive } from "lucide-react";
import clickhouseIcon from "@/assets/db-icons/clickhouse.svg";
import damengIcon from "@/assets/db-icons/dameng.svg";
import duckdbIcon from "@/assets/db-icons/duckdb.svg";
import kingbaseIcon from "@/assets/db-icons/kingbase.svg";
import mssqlIcon from "@/assets/db-icons/mssql.svg";
import mysqlIcon from "@/assets/db-icons/mysql.svg";
import oceanbaseIcon from "@/assets/db-icons/oceanbase.svg";
import oracleIcon from "@/assets/db-icons/oracle.svg";
import postgresIcon from "@/assets/db-icons/postgres.svg";
import redisIcon from "@/assets/db-icons/redis.svg";
import { cn } from "@/lib/utils";
import type { ConnectorKind } from "@/types/studio";

const ICON_MAP: Partial<Record<ConnectorKind, string>> = {
  mysql: mysqlIcon,
  postgres: postgresIcon,
  dm: damengIcon,
  kingbase: kingbaseIcon,
  oracle: oracleIcon,
  sqlserver: mssqlIcon,
  oceanbase: oceanbaseIcon,
  redis: redisIcon,
  duckdb: duckdbIcon,
  clickhouse: clickhouseIcon,
};

export function DbIcon({
  kind,
  size = "md",
  className,
}: {
  kind: ConnectorKind;
  size?: "xs" | "sm" | "md" | "lg";
  className?: string;
}) {
  const boxClass = {
    xs: "h-4 w-4",
    sm: "h-5 w-5",
    md: "h-9 w-9 rounded-lg border bg-background p-1.5",
    lg: "h-10 w-10 rounded-lg border bg-background p-1.5",
  }[size];

  const imgClass = size === "xs" ? "h-3.5 w-3.5" : size === "sm" ? "h-4 w-4" : "h-full w-full";
  const src = ICON_MAP[kind];

  if (src) {
    return (
      <span className={cn("inline-flex shrink-0 items-center justify-center", boxClass, className)}>
        <img src={src} alt={kind} className={cn("object-contain", imgClass)} />
      </span>
    );
  }

  const FallbackIcon =
    kind === "http" ? Globe : kind === "csv" ? FileSpreadsheet : HardDrive;

  return (
    <span className={cn("inline-flex shrink-0 items-center justify-center text-muted-foreground", boxClass, className)}>
      <FallbackIcon className={imgClass} />
    </span>
  );
}
