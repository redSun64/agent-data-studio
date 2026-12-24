import type { Connection, ConnectorKind, SqlDialect } from "@/types/studio";

export type DialectFamily = "postgresql" | "mysql" | "sqlserver";

export const SUPPORTED_KINDS: ConnectorKind[] = [
  "postgres",
  "kingbase",
  "mysql",
  "oceanbase",
  "sqlserver",
];

export function connectionFamily(
  c?: Pick<Connection, "kind" | "dialect"> | { kind?: string; dialect?: string } | null,
): DialectFamily | "" {
  if (!c) return "";
  switch (c.kind) {
    case "postgres":
    case "kingbase":
      return "postgresql";
    case "mysql":
    case "oceanbase":
      return "mysql";
    case "sqlserver":
      return "sqlserver";
    default:
      if (c.dialect === "postgres") return "postgresql";
      if (c.dialect === "mysql") return "mysql";
      if (c.dialect === "sqlserver") return "sqlserver";
      return "";
  }
}

export function isSupportedConnectionKind(kind?: string): boolean {
  return Boolean(connectionFamily({ kind }));
}

export function isSupportedSyncConnection(
  c?: Pick<Connection, "kind" | "dialect" | "allowSync" | "allowDirectQuery"> | null,
): boolean {
  return Boolean(c && c.allowSync === true && c.allowDirectQuery !== true && connectionFamily(c));
}

export function familyLabel(family: string): string {
  switch (family) {
    case "postgresql":
      return "PostgreSQL";
    case "mysql":
      return "MySQL";
    case "sqlserver":
      return "SQL Server";
    default:
      return family || "未接入";
  }
}

export function defaultSchemaForConnection(
  c?: Pick<Connection, "kind" | "dialect" | "schema" | "database"> | null,
): string {
  if (!c) return "";
  const family = connectionFamily(c);
  if (c.schema?.trim()) return c.schema.trim();
  if (family === "postgresql") return "public";
  if (family === "sqlserver") return "dbo";
  if (family === "mysql") return c.database?.trim() || "";
  return "";
}

export function quoteIdent(dialect: SqlDialect | string, name: string): string {
  if (dialect === "mysql") return "`" + name.replaceAll("`", "``") + "`";
  if (dialect === "sqlserver") return "[" + name.replaceAll("]", "]]") + "]";
  return '"' + name.replaceAll('"', '""') + '"';
}

export function defaultTlsForKind(kind?: string): string {
  return connectionFamily({ kind }) === "sqlserver" ? "require" : "prefer";
}

export function tlsModesForKind(kind?: string): string[] {
  return connectionFamily({ kind }) === "sqlserver"
    ? ["require", "verify-full", "disable"]
    : ["prefer", "require", "verify-full", "disable"];
}

export function secretRefEnvName(kind?: string): string {
  switch (kind) {
    case "mysql":
      return "env:ADS_MYSQL_PASSWORD";
    case "oceanbase":
      return "env:ADS_OCEANBASE_PASSWORD";
    case "kingbase":
      return "env:ADS_KINGBASE_PASSWORD";
    case "sqlserver":
      return "env:ADS_MSSQL_PASSWORD";
    default:
      return "env:ADS_PG_PASSWORD";
  }
}
