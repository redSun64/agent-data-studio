import init from "sql.js";
import url from "sql.js/dist/sql-wasm.wasm?url";
import type { DataAsset } from "@/types/studio";
const quote = (s: string) => '"' + s.replaceAll('"', '""') + '"';
self.onmessage = async ({
  data,
}: {
  data: { sql: string; tables: DataAsset[]; bindings: Record<string, string | number> };
}) => {
  try {
    const SQL = await init({ locateFile: () => url });
    const db = new SQL.Database();
    // SQLite database slots 0 and 1 are reserved for main and temp.
    const schemas = new Set(["main"]);
    const ids = new Map<string, string>();
    for (const t of data.tables) {
      const schema = t.schema || "main";
      if (!schemas.has(schema)) {
        db.run("ATTACH ':memory:' AS " + quote(schema));
        schemas.add(schema);
      }
      if (!t.columns.length) continue;
      const name = quote(schema) + "." + quote(t.name);
      db.run(
        "CREATE TABLE " +
          name +
          " (" +
          t.columns
            .map(
              (c) =>
                quote(c.name) +
                " " +
                (/int|float|number|double|real|decimal/i.test(c.type) ? "NUMERIC" : "TEXT"),
            )
            .join(",") +
          ")",
      );
      const root = db.exec(
        "SELECT rootpage FROM " +
          quote(schema) +
          ".sqlite_master WHERE type='table' ORDER BY rowid DESC LIMIT 1",
      )[0].values[0][0];
      ids.set([...schemas].indexOf(schema) + (schema === "main" ? 0 : 1) + ":" + root, t.id);
      const stmt = db.prepare("INSERT INTO " + name + " VALUES (" + t.columns.map(() => "?").join(",") + ")");
      for (const r of t.sampleRows)
        stmt.run(
          t.columns.map((c) =>
            typeof r[c.name] === "boolean"
              ? Number(r[c.name])
              : ((r[c.name] as string | number | null) ?? null),
          ),
        );
      stmt.free();
    }
    db.run("PRAGMA query_only=ON");
    const sql = data.sql
      .trim()
      .replace(/;+\s*$/, "")
      .replace(/DATE_TRUNC\('day',\s*([.\w]+)\)::DATE/gi, "date($1)")
      .replace(/CAST\((:\w+|'[^']*') AS DATE\)/gi, "date($1)");
    if (!/^(select|with)\b/i.test(sql)) throw Error("仅支持 SELECT 或 WITH 查询");
    const wrapped = "SELECT * FROM (\n" + sql + "\n) LIMIT 1001";
    const plan = db.exec("EXPLAIN " + wrapped)[0];
    const inputs = [
      ...new Set(
        plan.values
          .filter((r) => r[1] === "OpenRead")
          .map((r) => ids.get(r[4] + ":" + r[3]))
          .filter(Boolean),
      ),
    ];
    const stmt = db.prepare(wrapped);
    stmt.bind(data.bindings);
    const names = stmt.getColumnNames();
    const rows: Record<string, unknown>[] = [];
    while (stmt.step()) rows.push(stmt.getAsObject());
    if (rows.length > 1000) throw Error("演示最多返回 1000 行，请聚合或添加 LIMIT");
    const columns = names.map((name) => ({
      name,
      type: typeof rows.find((r) => r[name] != null)?.[name] === "number" ? "NUMBER" : "TEXT",
      nullable: true,
    }));
    self.postMessage({ columns, rows, inputs });
  } catch (e) {
    self.postMessage({ error: String(e) });
  }
};
