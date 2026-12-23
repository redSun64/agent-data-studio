import type { ToolParam } from "../types/studio";

type Value = string | number | boolean;
type Condition = { name: string; op?: string; rhs?: Value };
type Part = string | { bind: string } | Condition | { action: "else" | "end" };

// Only control flow is allowed. SQL literals, identifiers and comments stay opaque.
const tokens =
  /'(?:''|[^'])*'|"(?:""|[^"])*"|\x60(?:\x60\x60|[^\x60])*\x60|--[^\n]*|\/\*[\s\S]*?\*\/|::|:([a-z_]\w*)|\{\{([\s\S]*?)\}\}|\{\{|\}\}/gi;
function condition(tag: string): Condition {
  const m =
    /^if\s+(?:(eq|ne|gt|ge|lt|le)\s+)?\.([A-Za-z_]\w*)(?:\s+("(?:\\.|[^"\\])*"|true|false|-?\d+(?:\.\d+)?))?$/.exec(
      tag,
    );
  if (!m || !!m[1] !== !!m[3]) throw Error('条件格式应为 {{if .参数名}} 或 {{if eq .参数名 "值"}}');
  return { name: m[2], op: m[1], rhs: m[3] && JSON.parse(m[3]) };
}

export function parseToolSql(text: string, params: ToolParam[]) {
  const parts: Part[] = [];
  const stack: boolean[] = [];
  const names = new Set<string>();
  const controls = new Set<string>();
  let start = 0;
  for (const match of text.matchAll(tokens)) {
    const [token, bind, raw] = match;
    if (token === "{{" || token === "}}") throw Error("模板括号未配对");
    if (!bind && raw === undefined) continue;
    parts.push(text.slice(start, match.index));
    start = match.index! + token.length;
    if (bind) {
      names.add(bind);
      parts.push({ bind });
      continue;
    }
    const tag = raw.trim();
    if (tag === "else" || tag === "end") {
      if (!stack.length) throw Error(tag + " 缺少对应的 if");
      if (tag === "end") stack.pop();
      else {
        if (stack[stack.length - 1]) throw Error("同一条件只能有一个 else");
        stack[stack.length - 1] = true;
      }
      parts.push({ action: tag });
    } else {
      const c = condition(tag);
      controls.add(c.name);
      names.add(c.name);
      parts.push(c);
      stack.push(false);
    }
  }
  if (stack.length) throw Error("条件缺少 {{end}}");
  parts.push(text.slice(start));
  const defined = new Map(params.map((p) => [p.name, p]));
  if (defined.size !== params.length) throw Error("参数名重复");
  const missing = [...names].filter((name) => !defined.has(name));
  return { parts, missing, controls: [...controls] };
}

function matches(c: Condition, v: Value) {
  const rhs = c.rhs;
  if (!c.op || rhs === undefined) return !!v;
  if (v === "" && typeof rhs !== "string") return false;
  if (typeof v !== typeof rhs) throw Error(c.name + " 的比较值类型不匹配");
  switch (c.op) {
    case "eq":
      return v === rhs;
    case "ne":
      return v !== rhs;
    case "gt":
      return v > rhs;
    case "ge":
      return v >= rhs;
    case "lt":
      return v < rhs;
    case "le":
      return v <= rhs;
    default:
      throw Error("未知比较条件");
  }
}

export function renderToolSql(text: string, params: ToolParam[], input: Record<string, unknown>) {
  if (!input || typeof input !== "object" || Array.isArray(input)) throw Error("调用参数应为 JSON 对象");
  const { parts, missing } = parseToolSql(text, params);
  if (missing.length) throw Error("缺少参数定义 " + missing.join(", "));
  const values = new Map<string, Value>();
  for (const p of params) {
    const raw = Object.prototype.hasOwnProperty.call(input, p.name)
      ? (input[p.name] ?? "")
      : (p.defaultValue ?? "");
    if (typeof raw === "object") throw Error(p.name + " 需要单个值");
    const blank = String(raw).trim() === "";
    if (p.required && blank) throw Error("请填写 " + p.name);
    let v: Value = blank ? "" : String(raw);
    if (!blank && p.type === "number") {
      v = Number(String(raw));
      if (!Number.isFinite(v)) throw Error("请填写数字 " + p.name);
    }
    if (!blank && p.type === "boolean") {
      if (!/^(true|false|1|0)$/i.test(String(raw))) throw Error(p.name + " 请填写 true 或 false");
      v = /^(true|1)$/i.test(String(raw));
    }
    values.set(p.name, v);
  }
  let sql = "",
    renderedSql = "",
    active = true,
    hits = 0,
    total = 0;
  const parents: boolean[] = [];
  const bindings: Record<string, string | number> = Object.create(null);
  for (const part of parts) {
    if (typeof part === "string") {
      if (active) {
        sql += part;
        renderedSql += part;
      }
    } else if ("action" in part) {
      active = part.action === "else" ? parents[parents.length - 1] && !active : parents.pop()!;
    } else if ("bind" in part) {
      if (!active) continue;
      const v = values.get(part.bind)!;
      bindings[part.bind] = typeof v === "boolean" ? Number(v) : v;
      sql += ":" + part.bind;
      renderedSql += typeof v === "string" ? "'" + v.replaceAll("'", "''") + "'" : String(Number(v));
    } else {
      parents.push(active);
      if (active) total++;
      active = active && matches(part, values.get(part.name)!);
      if (active) hits++;
    }
  }
  return { sql, renderedSql, bindings, hits, total };
}
