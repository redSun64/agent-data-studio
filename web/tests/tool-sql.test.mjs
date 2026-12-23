import { test } from "node:test";
import assert from "node:assert/strict";
import { renderToolSql as render, parseToolSql } from "../src/lib/tool-sql.ts";

const params = [
  { name: "region", type: "string", defaultValue: "华东" },
  { name: "n", type: "number" },
  { name: "enabled", type: "boolean" },
];
const sql = "select 1 where true {{if .region}} AND region=:region{{end}}";
test("defaults, explicit blank and independent SQL bindings", () => {
  assert.equal(render(sql, params, {}).bindings.region, "华东");
  assert.equal(render(sql, params, { region: " " }).sql.trim(), "select 1 where true");
  const v = "O'Reilly {{end}}";
  const result = render(sql, params, { region: v });
  assert.ok(result.sql.endsWith("region=:region"));
  assert.equal(result.bindings.region, v);
  assert.ok(result.renderedSql.includes("O''Reilly"));
});
test("false and zero, nested branches and comparisons", () => {
  const q = "{{if .enabled}}{{if ge .n 2}}high{{else}}low{{end}}{{else}}off{{end}}";
  assert.equal(render(q, params, { enabled: "false", n: 4 }).sql, "off");
  assert.equal(render(q, params, { enabled: true, n: 0 }).sql, "low");
  assert.equal(render(q, params, { enabled: "1", n: 2 }).sql, "high");
  assert.equal(render('{{if eq .region "华东"}}yes{{end}}', params, {}).sql, "yes");
});
test("ignore SQL comments, casts and literals", () => {
  const q = "select ':skip {{if .a}}', :n::int /* :ignore */ -- {{end}}";
  assert.equal(render(q, params, { n: 2 }).renderedSql, q.replace(":n", "2"));
});
test("validate all branches without evaluating raw substitutions", () => {
  assert.deepEqual(parseToolSql("{{if .enabled}}:absent{{end}}", params).missing, ["absent"]);
  for (const q of [
    "{{if .region}}",
    "{{else}}",
    "{{.region}}",
    "{{end}}",
    "{{if .n}}{{else}}{{else}}{{end}}",
  ])
    assert.throws(() => render(q, params, {}));
});
