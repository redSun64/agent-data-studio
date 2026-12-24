// Browser acceptance walkthrough for phase 1. Requires a running server and
// `PLAYWRIGHT_CORE` pointing at a playwright-core module (or installed locally).
// Usage: PLAYWRIGHT_CORE=file:///.../playwright-core/index.mjs node scripts/browser_e2e.mjs
import assert from "node:assert/strict";
import path from "node:path";
import { fileURLToPath } from "node:url";

const { chromium } = await import(process.env.PLAYWRIGHT_CORE || "playwright-core");
const BASE = process.env.BASE_URL || "http://127.0.0.1:18081";
const CHROME = process.env.CHROME_PATH || "C:/Program Files/Google/Chrome/Application/chrome.exe";
const here = path.dirname(fileURLToPath(import.meta.url));
const fixtures = path.resolve(here, "..", "fixtures");
const screenshots = process.env.SCREENSHOT_DIR || path.resolve(here, "..", "docs", "reports", "screenshots");

function expectPath(url) {
  return new URL(url).pathname;
}

const browser = await chromium.launch({ executablePath: CHROME, headless: true });
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
const page = await context.newPage();
const pageErrors = [];
page.on("pageerror", (e) => pageErrors.push(String(e)));
const summary = {};

try {
  await page.goto(BASE + "/", { waitUntil: "networkidle" });
  const body0 = await page.locator("body").innerText();
  assert.ok(body0.includes("生产模式"), "production mode marker missing");
  await page.getByRole("button", { name: /连接数据源/ }).first().click();
  await page.getByRole("dialog").first().waitFor({state:"visible",timeout:5000});
  await page.goto(BASE + "/", { waitUntil: "networkidle" });
  summary.emptyWorkspace = body0.includes("导入第一张表");

  // 1) Import CSV through real backend preview + type correction UI.
  await page.getByRole("button", { name: /导入文件/ }).first().click();
  await page.getByText("选择或拖入 CSV").waitFor();
  await page.setInputFiles('input[type="file"]', path.join(fixtures, "orders.csv"));
  await page.getByRole("button", { name: "确认导入" }).waitFor({ timeout: 15000 });
  const previewText = await page.locator("body").innerText();
  assert.ok(previewText.includes("BIGINT") && previewText.includes("DATE") && previewText.includes("TIMESTAMP"), "inferred types not shown");
  const typeControls = await page.locator('[aria-label^="类型 "]').count();
  assert.ok(typeControls >= 6, `expected type correction controls, got ${typeControls}`);
  await page.locator("label", { hasText: "目标表名" }).locator("input").fill("orders");
  const importRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/import" && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: "确认导入" }).click();
  const importResp = await importRespP;
  assert.equal(importResp.status(), 201);
  await page.waitForFunction(() => document.body.innerText.includes("数据目录"));
  await page.getByText("orders", { exact: true }).first().waitFor({ timeout: 10000 });
  summary.importedAsset = "orders";
  await page.screenshot({ path: path.join(screenshots, "01-asset.png"), fullPage: true }).catch(() => {});

  // 2) Run a real DuckDB query from the SQL editor (Monaco) and verify 150.
  await page.getByRole("button", { name: "SQL 编辑器" }).click();
  await page.getByRole("button", { name: "新建查询" }).click();
  await page.locator(".monaco-editor").first().waitFor({ timeout: 10000 });
  await page.waitForTimeout(600);
  const sql = "SELECT store, SUM(amount) AS gmv FROM main.orders WHERE status = 'paid' GROUP BY store ORDER BY store";
  const monacoOk = await page.evaluate(() => Boolean(window.monaco));
  assert.ok(monacoOk, "Monaco global not available");
  await page.evaluate((text) => {
    const models = window.monaco.editor.getModels();
    if (!models.length) throw new Error("no Monaco model");
    models[0].setValue(text);
  }, sql);
  await page.waitForTimeout(300);
  const queryRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/query" && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: "运行预览" }).click();
  const queryResp = await queryRespP;
  assert.equal(queryResp.status(), 200);
  const qjson = await queryResp.json();
  assert.equal(qjson.rows[0].gmv, 150);
  await page.waitForTimeout(300);
  const afterQuery = await page.locator("body").innerText();
  assert.ok(afterQuery.includes("150") && afterQuery.includes("gmv"), "query result not rendered");
  summary.sqlPreviewGmv = qjson.rows[0].gmv;
  summary.sqlQueryInputs = qjson.inputs.length;

  // 3) Create a tool, debug it with real backend, and leave it saved.
  await page.getByRole("button", { name: "工具开发" }).click();
  await page.getByRole("button", { name: /^新建/ }).first().click();
  const createToolRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/tools" && r.request().method() === "POST",
  );
  await page.getByRole("menuitem", { name: /平台内置存储/ }).click();
  const createToolResp = await createToolRespP;
  assert.ok([200, 201].includes(createToolResp.status()), `create tool status ${createToolResp.status()}`);
  await page.waitForTimeout(400);
  await page.keyboard.press("Escape"); // close schema sheet if open
  await page.getByText("query_orders").first().waitFor();
  await page.getByRole("button", { name: "实时调试" }).click();
  await page.getByText("实时调试台").waitFor();
  const debugRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/tools/debug" && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: /运行 Tool 测试/ }).click();
  const debugResp = await debugRespP;
  assert.equal(debugResp.status(), 200);
  const debugJson = await debugResp.json();
  assert.equal(debugJson.rows.length, 3);
  await page.waitForTimeout(300);
  summary.toolDebugRows = debugJson.rows.length;
  await page.keyboard.press("Escape");
  await page.waitForTimeout(300);

  // 4) Create an endpoint, authorize the tool, issue a token, publish.
  await page.getByRole("button", { name: "端点与发布" }).click();
  await page.getByRole("button", { name: "新建端点" }).first().click();
  const dialog = page.getByRole("dialog");
  await dialog.waitFor();
  const inputs = dialog.locator("input");
  await inputs.nth(0).fill("orders-mcp");
  await inputs.nth(1).fill("Orders MCP");
  const createEpRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/endpoints" && r.request().method() === "POST",
  );
  await dialog.getByRole("button", { name: "创建端点" }).click();
  assert.equal((await createEpRespP).status(), 201);
  await page.getByRole("heading", { name: "Orders MCP" }).waitFor();

  const toolLabel = page.locator("label", { hasText: "query_orders" }).first();
  await toolLabel.waitFor({ timeout: 10000 });
  const patchRespP = page.waitForResponse(
    (r) => expectPath(r.url()).startsWith("/api/workspaces/default/endpoints/") && r.request().method() === "PATCH",
  );
  await toolLabel.locator('button[role="checkbox"]').click();
  assert.equal((await patchRespP).status(), 200);
  await page.waitForTimeout(400);
  assert.ok((await page.locator("body").innerText()).includes("1 工具"), "tool authorization count not updated");

  await page.getByRole("tab", { name: /访问凭据/ }).click();
  await page.getByPlaceholder(/凭据备注/).fill("browser-client");
  const tokenRespP = page.waitForResponse(
    (r) => expectPath(r.url()).endsWith("/tokens") && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: /签发新 Token/ }).click();
  const tokenResp = await tokenRespP;
  assert.equal(tokenResp.status(), 201);
  const tokenJson = await tokenResp.json();
  await page.locator("code", { hasText: "ads_live_" }).first().waitFor({ timeout: 10000 });
  summary.issuedTokenPrefix = tokenJson.token.slice(0, 12);

  const releaseRespP = page.waitForResponse(
    (r) => expectPath(r.url()) === "/api/workspaces/default/releases" && r.request().method() === "POST",
  );
  await page.getByRole("button", { name: /发布新版本/ }).click();
  const releaseResp = await releaseRespP;
  assert.equal(releaseResp.status(), 201);
  const releaseJson = await releaseResp.json();
  assert.equal(releaseJson.version, "v1.1.0");
  await page.getByText("v1.1.0").first().waitFor({ timeout: 10000 });
  const endpointPageText = await page.locator("body").innerText();
  assert.ok(endpointPageText.includes(`${BASE}/mcp/default/orders-mcp`), "MCP URL not shown");
  summary.releaseVersion = releaseJson.version;
  await page.screenshot({ path: path.join(screenshots, "02-endpoints.png"), fullPage: true }).catch(() => {});

  // 5) Real MCP call with the browser-created token, plus unauthenticated rejection.
  const mcpUrl = `${BASE}/mcp/default/orders-mcp`;
  const mcpRes = await fetch(mcpUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      Authorization: `Bearer ${tokenJson.token}`,
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "query_orders", arguments: { limit: 20 } },
    }),
  });
  assert.equal(mcpRes.status, 200);
  const mcpJson = await mcpRes.json();
  const toolOut = JSON.parse(mcpJson.result.content[0].text);
  assert.equal(toolOut.rows.length, 3);
  const noAuth = await fetch(mcpUrl, {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
  });
  assert.equal(noAuth.status, 401);
  summary.mcpRows = toolOut.rows.length;
  summary.mcpNoAuth401 = true;

  // 6) Clear browser storage and reload: everything is reloaded from server.
  await page.evaluate(() => localStorage.clear());
  await page.reload({ waitUntil: "networkidle" });
  assert.ok((await page.locator("body").innerText()).includes("生产模式"));
  await page.getByRole("button", { name: "端点与发布" }).click();
  await page.getByRole("heading", { name: "Orders MCP" }).waitFor({ timeout: 10000 });
  await page.getByText("v1.1.0").first().waitFor();
  summary.reloadAfterStorageClear = true;
  assert.deepEqual(pageErrors, [], `page errors: ${pageErrors.join("\n")}`);

  console.log(JSON.stringify({ ok: true, browser: "Chrome headless", base: BASE, ...summary }, null, 2));
} finally {
  await browser.close();
}
