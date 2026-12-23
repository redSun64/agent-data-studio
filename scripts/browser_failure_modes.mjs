// Production-mode isolation tests: 503, 401, network failure and retry.
// Run against a Go-served build (index.html contains window.__ADS_MODE__).
import assert from "node:assert/strict";

const { chromium } = await import(process.env.PLAYWRIGHT_CORE || "playwright-core");
const BASE = process.env.BASE_URL || "http://127.0.0.1:18081";
const CHROME = process.env.CHROME_PATH || "C:/Program Files/Google/Chrome/Application/chrome.exe";
const SENTINEL = JSON.stringify({ workspaces: [{ id: "local-draft", slug: "retail-ops", name: "零售运营数据空间" }] });

const browser = await chromium.launch({ executablePath: CHROME, headless: true });
const results = {};

async function newPage() {
  const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
  await context.addInitScript((sentinel) => {
    try {
      localStorage.setItem("agent-data-studio:prototype:v6", sentinel);
    } catch {}
  }, SENTINEL);
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", (e) => errors.push(String(e)));
  return { context, page, errors };
}

async function assertNoDemoData(page, label) {
  const text = await page.locator("body").innerText();
  assert.ok(!text.includes("零售运营数据空间"), `${label}: demo workspace leaked`);
  assert.ok(!text.includes("retail-ops"), `${label}: demo slug leaked`);
  assert.ok(!text.includes("本地原型"), `${label}: prototype marker leaked`);
  assert.ok(!text.includes("导入第一张表"), `${label}: demo/workbench content leaked`);
  const sentinel = await page.evaluate(() => localStorage.getItem("agent-data-studio:prototype:v6"));
  assert.equal(sentinel, SENTINEL, `${label}: prototype localStorage draft was overwritten`);
}

// A) Health OK, /api/workspaces* -> 503; must show error + retry, never prototype.
{
  const { context, page, errors } = await newPage();
  let fail503 = true;
  await context.route("**/api/workspaces*", (route) => {
    if (fail503) {
      return route.fulfill({
        status: 503,
        contentType: "application/json",
        body: JSON.stringify({ error: { code: "unavailable", message: "模拟后端 503" } }),
      });
    }
    return route.continue();
  });
  await page.goto(BASE + "/", { waitUntil: "domcontentloaded" });
  await page.getByText("无法连接数据工作台服务").waitFor({ timeout: 10000 });
  const errText = await page.locator("body").innerText();
  assert.ok(errText.includes("模拟后端 503"), "503 detail not shown");
  await assertNoDemoData(page, "503");
  fail503 = false;
  await page.getByRole("button", { name: "重试" }).click();
  await page.getByText("生产模式").first().waitFor({ timeout: 10000 });
  const after = await page.locator("body").innerText();
  assert.ok(after.includes("默认工作空间"), "real production workspace not loaded after retry");
  assert.ok(!after.includes("零售运营数据空间"));
  assert.equal(await page.evaluate(() => localStorage.getItem("agent-data-studio:prototype:v6")), SENTINEL, "503 retry overwrote draft");
  assert.deepEqual(errors, []);
  await context.close();
  results.service503Retry = true;
}

// B) 401 -> auth gate; invalid token stays gated; clear token + retry loads real workspace.
{
  const { context, page, errors } = await newPage();
  let force401 = true;
  await context.route("**/api/workspaces*", (route) => {
    if (force401) {
      return route.fulfill({
        status: 401,
        contentType: "application/json",
        body: JSON.stringify({ error: { code: "unauthorized", message: "需要令牌" } }),
      });
    }
    return route.continue();
  });
  await page.goto(BASE + "/", { waitUntil: "domcontentloaded" });
  await page.getByText("访问工作空间需要认证").waitFor({ timeout: 10000 });
  await assertNoDemoData(page, "401");
  force401 = false;
  await page.locator('input[type="password"]').fill("wrong-token");
  const invalid = page.waitForResponse(r => r.url().endsWith("/api/workspaces") && r.status() === 401);
  await page.getByRole("button", { name: "验证并连接" }).click();
  await invalid;
  // Server rejects an explicit invalid token even in local-open mode.
  await page.getByText("访问工作空间需要认证").waitFor({ timeout: 10000 });
  await page.getByText("需要工作空间访问令牌或管理员令牌").waitFor({timeout: 5000});
  await assertNoDemoData(page, "invalid token");
  assert.equal(await page.evaluate(() => sessionStorage.getItem("ads:admin-token") || localStorage.getItem("ads:admin-token")), null);
  await page.getByRole("button", { name: "清除本地令牌" }).click();
  await page.getByText("生产模式").first().waitFor({ timeout: 10000 });
  const after = await page.locator("body").innerText();
  assert.ok(after.includes("默认工作空间"));
  assert.equal(await page.evaluate(() => localStorage.getItem("agent-data-studio:prototype:v6")), SENTINEL, "401 flow overwrote draft");
  assert.deepEqual(errors, []);
  await context.close();
  results.auth401Retry = true;
}

// C) Network failure on health -> error + retry, then production workspace.
{
  const { context, page, errors } = await newPage();
  let abortHealth = true;
  await context.route("**/api/health", (route) => {
    if (abortHealth) return route.abort("failed");
    return route.continue();
  });
  await page.goto(BASE + "/", { waitUntil: "domcontentloaded" });
  await page.getByText("无法连接数据工作台服务").waitFor({ timeout: 10000 });
  await assertNoDemoData(page, "network");
  abortHealth = false;
  await page.getByRole("button", { name: "重试" }).click();
  await page.getByText("生产模式").first().waitFor({ timeout: 10000 });
  assert.ok((await page.locator("body").innerText()).includes("默认工作空间"));
  assert.equal(await page.evaluate(() => localStorage.getItem("agent-data-studio:prototype:v6")), SENTINEL, "network retry overwrote draft");
  assert.deepEqual(errors, []);
  await context.close();
  results.networkRetry = true;
}

console.log(JSON.stringify({ ok: true, base: BASE, ...results }, null, 2));
await browser.close();
