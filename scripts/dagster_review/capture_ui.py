#!/usr/bin/env python3
"""ADS_UI_CAPTURE hook for the isolated Linux Compose fixture."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys

SCRIPT = r"""
const puppeteer = require('puppeteer');
(async () => {
  const browser = await puppeteer.launch({executablePath: process.env.CHROME_PATH,
    args: ['--no-sandbox', '--disable-dev-shm-usage']});
  try {
    const page = await browser.newPage();
    await page.setViewport({width: 1440, height: 960});
    await page.goto(process.argv[2] + '/?ws=default&page=schedule');
    await page.waitForFunction(() => document.body.innerText.includes('Dagster OSS') &&
      document.body.innerText.includes('rel-'), {timeout: 20000});
    await page.evaluate(() => Array.from(document.querySelectorAll('span'))
      .find(el => el.textContent.includes('Dagster OSS')).scrollIntoView({block:'center'}));
    const text = await page.evaluate(() => document.body.innerText);
    const png = await page.screenshot({encoding: 'base64'});
    console.log(JSON.stringify({text, url: page.url(), png}));
  } finally { await browser.close(); }
})().catch(err => {console.error(err);process.exit(1);});
"""

url, case, dest = sys.argv[1:]
output = Path(dest)
raw = subprocess.check_output([
    "docker", "run", "--rm", "--pull=never", "--network=host", "-i", "--entrypoint=node",
    os.environ.get("ADS_CHROME_IMAGE", "browserless/chrome:latest"), "-", url,
], input=SCRIPT.encode(), timeout=42)
result = json.loads(raw)
status = json.loads((output.parent / "state.json").read_bytes())["state"]
text = result["text"]
if status["activeReleaseId"] not in text:
    raise ValueError("active release absent from page")
if case == "final" and ("待同步" not in text or "尚未完全生效" not in text):
    raise ValueError("pending state not visible")
if case == "candidate" and "待同步" in text:
    raise ValueError("failed candidate appeared as pending")
output.with_name("ui.png").write_bytes(base64.b64decode(result.pop("png"), validate=True))
result.update(case=case, screenshot="ui.png", state="pending" if "待同步" in text else "unchanged")
output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
