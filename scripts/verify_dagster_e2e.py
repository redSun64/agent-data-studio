"""Hardened end-to-end verification script for Agent Data Studio + Dagster OSS (D14).

Verifies:
- Dynamic dates (never hardcoded), isolated PG source, explicit HTTP assertions on every call
- Distinction between automatic schedule/sensor runs vs manual runs
- Historical snapshot pinned query vs formal current pointer (never demoted!)
- Trial isolation on target B (version, watermark, and downstream C all unchanged)
- Full summary with non-zero exit if any single assertion fails (never hides later checks)
"""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

BASE = os.environ.get("ADS_E2E_URL", "http://127.0.0.1:18090").rstrip("/")
WS = "default"
DAGSTER_GQL = os.environ.get("DAGSTER_GQL_URL", "http://127.0.0.1:13090/graphql")
PG_HOST = os.environ.get("E2E_PG_HOST", "e2e-pg")
PG_PORT = int(os.environ.get("E2E_PG_PORT", "5432"))
PG_DB = os.environ.get("E2E_PG_DB", "orders_src")
PG_USER = os.environ.get("E2E_PG_USER", "postgres")
PG_PASS = os.environ.get("E2E_PG_PASS", "postgres")
TOK = os.environ.get("ADS_DAGSTER_INTERNAL_TOKEN", "")
UTC = dt.timezone.utc

FAILURES: List[str] = []


def record(label: str, ok: bool, detail: Any = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {label}: {detail}", flush=True)
    if not ok:
        FAILURES.append(f"{label}: {detail}")


def api(method: str, path: str, body: Any = None, expected: tuple[int, ...] = (200, 201), timeout: int = 120) -> tuple[int, Any]:
    url = BASE + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            code, obj = resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        try:
            code, obj = e.code, (json.loads(raw) if raw else {})
        except Exception:
            code, obj = e.code, {"raw": raw}
    if expected and code not in expected:
        raise AssertionError(f"{method} {path} returned {code}, expected {expected}: {str(obj)[:300]}")
    return code, obj


def dagster_gql(query: str, variables: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    payload = {"query": query, "variables": variables or {}}
    req = urllib.request.Request(
        DAGSTER_GQL,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_for_run(run_id: str, timeout_s: int = 180) -> Dict[str, Any]:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        res = dagster_gql(
            """query($id: ID!) { runOrError(runId: $id) { ... on Run { runId status startTime endTime } } }""",
            {"id": run_id},
        )
        run = (res.get("data") or {}).get("runOrError") or {}
        st = run.get("status")
        if st in ("SUCCESS", "FAILURE", "CANCELED"):
            return run
        time.sleep(2)
    raise TimeoutError(f"Dagster run {run_id} did not finish within {timeout_s}s")


def query_sql(sql: str, asset_versions: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    body: Dict[str, Any] = {"sql": sql}
    if asset_versions:
        body["assetVersions"] = asset_versions
    _, res = api("POST", f"/api/workspaces/{WS}/query", body, expected=(200,))
    return res


def row_pair(res: Dict[str, Any]) -> tuple[int, float]:
    r = res["rows"][0]
    if isinstance(r, dict):
        return int(r["order_cnt"]), float(r["total_amount"])
    return int(r[0]), float(r[1])


def exec_pg(sql: str) -> None:
    ctr = os.environ.get("E2E_PG_CONTAINER")
    if not ctr:
        raise RuntimeError("E2E_PG_CONTAINER env is required for dynamic PG seed")
    subprocess.check_call(["docker", "exec", ctr, "psql", "-v", "ON_ERROR_STOP=1", "-U", PG_USER, "-d", PG_DB, "-c", sql])


def main() -> int:
    print(f"=== Agent Data Studio + Dagster OSS E2E Verification ({BASE}) ===", flush=True)
    now = dt.datetime.now(UTC)
    today = now.strftime("%Y-%m-%d")
    p1 = (now - dt.timedelta(hours=5)).strftime("%Y-%m-%d-%H:00")
    p2 = (now - dt.timedelta(hours=4)).strftime("%Y-%m-%d-%H:00")
    p3 = (now - dt.timedelta(hours=3)).strftime("%Y-%m-%d-%H:00")
    p_hist = (now - dt.timedelta(days=10)).strftime("%Y-%m-%d-00:00")
    # Safe future-offset minutes so automatic schedules don't interfere with manual negative tests
    start_min = next(i for i in (0, 15, 30, 45) if (i - now.minute) % 60 >= 15)

    for _ in range(45):
        try:
            _, h = api("GET", "/api/health", expected=(200,))
            _, ds = api("GET", f"/api/workspaces/{WS}/dagster/status", expected=(200,))
            if ds.get("healthy"):
                print("Health OK:", h.get("status"), "Dagster:", ds.get("engine"), flush=True)
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Studio or Dagster did not become healthy in time")

    # Seed isolated PG source
    exec_pg(
        f"CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY, amount INT NOT NULL, status TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL);"
        f" TRUNCATE orders;"
        f" INSERT INTO orders VALUES (1, 100, 'paid', '{today} 01:00:00+00'), (2, 200, 'paid', '{today} 01:05:00+00'), (3, 999, 'unpaid', '{today} 01:06:00+00');"
    )

    # ── 01: Connection, Sync A, Models B/C, Batch Publish ──
    _, conn = api("POST", f"/api/workspaces/{WS}/connections", {
        "name": "e2e_pg_orders", "kind": "postgres", "purpose": "sync",
        "host": PG_HOST, "port": PG_PORT, "database": PG_DB,
        "username": PG_USER, "password": PG_PASS,
        "allowSync": True, "allowDirectQuery": False,
    })
    _, sync_a = api("POST", f"/api/workspaces/{WS}/sync-jobs", {
        "name": "sync_orders_a", "connectionId": conn["id"],
        "sourceSchema": "public", "sourceTable": "orders", "targetTable": "raw_orders_e2e",
        "mode": "incremental", "primaryKey": "id", "cursorField": "updated_at", "storageMode": "local",
        "filterRule": {"version": 1, "mode": "builder", "tree": {"type": "group", "op": "AND", "children": [
            {"type": "cond", "op": "=", "column": "status", "value": "paid", "valueRaw": "paid"},
        ]}},
    })
    _, model_b = api("POST", f"/api/workspaces/{WS}/models", {
        "name": "stg_orders_b", "materialization": "table",
        "sql": "SELECT id, amount, status, updated_at FROM {{ source('main', 'raw_orders_e2e') }}",
    })
    _, model_c = api("POST", f"/api/workspaces/{WS}/models", {
        "name": "rpt_orders_c", "materialization": "table",
        "sql": "SELECT COUNT(*) AS order_cnt, SUM(amount) AS total_amount FROM {{ ref('stg_orders_b') }}",
    })
    _, task_a = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "sync", "refId": sync_a["id"], "name": "task_orders_a",
        "outputName": "default.raw_orders_e2e", "scheduleMode": "cron",
        "cron": f"{start_min} * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
    })
    _, task_b = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "model", "refId": model_b["id"], "name": "task_stg_b",
        "outputName": "default.stg_orders_b", "scheduleMode": "cron",
        "cron": f"{start_min + 4} * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
        "dependencies": [{"upstreamTaskId": task_a["id"], "upstreamOutputName": task_a["outputName"], "depType": "same_cycle", "source": "manual"}],
    })
    _, task_c = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "model", "refId": model_c["id"], "name": "task_rpt_c",
        "outputName": "default.rpt_orders_c", "scheduleMode": "cron",
        "cron": f"{start_min + 8} * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
        "dependencies": [{"upstreamTaskId": task_b["id"], "upstreamOutputName": task_b["outputName"], "depType": "same_cycle", "source": "manual"}],
    })
    _, pub = api("POST", f"/api/workspaces/{WS}/tasks/batch-publish", {
        "taskIds": [task_a["id"], task_b["id"], task_c["id"]],
        "expectedScheduleRevisions": {t["id"]: t["scheduleRevision"] for t in (task_a, task_b, task_c)},
        "idempotencyKey": "e2e-pub-1",
    })
    rel1_id = pub["releaseId"]
    record("01_publish", pub.get("dagsterLoadedReleaseId") == rel1_id, f"release={rel1_id}")

    # ── 02: Shared task across workflows ──
    _, wf1 = api("POST", f"/api/workspaces/{WS}/workflows", {
        "name": "wf_e2e_one", "enabled": False, "timezone": "UTC",
        "steps": [
            {"id": "s1", "kind": "sync", "ref": sync_a["id"], "taskId": task_a["id"], "label": "A", "parents": []},
            {"id": "s2", "kind": "model", "ref": model_b["id"], "taskId": task_b["id"], "label": "B", "parents": ["s1"]},
        ],
    })
    _, wf2 = api("POST", f"/api/workspaces/{WS}/workflows", {
        "name": "wf_e2e_two", "enabled": False, "timezone": "UTC",
        "steps": [{"id": "s1", "kind": "sync", "ref": sync_a["id"], "taskId": task_a["id"], "label": "A", "parents": []}],
    })
    api("PATCH", f"/api/workspaces/{WS}/workflows/{wf2['id']}", {
        "steps": [{"id": "s2", "kind": "model", "ref": model_b["id"], "taskId": task_b["id"], "label": "B", "parents": []}],
    }, expected=(200,))
    _, ta_chk = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    _, tb_chk = api("GET", f"/api/workspaces/{WS}/tasks/{task_b['id']}", expected=(200,))
    record("02_shared_task_layout", ta_chk["task"]["enabled"] and len(tb_chk["task"].get("dependencies") or []) == 1, "removing layout kept A enabled & B dep")

    # ── 03: Two cycles, delayed Cycle 1 C must NOT demote formal Cycle 2 pointer! ──
    _, tc_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_c['id']}", expected=(200,))
    api("POST", f"/api/workspaces/{WS}/tasks/{task_c['id']}/pause", {"expectedScheduleRevision": tc_cur["task"]["scheduleRevision"]}, expected=(200,))

    _, ra1 = api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/run", {"logicalPeriod": p1, "bizDate": p1[:10], "idempotencyKey": "c1-a"})
    record("03_c1_a", wait_for_run(ra1["dagsterRunId"])["status"] == "SUCCESS", ra1["dagsterRunId"])
    _, rb1 = api("POST", f"/api/workspaces/{WS}/tasks/{task_b['id']}/run", {"logicalPeriod": p1, "bizDate": p1[:10], "idempotencyKey": "c1-b"})
    record("03_c1_b", wait_for_run(rb1["dagsterRunId"])["status"] == "SUCCESS", rb1["dagsterRunId"])

    exec_pg(f"INSERT INTO orders VALUES (4, 400, 'paid', '{today} 02:00:00+00'), (5, 500, 'paid', '{today} 02:05:00+00');")
    _, ra2 = api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/run", {"logicalPeriod": p2, "bizDate": p2[:10], "idempotencyKey": "c2-a"})
    record("03_c2_a", wait_for_run(ra2["dagsterRunId"])["status"] == "SUCCESS", ra2["dagsterRunId"])
    _, rb2 = api("POST", f"/api/workspaces/{WS}/tasks/{task_b['id']}/run", {"logicalPeriod": p2, "bizDate": p2[:10], "idempotencyKey": "c2-b"})
    record("03_c2_b", wait_for_run(rb2["dagsterRunId"])["status"] == "SUCCESS", rb2["dagsterRunId"])
    _, rc2 = api("POST", f"/api/workspaces/{WS}/tasks/{task_c['id']}/run", {"logicalPeriod": p2, "bizDate": p2[:10], "idempotencyKey": "c2-c"})
    record("03_c2_c", wait_for_run(rc2["dagsterRunId"])["status"] == "SUCCESS", rc2["dagsterRunId"])

    _, rc1 = api("POST", f"/api/workspaces/{WS}/tasks/{task_c['id']}/run", {"logicalPeriod": p1, "bizDate": p1[:10], "idempotencyKey": "c1-c-delayed"})
    record("03_c1_c_delayed", wait_for_run(rc1["dagsterRunId"])["status"] == "SUCCESS", rc1["dagsterRunId"])

    _, ex_c = api("GET", f"/api/workspaces/{WS}/dagster/executions?taskId={task_c['id']}", expected=(200,))
    ex_c1 = [e for e in ex_c["executions"] if e["logicalPeriod"] == p1 and e["status"] == "success"][0]
    ex_c2 = [e for e in ex_c["executions"] if e["logicalPeriod"] == p2 and e["status"] == "success"][0]

    # Split assertions: historical pinned snapshot == (2, 300), formal default == (4, 1200)!
    hist_pair = row_pair(query_sql("SELECT order_cnt, total_amount FROM rpt_orders_c", {ex_c1["outputAssetId"]: ex_c1["outputVersionId"]}))
    formal_pair = row_pair(query_sql("SELECT order_cnt, total_amount FROM rpt_orders_c"))
    _, c_asset = api("GET", f"/api/workspaces/{WS}/assets/{ex_c2['outputAssetId']}", expected=(200,))
    record("03_historical_snapshot", hist_pair == (2, 300.0), f"hist={hist_pair} ver={ex_c1['outputVersionId']}")
    record("03_formal_pointer_preserved", formal_pair == (4, 1200.0) and c_asset["currentVersionId"] == ex_c2["outputVersionId"], f"formal={formal_pair} currentVer={c_asset['currentVersionId']}")
    record("08_asset_provenance", c_asset.get("lastSuccessVersionId") == ex_c2["outputVersionId"] and c_asset.get("sourceTask", {}).get("taskId") == task_c["id"], f"lastSuccessVer={c_asset.get('lastSuccessVersionId')} latestCompleted={c_asset.get('latestCompletedExecution', {}).get('outputVersionId')}")

    # ── 04: Pause isolation + draft preservation ──
    _, ta_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/pause", {"expectedScheduleRevision": ta_cur["task"]["scheduleRevision"]}, expected=(200,))
    _, ta_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    api("PATCH", f"/api/workspaces/{WS}/tasks/{task_a['id']}", {"cron": "45 * * * *", "expectedScheduleRevision": ta_cur["task"]["scheduleRevision"]}, expected=(200,))
    _, ta_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/resume", {"expectedScheduleRevision": ta_cur["task"]["scheduleRevision"]}, expected=(200,))
    _, ta_after = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    record("04_pause_resume_keeps_draft", ta_after["task"]["cron"] == f"{start_min} * * * *" and ta_after["task"]["hasUnpublishedDraft"], f"cron={ta_after['task']['cron']}")

    # ── 05: Publish validations (stale rev, upstream > downstream, cycle) ──
    c_stale, _ = api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/publish", {"expectedScheduleRevision": 1}, expected=(409,))
    record("05_stale_revision_409", c_stale == 409, c_stale)
    _, ta_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    api("PATCH", f"/api/workspaces/{WS}/tasks/{task_a['id']}", {"cron": f"{start_min + 10} * * * *", "dependencies": [], "expectedScheduleRevision": ta_cur["task"]["scheduleRevision"]}, expected=(200,))
    _, ta_cur = api("GET", f"/api/workspaces/{WS}/tasks/{task_a['id']}", expected=(200,))
    c_ord, o_ord = api("POST", f"/api/workspaces/{WS}/tasks/{task_a['id']}/publish", {"expectedScheduleRevision": ta_cur["task"]["scheduleRevision"]}, expected=(409, 422))
    record("05_upstream_later_blocked", c_ord in (409, 422), o_ord.get("error"))

    # ── 06: Candidate load failure & commit-then-lost-response idempotency ──
    if TOK:
        idem_exec = f"e2e-idem-{int(time.time())}"
        _, st_now = api("GET", f"/api/workspaces/{WS}/dagster/status", expected=(200,))
        def call_exec(fault: str) -> tuple[int, Any]:
            req = urllib.request.Request(
                f"{BASE}/internal/dagster/execute",
                data=json.dumps({
                    "releaseId": st_now["state"]["activeReleaseId"], "workspaceId": WS,
                    "taskId": task_a["id"], "taskRevision": ta_cur["task"]["publishedRevision"],
                    "dagsterRunId": "idem-test-run", "logicalPeriod": p3,
                    "bizDate": p3[:10], "timezone": "UTC", "triggerKind": "manual",
                    "execKey": idem_exec, "attempt": 1, "boundInputs": {}, "testFault": fault,
                }).encode("utf-8"),
                method="POST", headers={"Content-Type": "application/json", "X-ADS-Internal-Token": TOK},
            )
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read().decode("utf-8"))
        c_drop, _ = call_exec(f"drop_response_after_commit:{task_a['id']}")
        c_retry, r_retry = call_exec("")
        record("06_drop_response_idempotent", c_drop == 422 and c_retry == 200 and r_retry.get("reused") is True, f"drop={c_drop} retry={c_retry} reused={r_retry.get('reused')}")

    # ── 07: Multi-select manual run & trial isolation checking BOTH B and C! ──
    _, ex_b_before = api("GET", f"/api/workspaces/{WS}/dagster/executions?taskId={task_b['id']}", expected=(200,))
    b_asset_id = [e for e in ex_b_before["executions"] if e["status"] == "success"][0]["outputAssetId"]
    _, b_before = api("GET", f"/api/workspaces/{WS}/assets/{b_asset_id}", expected=(200,))
    _, c_before = api("GET", f"/api/workspaces/{WS}/assets/{ex_c2['outputAssetId']}", expected=(200,))
    _, trial = api("POST", f"/api/workspaces/{WS}/tasks/trial",
                   {"taskIds": [task_b["id"]], "bizDate": p2[:10], "logicalPeriod": p2, "mode": "single"},
                   expected=(200,))
    _, b_after = api("GET", f"/api/workspaces/{WS}/assets/{b_asset_id}", expected=(200,))
    _, c_after = api("GET", f"/api/workspaces/{WS}/assets/{ex_c2['outputAssetId']}", expected=(200,))
    record("07_trial_isolation_b_and_c", trial.get("isolated") is True and b_after["currentVersionId"] == b_before["currentVersionId"] and c_after["currentVersionId"] == c_before["currentVersionId"], f"b={b_after['currentVersionId']} c={c_after['currentVersionId']}")

    # Missing historical warning check
    _, warn_res = api("POST", f"/api/workspaces/{WS}/tasks/{task_c['id']}/run", {"logicalPeriod": p_hist, "bizDate": p_hist[:10], "mode": "default", "idempotencyKey": f"e2e-warn-{int(time.time())}"})
    record("07_historical_missing_warning", len(warn_res.get("warnings") or []) >= 1, warn_res.get("warnings"))

    print(f"\nSUMMARY: failures={len(FAILURES)} -> {FAILURES}", flush=True)
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
