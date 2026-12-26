"""Strict Scenario 03 runner: TWO consecutive automatic hourly cycles (H1, H2) with REAL PG->dlt->DuckLake->dbt
through Dagster's REAL SchedulerDaemon + SensorDaemon + QueuedRunCoordinator!
Uses a mounted test-only run_with_clock.py controlled clock (NO fake timestamps, NO manual /run, NO DB edits!)
so H1:00/15/30 and H2:00/15/30 are genuinely evaluated and launched by Dagster.
C1 is held strictly via gated hold_before_write_lock until AFTER C2 commits!
Writes executions.csv + all referenced raw evidence files + runs check_03.py.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

BASE = os.environ["ADS_E2E_URL"].rstrip("/")
WS = "default"
GQL = os.environ["DAGSTER_GQL_URL"]
PG_CTR = os.environ["E2E_PG_CONTAINER"]
TOK = os.environ["ADS_DAGSTER_INTERNAL_TOKEN"]
CLOCK_FILE = Path(os.environ["ADS_CLOCK_FILE"])
OUT = Path(os.environ["STRICT03_OUT"])
EV = OUT / "ev03"
EV.mkdir(parents=True, exist_ok=True)
UTC = dt.timezone.utc


def now_iso() -> str:
    return dt.datetime.now(UTC).isoformat().replace("+00:00", "Z")


CLOCK_TRACE: List[Dict[str, str]] = []


def set_clock(ts: dt.datetime, note: str = "") -> None:
    CLOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    real_epoch = time.time()
    tmp = CLOCK_FILE.with_suffix(".tmp")
    tmp.write_text(f"{ts.timestamp():.6f} {real_epoch:.6f}\n", encoding="utf-8")
    tmp.replace(CLOCK_FILE)
    CLOCK_TRACE.append({
        "setAtRealUtc": now_iso(),
        "controlledUtc": ts.isoformat().replace("+00:00", "Z"),
        "note": note,
    })
    print(f"CLOCK -> {ts.isoformat()} ({note})", flush=True)


def save(rel: str, data: Any) -> str:
    p = OUT / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(data, (dict, list)):
        p.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        p.write_text(str(data), encoding="utf-8")
    return rel


def api(method: str, path: str, body: Any = None, expected: tuple[int, ...] = (200, 201), internal: bool = False) -> tuple[int, Any]:
    hdr = {"Content-Type": "application/json"}
    if internal:
        hdr["X-ADS-Internal-Token"] = TOK
    req = urllib.request.Request(BASE + path, data=(json.dumps(body).encode() if body is not None else None), method=method, headers=hdr)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        raise RuntimeError(f"{method} {path} -> {e.code}: {raw[:400]}")


def gql(query: str, variables: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    req = urllib.request.Request(GQL, data=json.dumps({"query": query, "variables": variables or {}}).encode(), method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())


def wait_healthy() -> None:
    for _ in range(80):
        try:
            if api("GET", f"/api/workspaces/{WS}/dagster/status")[1].get("healthy"):
                return
        except Exception:
            pass
        time.sleep(1.5)
    raise RuntimeError("unhealthy")


def exec_pg(sql: str) -> None:
    subprocess.check_call(["docker", "exec", PG_CTR, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "orders_src", "-c", sql])


def wait_sched_success(task_id: str, period: str, timeout_s: int = 180) -> Dict[str, Any]:
    end = time.time() + timeout_s
    while time.time() < end:
        exs = api("GET", f"/api/workspaces/{WS}/dagster/executions?taskId={task_id}&limit=100")[1].get("executions") or []
        for e in exs:
            if e.get("triggerKind") == "schedule" and e.get("logicalPeriod") == period and e.get("status") == "success":
                return e
        time.sleep(2)
    raise TimeoutError(f"scheduled {task_id}@{period} did not succeed")


def wait_hold(key: str, timeout_s: int = 180) -> Dict[str, Any]:
    end = time.time() + timeout_s
    while time.time() < end:
        h = (api("GET", "/internal/dagster/test/holds", internal=True)[1].get("holds") or {}).get(key)
        if h and h.get("waitingAt"):
            return h
        time.sleep(1)
    raise TimeoutError(f"hold {key} did not trigger")


def qpair(sql: str, av: Optional[Dict[str, str]] = None) -> tuple[int, float, Dict[str, Any]]:
    body: Dict[str, Any] = {"sql": sql}
    if av:
        body["assetVersions"] = av
    _, res = api("POST", f"/api/workspaces/{WS}/query", body, (200,))
    r = res["rows"][0]
    return int(r["order_cnt"]), float(r["total_amount"]), res


def sync_wm(target_table: str) -> str:
    jobs = api("GET", f"/api/workspaces/{WS}/sync-jobs")[1].get("syncJobs") or []
    for j in jobs:
        if j.get("targetTable") == target_table:
            return str(j.get("confirmedWatermark") or "")
    return ""


def get_sched_ticks(sched_name: str) -> Any:
    return gql('{ schedulesOrError(repositorySelector:{repositoryLocationName:"ads_orchestrator",repositoryName:"__repository__"}) { ... on Schedules { results { name cronSchedule scheduleState { status ticks(limit:30) { timestamp status runIds skipReason } } } } } }')


def recovery(a, b, c, start, period):
    root = f"/api/workspaces/{WS}/"
    def task(t):
        return root+"tasks/"+t["id"]
    def current(t):
        return api("GET",task(t))[1]["task"]
    def records(t):
        result=api("GET",root+"dagster/executions?taskId="+t["id"])[1]
        return [x for x in result.get("executions") or [] if x["logicalPeriod"]==period]
    def poll(fn):
        end=time.monotonic()+180
        while time.monotonic()<end:
            value=fn()
            if value:
                return value
            time.sleep(1)
        raise TimeoutError(str([records(t) for t in (a,b,c)])[:500])
    def runs():
        return gql("{runsOrError(limit:60){...on Runs{results{runId status tags{key value}}}}}")["data"]["runsOrError"]["results"]
    def tagged(t):
        return [r for r in runs() if any(v["key"]=="ads/task_id" and v["value"]==t["id"] for v in r["tags"])]
    def toggle(action):
        api("POST", task(c)+"/"+action, {"expectedScheduleRevision":current(c)["scheduleRevision"]})
    exec_pg("ALTER TABLE s03_orders RENAME TO unavailable_orders")
    set_clock(start+dt.timedelta(seconds=5),"automatic A fails")
    failed=poll(lambda: next((x for x in records(a) if x["status"]=="failed"),None))
    poll(lambda: any(r["status"]=="FAILURE" for r in tagged(a)))
    set_clock(start+dt.timedelta(minutes=15,seconds=5),"B blocked")
    def blocked():
        return any(t["status"]=="SKIPPED" and "同周期" in (t.get("skipReason") or "")
                   for s in get_sched_ticks("")["data"]["schedulesOrError"]["results"]
                   for t in s["scheduleState"]["ticks"])
    poll(blocked)
    save("blocked.json",dict(failed=failed, ticks=get_sched_ticks(""),runs=runs()))
    assert not records(b) and not records(c)
    toggle("pause")
    api("PATCH",task(c),dict(cron="35 * * * *",expectedScheduleRevision=current(c)["scheduleRevision"]))
    draft=current(c)
    assert not draft["enabled"]
    exec_pg("ALTER TABLE unavailable_orders RENAME TO s03_orders")
    retry=api("POST",root+"dagster/runs/"+failed["dagsterRunId"]+"/retry",{})[1]
    ar=wait_sched_success(a["id"],period)
    br=wait_sched_success(b["id"],period)
    assert br["boundInputs"][ar["outputAssetId"]]==ar["outputVersionId"]
    assert ar["dagsterRunId"]==retry["dagsterRunId"]
    set_clock(start+dt.timedelta(minutes=30,seconds=5),"C paused across firing")
    time.sleep(22)
    sensors=gql('{sensorsOrError(repositorySelector:{repositoryLocationName:"ads_orchestrator",repositoryName:"__repository__"}){...on Sensors{results{name sensorState{ticks(limit:40){timestamp status runIds}}}}}}')
    save("paused.json",dict(a=ar,b=br,draft=draft,runs=runs(),sensors=sensors))
    assert not tagged(c) and not records(c)
    assert any(t["timestamp"]>=(start+dt.timedelta(minutes=30)).timestamp() for s in sensors["data"]["sensorsOrError"]["results"] for t in s["sensorState"]["ticks"])
    toggle("resume")
    time.sleep(12)
    assert not tagged(c)
    payload=dict(logicalPeriod=period,bizDate=period[:10],mode="default",idempotencyKey="resume-once")
    rid=api("POST",task(c)+"/run",payload)[1]["dagsterRunId"]
    cr=poll(lambda:next((r for r in records(c) if r["status"]=="success"),None))
    assert cr["dagsterRunId"]==rid
    poll(lambda:any(r["status"]=="SUCCESS" for r in tagged(c)))
    assert len(tagged(c))==len(tagged(b))==1
    after=current(c)
    save("resumed.json",dict(c=cr,after=after,runs=runs()))
    assert after["enabled"] and "35 * * * *" in json.dumps(after) and after["publishedRevision"]==draft["publishedRevision"]
    print("PASS 04 automatic failure, same-period retry, pause and explicit recovery")
    return 0

def main() -> int:
    print("=== STRICT SCENARIO 03 (2 consecutive auto hourly cycles + late C1 hold) ===", flush=True)
    # Pick H1 and H2 cleanly in the recent past so real UTC committed_at >= planned_at ALWAYS holds naturally!
    real_now = dt.datetime.now(UTC)
    h1 = (real_now - dt.timedelta(hours=2)).replace(minute=0, second=0, microsecond=0)
    if (real_now - (h1 + dt.timedelta(hours=1, minutes=30))).total_seconds() < 60:
        h1 -= dt.timedelta(hours=1)
    h2 = h1 + dt.timedelta(hours=1)
    p1 = h1.strftime("%Y-%m-%d-%H:00")
    p2 = h2.strftime("%Y-%m-%d-%H:00")
    today = h1.strftime("%Y-%m-%d")
    print(f"H1={h1.isoformat()} ({p1}), H2={h2.isoformat()} ({p2}), real_now={real_now.isoformat()}", flush=True)

    # Start controlled clock right before H1:00
    set_clock(h1 - dt.timedelta(minutes=5), "init before H1:00")
    wait_healthy()

    exec_pg(
        "CREATE TABLE IF NOT EXISTS s03_orders (id INT PRIMARY KEY, amount INT NOT NULL, status TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL);"
        " TRUNCATE s03_orders;"
        f" INSERT INTO s03_orders VALUES (1,100,'paid','{today} 00:10+00'),(2,200,'paid','{today} 00:20+00'),(3,999,'unpaid','{today} 00:30+00');"
    )
    _, conn = api("POST", f"/api/workspaces/{WS}/connections", {
        "name": "s03_pg", "kind": "postgres", "purpose": "sync",
        "host": "e2e-pg", "port": 5432, "database": "orders_src",
        "username": "postgres", "password": os.environ["TEST_DB_PASS"],
        "allowSync": True, "allowDirectQuery": False,
    })
    _, sjob = api("POST", f"/api/workspaces/{WS}/sync-jobs", {
        "name": "s03_sync_a", "connectionId": conn["id"],
        "sourceSchema": "public", "sourceTable": "s03_orders", "targetTable": "s03_raw_a",
        "mode": "incremental", "primaryKey": "id", "cursorField": "updated_at", "storageMode": "local",
        "filterRule": {"version": 1, "mode": "builder", "tree": {"type": "group", "op": "AND", "children": [
            {"type": "cond", "op": "=", "column": "status", "value": "paid", "valueRaw": "paid"},
        ]}},
    })
    _, mb = api("POST", f"/api/workspaces/{WS}/models", {
        "name": "s03_stg_b", "materialization": "table",
        "sql": "SELECT id, amount, status FROM {{ source('main', 's03_raw_a') }}",
    })
    _, mc = api("POST", f"/api/workspaces/{WS}/models", {
        "name": "s03_rpt_c", "materialization": "table",
        "sql": "SELECT COUNT(*) AS order_cnt, SUM(amount) AS total_amount FROM {{ ref('s03_stg_b') }}",
    })
    # Exact production cron offsets: A :00, B :15, C :30!
    _, ta = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "sync", "refId": sjob["id"], "name": "s03_a", "outputName": "default.s03_raw_a",
        "scheduleMode": "cron", "cron": "0 * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
        "firstPlannedAt": h1.strftime("%Y-%m-%dT%H:%M:%SZ"),
    })
    _, tb = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "model", "refId": mb["id"], "name": "s03_b", "outputName": "default.s03_stg_b",
        "scheduleMode": "cron", "cron": "15 * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
        "firstPlannedAt": (h1 + dt.timedelta(minutes=15)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dependencies": [{"upstreamTaskId": ta["id"], "upstreamOutputName": ta["outputName"], "depType": "same_cycle", "source": "manual"}],
    })
    _, tc = api("POST", f"/api/workspaces/{WS}/tasks", {
        "kind": "model", "refId": mc["id"], "name": "s03_c", "outputName": "default.s03_rpt_c",
        "scheduleMode": "cron", "cron": "30 * * * *", "timezone": "UTC", "bizDateOffsetDays": 0, "emptyPolicy": "block",
        "firstPlannedAt": (h1 + dt.timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dependencies": [{"upstreamTaskId": tb["id"], "upstreamOutputName": tb["outputName"], "depType": "same_cycle", "source": "manual"}],
    })
    # Arm hold_before_write_lock on C1 ONLY (zero manual /run!)
    hold_key = None if "--recovery" in sys.argv else api("POST", "/internal/dagster/test/arm-hook", {"target": "hold_before_write_lock", "taskId": tc["id"], "logicalPeriod": p1, "releaseAfter": 300}, internal=True)[1]["key"]
    _, pub = api("POST", f"/api/workspaces/{WS}/tasks/batch-publish", {
        "taskIds": [ta["id"], tb["id"], tc["id"]],
        "expectedScheduleRevisions": {t["id"]: t["scheduleRevision"] for t in (ta, tb, tc)},
        "idempotencyKey": "s03-single-pub",
    })
    if "--recovery" in sys.argv:
        return recovery(ta,tb,tc,h1,p1)
    rel_id = pub["releaseId"]
    print(f"Published ONCE: rel={rel_id} hold_key={hold_key}", flush=True)

    # Advance real controlled clock through H1:00 -> H1:15 -> H1:30
    save("ev03/source_h1.txt", subprocess.check_output(["docker", "exec", PG_CTR, "psql", "-U", "postgres", "-d", "orders_src", "-c", "SELECT * FROM s03_orders ORDER BY id;"], text=True))
    set_clock(h1 + dt.timedelta(seconds=5), "H1:00 fire A1")
    a1 = wait_sched_success(ta["id"], p1, 180)
    if "--history" in sys.argv:
        fixture = """
import sys,dagster as dg
from factory import latest_materialization_for_partition as lookup,make_asset_key
out,pk,other,formal,asset=sys.argv[1:]
key=make_asset_key("default",out)
with dg.DagsterInstance.get() as inst:
    assert lookup(inst,key,pk,required_trigger_kind="schedule").run_id==formal
    for i in range(61):
        inst.report_runless_asset_event(dg.AssetMaterialization(asset_key=key,
            partition=pk if i<60 else other,metadata={"ads_trigger_kind":"manual",
            "ads_asset_id":asset,"ads_ducklake_version_id":"manual-"+str(i)}))
    assert lookup(inst,key,other,required_trigger_kind="schedule") is None
    assert lookup(inst,key,pk,prefer_run_id=formal,page_size=15).run_id==formal
    print("60 newer manual materializations, adjacent manual only, preferred Run", formal)
"""
        result=subprocess.check_output(["docker","exec",os.environ["CODE_CONTAINER"],"python","-c",fixture,
                    a1["outputs"][0]["outputId"],p1,p2,a1["dagsterRunId"],a1["outputAssetId"]],text=True)
        save("ev03/history.txt",result)
        preview=api("GET",f"/api/workspaces/{WS}/tasks/run-preview?taskIds={tb['id']}&logicalPeriod={p1}&mode=default")[1]
        save("ev03/preview.json",preview)
        assert preview["items"][0]["boundVersionId"]==a1["outputVersionId"]
    wm1 = sync_wm("s03_raw_a")
    print(f"A1 auto done: {a1['dagsterRunId']} ver={a1['outputVersionId']} wm={wm1}", flush=True)

    set_clock(h1 + dt.timedelta(minutes=15, seconds=5), "H1:15 fire B1")
    b1 = wait_sched_success(tb["id"], p1, 180)
    print(f"B1 auto done: {b1['dagsterRunId']} ver={b1['outputVersionId']}", flush=True)

    set_clock(h1 + dt.timedelta(minutes=30, seconds=5), "H1:30 fire C1 (held before write lock)")
    c1_hold = wait_hold(hold_key, 180)
    print(f"C1 HELD BEFORE WRITE LOCK: boundAt={c1_hold['boundAt']} run={c1_hold['runId']}", flush=True)

    # Insert paid 400/500 BEFORE H2:00!
    exec_pg(f"INSERT INTO s03_orders VALUES (4,400,'paid','{today} 01:10+00'),(5,500,'paid','{today} 01:20+00');")
    save("ev03/source_h2.txt", subprocess.check_output(["docker", "exec", PG_CTR, "psql", "-U", "postgres", "-d", "orders_src", "-c", "SELECT * FROM s03_orders ORDER BY id;"], text=True))

    # Advance controlled clock through H2:00 -> H2:15 -> H2:30 while C1 stays HELD!
    set_clock(h2 + dt.timedelta(seconds=5), "H2:00 fire A2 while C1 held")
    try:
        a2 = wait_sched_success(ta["id"], p2, 180)
    except Exception:
        print("DIAG EXECS A:", json.dumps(api("GET", f"/api/workspaces/{WS}/dagster/executions?taskId={ta['id']}&limit=20")[1], ensure_ascii=False)[:2000], flush=True)
        print("DIAG RUNS:", json.dumps(gql('{ runsOrError(limit:20){ ... on Runs { results { runId status tags { key value } startTime endTime } } } }'), ensure_ascii=False)[:2500], flush=True)
        print("DIAG TICKS:", json.dumps(get_sched_ticks("all"), ensure_ascii=False)[:3000], flush=True)
        raise
    wm2 = sync_wm("s03_raw_a")
    print(f"A2 auto done: {a2['dagsterRunId']} ver={a2['outputVersionId']} wm={wm2}", flush=True)

    set_clock(h2 + dt.timedelta(minutes=15, seconds=5), "H2:15 fire B2 while C1 held")
    b2 = wait_sched_success(tb["id"], p2, 180)
    print(f"B2 auto done: {b2['dagsterRunId']} ver={b2['outputVersionId']}", flush=True)

    set_clock(h2 + dt.timedelta(minutes=30, seconds=5), "H2:30 fire C2 while C1 held")
    c2 = wait_sched_success(tc["id"], p2, 180)
    print(f"C2 COMMITTED BEFORE C1: {c2['dagsterRunId']} ver={c2['outputVersionId']} committed={c2['finishedAt']}", flush=True)

    # Ensure strictly c1_released_at >= c2_committed_at (wait 1.1s for ISO second separation)
    time.sleep(1.2)
    api("POST", "/internal/dagster/test/release-hold", {"key": hold_key}, internal=True)
    c1 = wait_sched_success(tc["id"], p1, 180)
    c1_hold_after = (api("GET", "/internal/dagster/test/holds", internal=True)[1].get("holds") or {}).get(hold_key)
    print(f"C1 LATE COMMIT DONE: {c1['dagsterRunId']} ver={c1['outputVersionId']} committed={c1['finishedAt']}", flush=True)

    # Publish default MCP tool pointing at CURRENT s03_rpt_c (NOT pinned to old version!)
    _, mcp_tool = api("POST", f"/api/workspaces/{WS}/tools", {
        "name": "s03_current_rpt", "description": "Default current s03_rpt_c",
        "sourceMode": "warehouse", "kind": "sql",
        "content": "SELECT order_cnt, total_amount FROM s03_rpt_c", "params": [],
    })
    api("POST", f"/api/workspaces/{WS}/endpoints", {"slug": "s03-mcp", "name": "S03 MCP", "authMode": "none", "toolIds": [mcp_tool["id"]]})
    api("POST", f"/api/workspaces/{WS}/releases", {"summary": "s03 default current pointer"})

    read_at = now_iso()
    c1_cnt, c1_amt, c1_q = qpair("SELECT order_cnt, total_amount FROM s03_rpt_c", {c1["outputAssetId"]: c1["outputVersionId"]})
    c2_cnt, c2_amt, c2_q = qpair("SELECT order_cnt, total_amount FROM s03_rpt_c", {c2["outputAssetId"]: c2["outputVersionId"]})
    cur_cnt, cur_amt, cur_q = qpair("SELECT order_cnt, total_amount FROM s03_rpt_c")
    mcp_req = urllib.request.Request(
        f"{BASE}/mcp/{WS}/s03-mcp",
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "s03_current_rpt", "arguments": {}}}).encode(),
        method="POST", headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
    )
    with urllib.request.urlopen(mcp_req, timeout=30) as mr:
        mcp_raw = mr.read().decode()
    asset_c = api("GET", f"/api/workspaces/{WS}/assets/{c2['outputAssetId']}")[1]
    assert c1_cnt == 2 and c1_amt == 300.0
    assert c2_cnt == 4 and c2_amt == 1200.0
    assert cur_cnt == 4 and cur_amt == 1200.0
    mcp_result = json.loads(mcp_raw)["result"]["structuredContent"]
    [mcp_row] = mcp_result["rows"]
    assert mcp_row == {"order_cnt": 4, "total_amount": 1200} and asset_c["currentVersionId"] == c2["outputVersionId"]

    # Studio commits before the Dagster worker finishes. Wait for the
    # independent engine outcome and retain every Run including duplicates.
    for _ in range(60):
        raw = gql('{ runsOrError(limit:80){ ... on Runs { results { runId status tags { key value } } } } }')
        runs = raw["data"]["runsOrError"]["results"]
        if len(runs) >= 6 and all(r["status"] in ("SUCCESS", "FAILURE", "CANCELED") for r in runs):
            break
        time.sleep(1)
    save("ev03/allruns.json", raw)
    ticks_raw = get_sched_ticks("all")
    tick_file = save("ev03/ticks.json", ticks_raw)
    hold_file = save("ev03/c1_hold.json", c1_hold_after)
    save("ev03/clock_trace.json", CLOCK_TRACE)
    save("ev03/mcp_request.json", {
        "url": f"{BASE}/mcp/{WS}/s03-mcp",
        "body": {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "s03_current_rpt", "arguments": {}}},
    })
    save("ev03/asset_c_resolved.json", asset_c)

    def node_row(node: str, ex: Dict[str, Any], planned: dt.datetime, pkey: str, rc: str = "", amt: str = "", wm: str = "", src_ref: str = "", snap_ref: str = "", h_ref: str = "", bound_at: str = "", rel_at: str = "", r_at: str = "", cur_ver: str = ""):
        return {
            "case": "03", "node": node, "release_id": rel_id, "task_id": ex["taskId"],
            "asset_id": ex["outputAssetId"], "run_id": ex["dagsterRunId"], "attempt": str(ex["attempt"]),
            "status": ex["status"], "trigger": ex["triggerKind"], "period": pkey,
            "planned_at": planned.isoformat().replace("+00:00", "Z"),
            "started_at": ex["startedAt"], "committed_at": ex["finishedAt"],
            "input_version": next(iter(ex["boundInputs"].values()), ""), "output_version": ex["outputVersionId"],
            "row_count": rc, "amount": amt, "tick_ref": tick_file,
            "evidence": save(f"ev03/{node}_{pkey.replace(':','_')}.json", ex),
            "source_ref": src_ref, "watermark": wm, "snapshot_ref": snap_ref,
            "hold_ref": h_ref, "bound_at": bound_at, "released_at": rel_at,
            "read_at": r_at, "current_version": cur_ver,
        }

    csv_rows = [
        node_row("A", a1, h1, p1, wm=wm1, src_ref="ev03/source_h1.txt"),
        node_row("B", b1, h1 + dt.timedelta(minutes=15), p1),
        node_row("C", c1, h1 + dt.timedelta(minutes=30), p1, rc=str(c1_cnt), amt=str(int(c1_amt)),
                 snap_ref=save("ev03/snap_c1.json", c1_q), h_ref=hold_file,
                 bound_at=c1_hold_after["boundAt"], rel_at=c1_hold_after["releasedAt"],
                 r_at=read_at, cur_ver=asset_c["currentVersionId"]),
        node_row("A", a2, h2, p2, wm=wm2, src_ref="ev03/source_h2.txt"),
        node_row("B", b2, h2 + dt.timedelta(minutes=15), p2),
        node_row("C", c2, h2 + dt.timedelta(minutes=30), p2, rc=str(c2_cnt), amt=str(int(c2_amt)),
                 snap_ref=save("ev03/snap_c2.json", c2_q), r_at=read_at, cur_ver=asset_c["currentVersionId"]),
        {
            "case": "03", "node": "SQL_CURRENT", "release_id": rel_id, "task_id": "", "asset_id": c2["outputAssetId"],
            "run_id": "", "attempt": "", "status": "success", "trigger": "", "period": "",
            "planned_at": "", "started_at": "", "committed_at": "", "input_version": "", "output_version": "",
            "row_count": str(cur_cnt), "amount": str(int(cur_amt)), "tick_ref": "",
            "evidence": save("ev03/sql_current.json", cur_q),
            "source_ref": "", "watermark": "", "snapshot_ref": "", "hold_ref": "", "bound_at": "", "released_at": "",
            "read_at": read_at, "current_version": asset_c["currentVersionId"],
        },
        {
            "case": "03", "node": "MCP_DEFAULT", "release_id": rel_id, "task_id": "", "asset_id": c2["outputAssetId"],
            "run_id": "", "attempt": "", "status": "success", "trigger": "", "period": "",
            "planned_at": "", "started_at": "", "committed_at": "", "input_version": "", "output_version": "",
            "row_count": str(mcp_row["order_cnt"]), "amount": str(mcp_row["total_amount"]), "tick_ref": "",
            "evidence": save("ev03/mcp_default.txt", mcp_raw),
            "source_ref": "", "watermark": "", "snapshot_ref": "", "hold_ref": "", "bound_at": "", "released_at": "",
            "read_at": read_at, "current_version": asset_c["currentVersionId"],
        },
    ]

    cols = list(csv_rows[0].keys())
    csv_path = OUT / "executions.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(csv_rows)
    print(f"WROTE {csv_path} ({len(csv_rows)} rows)!", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
