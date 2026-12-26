"""Scenario 06 real fault-recovery acceptance on an isolated Docker host.

Usage: python3 scripts/dagster_review/faults.py /path/to/new-evidence-dir

This script creates its own Compose project/volumes, uses real Dagster Runs and
real dbt/dlt/DuckLake execution, and writes a faults.csv plus raw evidence
references that can be checked with check_06.py.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import csv
import datetime as dt
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

UTC = dt.timezone.utc
name = "adsreview" + secrets.token_hex(5)
dbpass = secrets.token_hex(16)
env = dict(os.environ, ADS_DAGSTER_INTERNAL_TOKEN=secrets.token_hex(24))
root = Path.cwd()
failures: set[str] = set()
out: Path
base = ""
cmd: list[str] = []


def check(key: str, ok: bool, details):
    print("PASS" if ok else "FAIL", key, details, flush=True)
    if not ok:
        failures.add(key)


def now_iso() -> str:
    return dt.datetime.now(UTC).isoformat().replace("+00:00", "Z")


def compose(*args, timeout=180):
    return subprocess.check_output(cmd + list(args), env=env, text=True, timeout=timeout).strip()


def sql_pg(query: str):
    return compose("exec", "-T", "review-pg", "psql", "-v", "ON_ERROR_STOP=1",
                   "-U", "postgres", "-d", "orders_src", "-c", query)


def call(path, payload=None, method=None, allowed=(200, 201)):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(base + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=180) as res:
            code, raw = res.status, res.read()
    except HTTPError as e:
        code, raw = e.code, e.read()
    if code not in allowed:
        raise RuntimeError(f"{path}: {code} {raw.decode(errors='replace')[:500].replace(dbpass, '***')}")
    return code, json.loads(raw or b"{}")


def api(path, payload=None):
    return call(path, payload)[1]


def wait(fn, seconds=180, interval=1.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = fn()
        if result:
            return result
        time.sleep(interval)
    raise TimeoutError(fn.__name__)


def ready():
    try:
        return api("dagster/status").get("healthy")
    except Exception:
        return False


def task(label, ref, cron="59 23 * * *", up=None, kind="model"):
    deps = [] if not up else [dict(upstreamTaskId=up["id"], upstreamOutputName=up["outputName"],
                                   depType="same_cycle", source="manual")]
    return api("tasks", dict(kind=kind, refId=ref, name="task_" + label, outputName="default." + label,
                             scheduleMode="cron", cron=cron, timezone="UTC",
                             bizDateOffsetDays=0, maxRetries=0, emptyPolicy="block", dependencies=deps))


def model(label, sql, cron="59 23 * * *"):
    ref = api("models", dict(name=label, materialization="table", sql=sql))["id"]
    return task(label, ref, cron=cron)


def path(t):
    return "tasks/" + t["id"]


def current(t):
    return api(path(t))["task"]


def records(t):
    return api("dagster/executions?taskId=" + t["id"])["executions"] or []


def submit(t, key, test_fault=None, period=None, biz=None):
    period = period or today
    payload = dict(logicalPeriod=period, bizDate=biz or period[:10], mode="default",
                   idempotencyKey=key)
    if test_fault:
        payload["testFault"] = test_fault
    return call(path(t) + "/run", payload)


def wait_terminal(t, run_id, seconds=180):
    def poll():
        for x in records(t):
            if x.get("dagsterRunId") == run_id and x["status"] in ("success", "failed", "canceled"):
                return x
        return None
    return wait(poll, seconds)


def wait_success(t, run_id, seconds=240):
    x = wait_terminal(t, run_id, seconds)
    if x["status"] != "success":
        raise RuntimeError(f"run {run_id} ended {x['status']}: {str(x.get('error'))[:300]}")
    return x


def wait_after_restart(t, run_id, seconds=180):
    """Reconcile repeatedly until a killed in-flight Studio row converges."""
    def poll():
        try:
            api("dagster/reconcile", {})
        except Exception:
            pass
        for x in records(t):
            if x.get("dagsterRunId") == run_id and x["status"] in ("success", "failed", "canceled"):
                return x
        return None
    return wait(poll, seconds, 2)


def wait_dagster_terminal(run_id, seconds=180):
    """Read the authoritative Dagster run status (used when a reexecution reuses
    an already-committed ledger row and therefore does not change its runId)."""
    code = ("from dagster import DagsterInstance; r=DagsterInstance.get().get_run_by_id('%s'); "
            "print(r.status.value if r else 'MISSING')" % run_id)
    def poll():
        out = compose("exec", "-T", "dagster-code", "python", "-c", code)
        return out.strip().splitlines()[-1] if out.strip() else ""
    return wait(lambda: (s if (s := poll()) in ("SUCCESS", "FAILURE", "CANCELED") else None), seconds, 2)


def wait_dagster_success(run_id, seconds=180):
    status = wait_dagster_terminal(run_id, seconds)
    if status != "SUCCESS":
        raise RuntimeError(f"Dagster run {run_id} ended {status}")
    return status


def save_json(rel: str, obj):
    p = out / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return rel


def save_text(rel: str, text: str):
    p = out / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")
    return rel


def inner(endpoint: str, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(base.split("/api/")[0] + "/internal/dagster/test/" + endpoint, data=data,
                  headers={"Content-Type": "application/json",
                           "X-ADS-Internal-Token": env["ADS_DAGSTER_INTERNAL_TOKEN"]})
    with urlopen(req, timeout=30) as res:
        return json.load(res)


def arm(target: str, t, period: str, release_after=300):
    return inner("arm-hook", dict(target=target, taskId=t["id"], logicalPeriod=period, releaseAfter=release_after))


def wait_hold(predicate, seconds=120):
    def poll():
        holds = (inner("holds").get("holds") or {})
        return next((x for x in holds.values() if predicate(x)), None)
    return wait(poll, seconds, .3)


def current_release():
    return api("dagster/status")["state"]["activeReleaseId"]


def release_list():
    return api("dagster/releases")["releases"]


def publish(ids, revs, key, **extra):
    payload = dict(taskIds=ids, expectedScheduleRevisions=revs, idempotencyKey=key, **extra)
    return call("tasks/batch-publish", payload, allowed=(200, 201, 409, 422))


def try_retry(t, run_id):
    c, r = call("dagster/runs/" + run_id + "/retry", {}, allowed=(200, 201, 409, 422, 500))
    if c not in (200, 201):
        raise RuntimeError(f"retry failed {c}: {r}")
    return r["dagsterRunId"]


def wait_due_task(t, due, label, seconds=260):
    def poll():
        for x in records(t):
            if x.get("triggerKind") == "schedule" and x["status"] == "success":
                return x
        return None
    x = wait(poll, seconds)
    print("AUTO", label, x["dagsterRunId"], x["logicalPeriod"], x.get("outputVersionId"), flush=True)
    return x


today = ""


def capture_ui(case, status):
    save_json(f"{case}/state.json", status)
    if os.environ.get("ADS_UI_CAPTURE"):
        subprocess.run([os.environ["ADS_UI_CAPTURE"], base.split("/api/")[0], case,
                        str((out / case / "ui.json").resolve())], check=True, timeout=50)
    else:
        print("BACKEND ONLY: no ADS_UI_CAPTURE, browser evidence missing for", case, flush=True)


def collect_result(case, success, executions, attempts=None):
    """Fresh test assets must have exactly one published version, even after retry."""
    asset = success["outputAssetId"]
    versions = api(f"assets/{asset}/versions")["versions"] or []
    if attempts is None:
        attempts = api("dagster/attempts?execKey=" + quote(success["execKey"], safe=""))["attempts"] or []
    successes = [x for x in executions if x["status"] == "success"]
    save_json(f"{case}/ledger.json", dict(executions=executions, attempts=attempts, versions=versions))
    check(case + "_one_version",
          len(successes) == 1 and len(versions) == 1 and versions[0]["id"] == success["outputVersionId"],
          dict(attempts=len(attempts), successes=len(successes), versions=len(versions)))
    return dict(attempts=str(len(attempts)), ledger_successes=str(len(successes)), commits=str(len(versions)))


def model_result(case, table, expected):
    query = api("query", {"sql": f"select answer from {table}"})
    rows = query["rows"]
    answers = [int(r["answer"] if isinstance(r, dict) else r[0]) for r in rows]
    check(case + "_actual_output", answers == [expected], answers)
    save_json(f"{case}/data.json", dict(table=table, query=query))
    return dict(actual_rows=str(len(rows)), duplicate_rows=str(len(rows) - len(set(answers))))


# Query the isolated Dagster webserver directly, independently of Studio's
# executions/attempts API. No extra host port or credentials are required.
ENGINE_QUERY = """
import json,urllib.request
query = "{ runsOrError(limit:100){ ... on Runs { results {runId status tags{key value}}}}}"
req = urllib.request.Request("http://127.0.0.1:3000/graphql", data=json.dumps({"query":query}).encode(),headers={"Content-Type":"application/json"})
print(json.dumps(json.load(urllib.request.urlopen(req,timeout=10))))
"""


def collect_engine_runs():
    raw = json.loads(compose("exec", "-T", "dagster-webserver", "python", "-c", ENGINE_QUERY))
    save_json("engine.json", raw)
    runs = raw["data"]["runsOrError"]["results"]
    return runs and all(run["status"] in ("SUCCESS", "FAILURE", "CANCELED") for run in runs)


def publish_matrix():
    wait(ready)
    seed = model("initial", "select 1 as n")
    publish([seed["id"]], {seed["id"]:seed["scheduleRevision"]}, "seed")
    for mode in ("single", "batch"):
        for i, flag in enumerate(("testFailFinalReload","testReturnStaleLoaded","testFailScheduleToggle")):
            name = f"{mode}_{i}"
            tasks = [model("pub_"+name, "select 1 as n")]
            if mode=="batch":
                tasks.append(model("extra_"+name, "select 2 as n"))
            before = current_release()
            body = dict(idempotencyKey=name, **{flag: True})
            if mode=="single":
                endpoint = path(tasks[0])+"/publish"
                body.update(expectedScheduleRevision=tasks[0]["scheduleRevision"])
            else:
                endpoint = "tasks/batch-publish"
                body.update(taskIds=[t["id"] for t in tasks],expectedScheduleRevisions={t["id"]:t["scheduleRevision"] for t in tasks})
            reply=api(endpoint,body)
            state=api("dagster/status")
            save_json(name+"/response.json",reply)
            save_json(name+"/state.json",state)
            rid=reply["releaseId"]
            assert rid!=before and reply.get("dagsterSyncStatus")=="sync_pending",reply
            if os.environ.get("ADS_UI_CAPTURE"):
                subprocess.run([os.environ["ADS_UI_CAPTURE"],base.split("/api/")[0],"final",
                                str((out/name/"ui.json").resolve())],check=True,timeout=50)
            else:
                raise RuntimeError("browser evidence required")
            api("dagster/reconcile",{})
            after=api("dagster/status")["state"]
            save_json(name+"/after.json",after)
            assert after["activeReleaseId"]==after["loadedReleaseId"]==rid and not after.get("lastSyncError")
            api(endpoint,body)
            assert current_release()==rid and len([r for r in release_list() if r["releaseId"]==rid])==1
            print("PASS",mode,flag,rid,flush=True)
    return 0

def run():
    global base, today
    wait(ready)
    now = dt.datetime.now(UTC)
    today = now.date().isoformat()
    # One real tick for the old active release (candidate) and one for the
    # reconciled final release. Keep them one minute apart to avoid idle waits.
    due1 = (now + dt.timedelta(seconds=40)).replace(second=0, microsecond=0)
    if due1 <= now + dt.timedelta(seconds=8):
        due1 += dt.timedelta(minutes=1)
    due2 = due1 + dt.timedelta(minutes=1)
    sql_pg("""create table orders(id int primary key, amount int, status text, updated_at timestamptz);
    insert into orders values(1,100,'paid','2026-01-01 03:00+00'),(2,200,'paid','2026-01-01 03:00+00'),
    (3,999,'unpaid','2026-01-01 03:00+00');""")
    conn = api("connections", dict(name="fault_pg", kind="postgres", purpose="sync", host="review-pg",
                                   port=5432, database="orders_src", username="postgres", password=dbpass,
                                   allowSync=True, allowDirectQuery=False))
    # Old active release has two real schedules: one for candidate, one for final.
    cand_base = model("fault_cand_base", "select 41 as answer", cron=f"{due1.minute} {due1.hour} * * *")
    final_base = model("fault_final_base", "select 40 as answer", cron=f"{due2.minute} {due2.hour} * * *")
    c, r = publish([cand_base["id"], final_base["id"]],
                   {cand_base["id"]: cand_base["scheduleRevision"], final_base["id"]: final_base["scheduleRevision"]},
                   "fault-publish-0")
    if c not in (200, 201):
        raise RuntimeError(f"initial publish failed: {c} {r}")
    release0 = r["releaseId"]
    print("RELEASE0", release0, "due", due1, due2, flush=True)

    # ---------------- candidate load failure ----------------
    cand_new = model("fault_cand_new", "select 51 as answer")
    t0 = now_iso()
    c, cr = publish([cand_new["id"]], {cand_new["id"]: cand_new["scheduleRevision"]},
                    "fault-candidate", testFailLoad=True, testFailLoadReason="controlled candidate load failure")
    fault_at = now_iso()
    cand_rel = next((x for x in release_list() if x["status"] == "failed" and x["releaseId"] != release0), None)
    if not cand_rel:
        raise RuntimeError("candidate release record missing")
    cand_target = cand_rel["releaseId"]
    st = api("dagster/status")
    check("candidate_blocked", c == 422 and st["state"]["activeReleaseId"] == release0,
          dict(http=c, active=st["state"]["activeReleaseId"], target=cand_target))
    save_json("candidate/publish.json", dict(before=release0, response=cr, http=c,
                                             target=cand_target, status=st, at=fault_at))
    fault_window = dict(task_id=cand_new["id"], at=now_iso(), executions=records(cand_new))
    check("candidate_no_target_execution", not fault_window["executions"], fault_window)
    capture_ui("candidate", st)
    auto1 = wait_due_task(cand_base, due1, "candidate-old-active")
    verified = now_iso()
    save_json("candidate/dagster.json", dict(initial_release=release0, failed_candidate=cand_target,
                                             old_active_run=auto1, at=verified))
    save_json("candidate/ledger.json", dict(fault_window=fault_window, executions=records(cand_base)))
    model_result("candidate", "fault_cand_base", 41)
    save_json("candidate/api.json", dict(status=api("dagster/status"), releases=release_list()))
    candidate_row = dict(
        case_id="candidate", phase="candidate_load_failed", observed_at=t0, fault_at=fault_at,
        verified_at=verified, before_release=release0, target_release=cand_target,
        loaded_at_fault=release0, ui_at_fault="failed", active_after=release0, loaded_after=release0,
        task_id=cand_new["id"], period="NA", exec_key="NA", run_ids="NA", success_run="NA",
        attempts="NA", ledger_successes=str(len(fault_window["executions"])), commits=str(len(fault_window["executions"])), output_version="NA", outcome="failed",
        expected_rows="NA", actual_rows="NA", duplicate_rows="NA",
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a="NA", reply_b="NA", reused="false",
        fault_ref="candidate/publish.json", dagster_ref="candidate/dagster.json",
        ledger_ref="candidate/ledger.json", data_ref="candidate/data.json",
        api_ref="candidate/api.json", state_ref="candidate/state.json", ui_ref="candidate/ui.json",
    )

    # ---------------- final reload failure ----------------
    final_extra = model("fault_final_extra", "select 52 as answer")
    t0 = now_iso()
    c, fr = publish([final_extra["id"]], {final_extra["id"]: final_extra["scheduleRevision"]},
                    "fault-final", testFailFinalReload=True)
    fault_at = now_iso()
    final_target = fr.get("releaseId")
    st = api("dagster/status")
    check("final_pending_honest",
          c in (200, 201) and fr.get("dagsterSyncStatus") == "sync_pending" and
          st["state"]["activeReleaseId"] == final_target and
          st["state"]["loadedReleaseId"] != final_target and bool(st["state"].get("lastSyncError")),
          dict(http=c, resp=fr, state=st["state"]))
    save_json("final/publish.json", dict(before=release0, response=fr, http=c, target=final_target,
                                         status=st, at=fault_at))
    fault_window = dict(task_id=final_extra["id"], at=now_iso(), executions=records(final_extra))
    check("final_no_target_execution", not fault_window["executions"], fault_window)
    capture_ui("final", st)
    api("dagster/reconcile", {})
    reconciled = api("dagster/status")
    check("final_reconciled_target",
          reconciled["state"]["loadedReleaseId"] == final_target and
          reconciled["state"]["activeReleaseId"] == final_target and
          not reconciled["state"].get("lastSyncError"),
          reconciled["state"])
    auto2 = wait_due_task(final_base, due2, "final-reconciled")
    verified = now_iso()
    save_json("final/dagster.json", dict(target_release=final_target, reconciled=reconciled,
                                         scheduled_run=auto2, at=verified))
    save_json("final/ledger.json", dict(fault_window=fault_window, executions=records(final_base)))
    actual = model_result("final", "fault_final_base", 40)
    save_json("final/api.json", dict(status=api("dagster/status"), releases=release_list()))
    final_row = dict(
        case_id="final", phase="sync_pending", observed_at=t0, fault_at=fault_at,
        verified_at=verified, before_release=release0, target_release=final_target,
        loaded_at_fault=release0, ui_at_fault="pending", active_after=final_target,
        loaded_after=final_target, task_id=final_extra["id"], period="NA", exec_key="NA",
        run_ids=auto2["dagsterRunId"], success_run=auto2["dagsterRunId"], attempts=str(auto2["attempt"]),
        ledger_successes=str(sum(x["status"] == "success" for x in records(final_base))),
        commits=str(len(fault_window["executions"])), output_version=auto2["outputVersionId"],
        outcome="success", expected_rows="1", **actual,
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a="NA", reply_b="NA", reused="false",
        fault_ref="final/publish.json", dagster_ref="final/dagster.json",
        ledger_ref="final/ledger.json", data_ref="final/data.json",
        api_ref="final/api.json", state_ref="final/state.json", ui_ref="final/ui.json",
    )

    # Publish all execution-fault tasks in one release after the real final tick.
    job = api("sync-jobs", dict(name="fault_sync_job", connectionId=conn["id"], sourceSchema="public",
                                sourceTable="orders", targetTable="fault_sync", mode="incremental",
                                primaryKey="id", cursorField="updated_at", storageMode="local",
                                filterRule=dict(version=1, mode="builder",
                                                tree=dict(type="group", op="AND", children=[
                                                    dict(type="cond", op="=", column="status", value="paid", valueRaw="paid")]))))
    sync_task = task("fault_sync_task", job["id"], kind="sync")
    drop_job = api("sync-jobs", dict(name="fault_drop_sync_job", connectionId=conn["id"], sourceSchema="public",
                                     sourceTable="orders", targetTable="fault_drop_sync", mode="incremental",
                                     primaryKey="id", cursorField="updated_at", storageMode="local",
                                     filterRule=dict(version=1, mode="builder",
                                                     tree=dict(type="group", op="AND", children=[
                                                         dict(type="cond", op="=", column="status", value="paid", valueRaw="paid")]))))
    model_task = model("fault_model_task", "select 42 as answer")
    drop_task = task("fault_drop_sync_task", drop_job["id"], kind="sync")
    same_task = model("fault_same_task", "select 44 as answer")
    conflict_task = model("fault_conflict_task", "select 45 as answer")
    dispatch_task = model("fault_dispatch_task", "select 46 as answer")
    fault_tasks = [sync_task, drop_task, model_task, same_task, conflict_task, dispatch_task]
    c, pr = publish([t["id"] for t in fault_tasks],
                    {t["id"]: t["scheduleRevision"] for t in fault_tasks}, "fault-publish-exec")
    if c not in (200, 201):
        raise RuntimeError(f"execution release publish failed: {c} {pr}")
    exec_release = pr["releaseId"]
    print("EXEC_RELEASE", exec_release, flush=True)
    rows = [candidate_row, final_row]
    period = today

    # ---------------- sync writing interruption ----------------
    before = api("sync-jobs/" + job["id"])
    t0 = now_iso()
    c, sr = submit(sync_task, "fault-sync-1", "hold_sync_writing", period)
    sync_run = sr["dagsterRunId"]
    def marker():
        p = compose("exec", "-T", "studio", "sh", "-c",
                    "find /data/test-faults -name hold.json -type f -printf '%T@ %p\\n' 2>/dev/null | sort -n | tail -1")
        if not p:
            return None
        parts = p.split(None, 1)
        if len(parts) != 2:
            return None
        raw = compose("exec", "-T", "studio", "sh", "-c", "cat " + parts[1])
        return json.loads(raw)
    mk = wait(marker, 120, .3)
    observed = now_iso()
    pid = mk.get("pid")
    ps_before = compose("exec", "-T", "studio", "sh", "-c",
                        "echo pid=%s; tr '\\0' ' ' < /proc/%s/cmdline 2>/dev/null; echo; "
                        "for p in /proc/[0-9]*; do c=$(tr '\\0' ' ' < $p/cmdline 2>/dev/null); "
                        "case \"$c\" in *ducklake_runner*) echo \"$p $c\";; esac; done" % (pid, pid))
    save_json("sync/fault.json", dict(marker=mk, observed_at=observed, process=ps_before,
                                      marker_at=mk.get("at")))
    fault_at = now_iso()
    compose("restart", "studio")
    base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
    wait(ready)
    api("dagster/reconcile", {})
    failed = wait_after_restart(sync_task, sync_run, 180)
    check("sync_interrupted_real_write", mk.get("stage") == "sync_writing" and
          "ducklake_runner.py" in ps_before,
          dict(marker=mk, run=failed["status"]))
    retry = try_retry(sync_task, sync_run)
    sync_success = wait_success(sync_task, retry, 240)
    verified = now_iso()
    after = api("sync-jobs/" + job["id"])
    batches = api("sync-jobs/" + job["id"] + "/batches")
    data = api("query", {"sql": "select count(*) as c, count(distinct id) as d, sum(amount) as s from fault_sync"})["rows"][0]
    vals = list(data.values()) if isinstance(data, dict) else list(data)
    actual_rows, distinct_rows, amount = int(vals[0]), int(vals[1]), int(vals[2])
    attempts = api("dagster/attempts?execKey=" + quote(sync_success["execKey"], safe=""))["attempts"]
    all_execs = records(sync_task)
    success_count = sum(1 for x in all_execs if x["status"] == "success")
    check("sync_single_commit_and_watermark",
          actual_rows == 2 and distinct_rows == 2 and amount == 300 and success_count == 1 and
          (after.get("confirmedWatermark") or "") != (before.get("confirmedWatermark") or ""),
          dict(rows=actual_rows, distinct=distinct_rows, amount=amount, beforeWM=before.get("confirmedWatermark"),
               afterWM=after.get("confirmedWatermark"), executions=all_execs, attempts=attempts))
    save_json("sync/dagster.json", dict(run_ids=[sync_run, retry], failed=failed, success=sync_success))
    counts = collect_result("sync", sync_success, all_execs, attempts)
    save_json("sync/data.json", dict(query=data, before=before, after=after, batches=batches))
    save_json("sync/api.json", dict(submit=sr, retry=retry))
    rows.append(dict(
        case_id="sync", phase="sync_writing", observed_at=observed, fault_at=fault_at,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=sync_task["id"], period=period,
        exec_key=sync_success["execKey"], run_ids=f"{sync_run}|{retry}",
        success_run=retry, **counts, output_version=sync_success.get("outputVersionId", ""),
        outcome="success", expected_rows="2", actual_rows=str(actual_rows), duplicate_rows=str(actual_rows - distinct_rows),
        watermark_before=before.get("confirmedWatermark") or "EMPTY",
        expected_watermark="2026-01-01 11:00:00+08",
        watermark_after=after.get("confirmedWatermark") or "EMPTY",
        reply_a="NA", reply_b="NA", reused="false",
        fault_ref="sync/fault.json", dagster_ref="sync/dagster.json",
        ledger_ref="sync/ledger.json", data_ref="sync/data.json", api_ref="sync/api.json", ui_ref="",
    ))

    # ---------------- dbt process interruption ----------------
    t0 = now_iso()
    arm("dbt_executing", model_task, period)
    c, mr = submit(model_task, "fault-model-1", period=period)
    model_run = mr["dagsterRunId"]
    hold = wait_hold(lambda x: x.get("target") == "dbt_executing" and x.get("runId") == model_run, 120)
    observed = now_iso()
    ps_before = compose("exec", "-T", "studio", "sh", "-c",
                        "for p in /proc/[0-9]*; do c=$(tr '\\0' ' ' < $p/cmdline 2>/dev/null); "
                        "case \"$c\" in *dbt*) echo \"$p $c\";; esac; done")
    save_json("model/fault.json", dict(hold=hold, observed_at=observed, process=ps_before))
    fault_at = now_iso()
    compose("restart", "studio")
    base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
    wait(ready)
    api("dagster/reconcile", {})
    failed = wait_after_restart(model_task, model_run, 180)
    check("model_dbt_process_hit", "dbt" in ps_before and hold.get("target") == "dbt_executing",
          dict(hold=hold, ps=ps_before[:400]))
    retry = try_retry(model_task, model_run)
    model_success = wait_success(model_task, retry, 240)
    verified = now_iso()
    attempts = api("dagster/attempts?execKey=" + quote(model_success["execKey"], safe=""))["attempts"]
    all_execs = records(model_task)
    success_count = sum(1 for x in all_execs if x["status"] == "success")
    data = api("query", {"sql": "select answer from fault_model_task"})["rows"][0]
    answer = int(list(data.values())[0] if isinstance(data, dict) else data[0])
    check("model_single_commit_after_dbt_restart",
          answer == 42 and success_count == 1 and len(attempts) >= 2 and model_success.get("outputVersionId"),
          dict(answer=answer, success_count=success_count, attempts=attempts))
    save_json("model/dagster.json", dict(run_ids=[model_run, retry], failed=failed, success=model_success))
    counts = collect_result("model", model_success, all_execs, attempts)
    measured = model_result("model", "fault_model_task", 42)
    save_json("model/api.json", dict(submit=mr, retry=retry))
    rows.append(dict(
        case_id="model", phase="dbt_executing", observed_at=observed, fault_at=fault_at,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=model_task["id"], period=period,
        exec_key=model_success["execKey"], run_ids=f"{model_run}|{retry}",
        success_run=retry, **counts, output_version=model_success.get("outputVersionId", ""),
        outcome="success", expected_rows="1", **measured,
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a="NA", reply_b="NA", reused="false",
        fault_ref="model/fault.json", dagster_ref="model/dagster.json",
        ledger_ref="model/ledger.json", data_ref="model/data.json", api_ref="model/api.json", ui_ref="",
    ))

    # ---------------- dispatched but unacknowledged ----------------
    t0 = now_iso()
    arm("launched_unacknowledged", dispatch_task, period)
    first_holder = {}
    def dispatch_submit():
        try:
            first_holder["result"] = submit(dispatch_task, "fault-dispatch-1", period=period)
        except Exception as exc:
            first_holder["error"] = str(exc)[:500]
    dispatch_thread = threading.Thread(target=dispatch_submit, daemon=True)
    dispatch_thread.start()
    hold = wait_hold(lambda x: x.get("target") == "launched_unacknowledged" and
                     x.get("taskId") == dispatch_task["id"], 120)
    dispatch_run = hold["runId"]
    observed = now_iso()
    save_json("dispatch/fault.json", dict(hold=hold, observed_at=observed))
    fault_at = now_iso()
    compose("restart", "studio")
    base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
    wait(ready)
    dispatch_thread.join(10)
    api("dagster/reconcile", {})
    dispatch_success = wait_success(dispatch_task, dispatch_run, 180)
    before_replay = records(dispatch_task)
    replies = []
    for _ in range(2):
        code, obj = call(path(dispatch_task) + "/run",
                         dict(logicalPeriod=period, bizDate=period, mode="default",
                              idempotencyKey="fault-dispatch-1"), allowed=(200, 201, 409, 422, 500))
        replies.append((code, obj))
    verified = now_iso()
    check("dispatch_recovery_reuses_run",
          all(c in (200, 201) and o.get("dagsterRunId") == dispatch_run for c, o in replies) and
          len(records(dispatch_task)) == len(before_replay),
          dict(replies=[(c, o.get("dagsterRunId")) for c, o in replies], before=before_replay, after=records(dispatch_task)))
    save_json("dispatch/dagster.json", dict(run=dispatch_success, replies=replies))
    counts = collect_result("dispatch", dispatch_success, records(dispatch_task))
    measured = model_result("dispatch", "fault_dispatch_task", 46)
    save_json("dispatch/api.json", dict(first=first_holder, replies=replies, reconcile=api("dagster/status")))
    rows.append(dict(
        case_id="dispatch", phase="launched_unacknowledged", observed_at=observed, fault_at=fault_at,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=dispatch_task["id"], period=period,
        exec_key=dispatch_success["execKey"], run_ids=dispatch_run,
        success_run=dispatch_run, **counts,
        output_version=dispatch_success.get("outputVersionId", ""), outcome="success",
        expected_rows="1", **measured,
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a=dispatch_run, reply_b=dispatch_run, reused="true",
        fault_ref="dispatch/fault.json", dagster_ref="dispatch/dagster.json",
        ledger_ref="dispatch/ledger.json", data_ref="dispatch/data.json", api_ref="dispatch/api.json", ui_ref="",
    ))

    # ---------------- committed response lost ----------------
    t0 = now_iso()
    drop_before = api("sync-jobs/" + drop_job["id"])
    c, dr = submit(drop_task, "fault-drop-1", "drop_response_after_commit:" + drop_task["id"], period)
    drop_run = dr["dagsterRunId"]
    drop_dagster_status = wait_dagster_terminal(drop_run, 180)
    drop_ledger = next(x for x in records(drop_task) if x.get("dagsterRunId") == drop_run)
    drop_failed = {"status": "failed", "dagsterRunId": drop_run,
                   "error": "Dagster run failed after the formal commit and lost HTTP response",
                   "dagsterStatus": drop_dagster_status, "ledger": drop_ledger}
    observed = now_iso()
    fault_at = now_iso()
    replay_code, replay = call(path(drop_task) + "/run",
                               dict(logicalPeriod=period, bizDate=period, mode="default",
                                    idempotencyKey="fault-drop-1"), allowed=(200, 201, 409, 422))
    drop_retry = try_retry(drop_task, drop_run)
    wait_dagster_success(drop_retry, 240)
    drop_success = next(x for x in records(drop_task) if x["status"] == "success")
    verified = now_iso()
    attempts = api("dagster/attempts?execKey=" + quote(drop_success["execKey"], safe=""))["attempts"]
    all_execs = records(drop_task)
    success_count = sum(1 for x in all_execs if x["status"] == "success")
    drop_after = api("sync-jobs/" + drop_job["id"])
    data = api("query", {"sql": "select count(*) as c, count(distinct id) as d, sum(amount) as s from fault_drop_sync"})["rows"][0]
    vals = list(data.values()) if isinstance(data, dict) else list(data)
    drop_rows, drop_distinct, drop_amount = int(vals[0]), int(vals[1]), int(vals[2])
    check("drop_committed_once_then_reused",
          drop_dagster_status == "FAILURE" and drop_ledger["status"] == "success" and
          replay_code in (200, 201) and
          replay.get("dagsterRunId") == drop_run and drop_rows == 2 and drop_distinct == 2 and
          drop_amount == 300 and success_count == 1 and
          (drop_after.get("confirmedWatermark") or "") != (drop_before.get("confirmedWatermark") or "") and
          len(attempts) >= 2 and drop_success.get("outputVersionId") == drop_ledger.get("outputVersionId"),
          dict(replay_code=replay_code, replay=replay, failed=drop_failed, success=drop_success,
               attempts=attempts, rows=drop_rows, distinct=drop_distinct, amount=drop_amount,
               beforeWM=drop_before.get("confirmedWatermark"), afterWM=drop_after.get("confirmedWatermark"),
               success_count=success_count))
    save_json("drop/fault.json", dict(failed=drop_failed, replay=replay, replay_code=replay_code,
                                      retry_run=drop_retry, at=observed))
    save_json("drop/dagster.json", dict(run_ids=[drop_run, drop_retry], failed=drop_failed, success=drop_success))
    counts = collect_result("drop", drop_success, all_execs, attempts)
    save_json("drop/data.json", dict(query=data, before=drop_before, after=drop_after,
                                     assets=api("assets")["assets"]))
    save_json("drop/api.json", dict(submit=dr, replay=replay, retry=drop_retry))
    rows.append(dict(
        case_id="drop", phase="committed_response_lost", observed_at=observed, fault_at=fault_at,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=drop_task["id"], period=period,
        exec_key=drop_success["execKey"], run_ids=f"{drop_run}|{drop_retry}",
        success_run=drop_retry, **counts, output_version=drop_success.get("outputVersionId", ""),
        outcome="success", expected_rows="2", actual_rows=str(drop_rows),
        duplicate_rows=str(drop_rows - drop_distinct),
        watermark_before=drop_before.get("confirmedWatermark") or "EMPTY",
        expected_watermark="2026-01-01 11:00:00+08",
        watermark_after=drop_after.get("confirmedWatermark") or "EMPTY",
        reply_a=drop_run, reply_b=drop_retry, reused="true",
        fault_ref="drop/fault.json", dagster_ref="drop/dagster.json",
        ledger_ref="drop/ledger.json", data_ref="drop/data.json", api_ref="drop/api.json", ui_ref="",
    ))

    # ---------------- concurrent same key ----------------
    t0 = now_iso()
    barrier = threading.Barrier(2)
    def same_call(i):
        barrier.wait()
        st = now_iso()
        c, r = call(path(same_task) + "/run",
                    dict(logicalPeriod=period, bizDate=period, mode="default",
                         idempotencyKey="fault-same-1"), allowed=(200, 201, 409, 422, 500))
        return dict(i=i, started=st, ended=now_iso(), code=c, response=r)
    with cf.ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(same_call, range(2)))
    same_run = replies[0]["response"].get("dagsterRunId")
    same_success = wait_success(same_task, same_run, 240)
    verified = now_iso()
    all_execs = records(same_task)
    check("same_key_concurrent_single_run",
          all(x["code"] in (200, 201) and x["response"].get("dagsterRunId") == same_run for x in replies) and
          len(all_execs) == 1,
          dict(replies=replies, executions=all_execs))
    save_json("same/fault.json", dict(replies=replies, at=observed if 'observed' in globals() else verified))
    save_json("same/dagster.json", dict(run=same_success))
    counts = collect_result("same", same_success, all_execs)
    measured = model_result("same", "fault_same_task", 44)
    save_json("same/api.json", dict(replies=replies))
    rows.append(dict(
        case_id="same", phase="concurrent_same_key", observed_at=t0, fault_at=t0,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=same_task["id"], period=period,
        exec_key=same_success["execKey"], run_ids=same_run, success_run=same_run,
        **counts,
        output_version=same_success.get("outputVersionId", ""), outcome="success",
        expected_rows="1", **measured,
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a=same_run, reply_b=same_run, reused="true",
        fault_ref="same/fault.json", dagster_ref="same/dagster.json",
        ledger_ref="same/ledger.json", data_ref="same/data.json", api_ref="same/api.json", ui_ref="",
    ))

    # ---------------- same key changed payload ----------------
    t0 = now_iso()
    _, first = submit(conflict_task, "fault-conflict-1", period=period)
    conflict_run = first["dagsterRunId"]
    conflict_success = wait_success(conflict_task, conflict_run, 240)
    fault_at = now_iso()
    c, cr = call(path(conflict_task) + "/run",
                 dict(logicalPeriod=(dt.datetime.now(UTC) - dt.timedelta(days=1)).date().isoformat(),
                      bizDate=(dt.datetime.now(UTC) - dt.timedelta(days=1)).date().isoformat(),
                      mode="default", idempotencyKey="fault-conflict-1"), allowed=(200, 201, 409, 422))
    verified = now_iso()
    all_execs = records(conflict_task)
    check("same_key_changed_payload_conflict", c == 409 and len(all_execs) == 1,
          dict(http=c, response=cr, executions=all_execs))
    save_json("conflict/fault.json", dict(first=first, second=cr, http=c))
    save_json("conflict/dagster.json", dict(run=conflict_success))
    counts = collect_result("conflict", conflict_success, all_execs)
    measured = model_result("conflict", "fault_conflict_task", 45)
    save_json("conflict/api.json", dict(first=first, second=cr, http=c))
    rows.append(dict(
        case_id="conflict", phase="same_key_changed_payload", observed_at=t0, fault_at=fault_at,
        verified_at=verified, before_release=exec_release, target_release=exec_release,
        loaded_at_fault=exec_release, ui_at_fault="", active_after=exec_release,
        loaded_after=exec_release, task_id=conflict_task["id"], period=period,
        exec_key=conflict_success["execKey"], run_ids=conflict_run, success_run=conflict_run,
        **counts,
        output_version=conflict_success.get("outputVersionId", ""), outcome="success",
        expected_rows="1", **measured,
        watermark_before="NA", expected_watermark="NA", watermark_after="NA",
        reply_a=conflict_run, reply_b="409", reused="false",
        fault_ref="conflict/fault.json", dagster_ref="conflict/dagster.json",
        ledger_ref="conflict/ledger.json", data_ref="conflict/data.json",
        api_ref="conflict/api.json", ui_ref="",
    ))

    wait(collect_engine_runs, seconds=60)
    columns = ["case_id", "phase", "observed_at", "fault_at", "verified_at", "before_release",
               "target_release", "loaded_at_fault", "ui_at_fault", "active_after", "loaded_after",
               "task_id", "period", "exec_key", "run_ids", "success_run", "attempts",
               "ledger_successes", "commits", "output_version", "outcome", "expected_rows",
               "actual_rows", "duplicate_rows", "watermark_before", "expected_watermark",
               "watermark_after", "reply_a", "reply_b", "reused", "fault_ref", "dagster_ref",
               "ledger_ref", "data_ref", "api_ref", "state_ref", "ui_ref"]
    with (out / "faults.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for row in rows:
            w.writerow({k: row.get(k, "") for k in columns})
    save_json("summary.json", dict(failures=sorted(failures), release0=release0,
                                   exec_release=exec_release, due1=due1.isoformat(),
                                   due2=due2.isoformat(), rows=len(rows)))
    print("FAILED:", sorted(failures), flush=True)
    return int(bool(failures))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("out", type=Path)
    ap.add_argument("--publish-matrix", action="store_true")
    args = ap.parse_args()
    if not (root / "docker-compose.yml").is_file() or not (root / "dagster/factory.py").exists():
        sys.exit("Run in the Agent Data Studio repository root")
    out = args.out
    out.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as tmp:
        raw = (root / "docker-compose.yml").read_text(encoding="utf-8-sig")
        old = "${ADS_PORT:-8080}:8080"
        if raw.count(old) != 1 or "ads_net:" not in raw:
            sys.exit("Check the changed Compose template before using this fixture")
        raw = raw.replace(old, "127.0.0.1::8080").replace("services:\n", """services:
  review-pg:
    image: postgres:18-alpine
    environment:
      POSTGRES_DB: orders_src
      POSTGRES_PASSWORD: "%s"
    networks: [ads_net]
""" % dbpass, 1)
        cfg = Path(tmp) / "review.yml"
        cfg.write_text(raw.replace("      ADS_ADDR:",
            '      ADS_ENABLE_TEST_FAULTS: "1"\n      ADS_DUCKLAKE_ENABLE_FAULT_INJECT: "1"\n      ADS_ADDR:', 1),
            encoding="utf-8")
        cmd = ["docker", "compose", "--project-directory", str(root), "-p", name, "-f", str(cfg)]
        print("ISOLATED PROJECT", name, flush=True)
        try:
            compose("up", "--no-build", "--pull", "never", "-d")
            base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
            sys.exit(publish_matrix() if args.publish_matrix else run())
        finally:
            compose("down", "-v", "--timeout", "5")
