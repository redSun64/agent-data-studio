"""Reconcile scenario 06 evidence summaries. Does not inject faults or authenticate logs."""
import argparse, csv, json, sys
from pathlib import Path
from datetime import datetime

PHASES = {
    "candidate": "candidate_load_failed",
    "final": "sync_pending",
    "sync": "sync_writing",
    "model": "dbt_executing",
    "dispatch": "launched_unacknowledged",
    "drop": "committed_response_lost",
    "same": "concurrent_same_key",
    "conflict": "same_key_changed_payload",
}
def need(ok, why):
    if not ok:
        raise ValueError(why)

def stamp(s):
    d=datetime.fromisoformat(s.replace("Z","+00:00"))
    need(d.tzinfo is not None,"timezone missing")
    return d

def read_json(path):
    value = json.loads(path.read_text(encoding="utf-8"))
    need(isinstance(value, dict) and value, f"empty or invalid JSON object: {path.name}")
    return value


def check_ui(path, row):
    case = row["case_id"]
    expected = "unchanged" if case == "candidate" else "pending"
    ui = read_json(path)
    need(ui["case"] == case and ui["state"] == expected and ui["text"].strip()
         and ui["url"].startswith(("http://", "https://")), case + " / browser state mismatch")
    text = ui["text"]
    need(row["active_after"] in text, case + " / active release not visible")
    if case == "candidate":
        need(row["target_release"] not in text and "待同步" not in text, "failed candidate visible")
    else:
        need("待同步" in text and "尚未完全生效" in text, "pending state not visible")
        need("目标版本 " + row["target_release"] in text and "已加载 " + row["loaded_at_fault"] in text
             and "生效版本 " + row["target_release"] not in text, "pending version labeled as active")
    need(ui["screenshot"] == "ui.png", case + " / missing screenshot reference")
    image = (path.parent / "ui.png").read_bytes()
    need(image.startswith(bytes.fromhex("89504e470d0a1a0a")) and b"IEND" in image,
         case + " / invalid screenshot")


def check_model(case, data, execution):
    table, answer = {
        "candidate": ("fault_cand_base", 41), "final": ("fault_final_base", 40),
        "model": ("fault_model_task", 42), "dispatch": ("fault_dispatch_task", 46),
        "same": ("fault_same_task", 44), "conflict": ("fault_conflict_task", 45),
    }[case]
    q = data["query"]
    need(data["table"] == table and q["inputs"] == [execution["outputAssetId"]]
         and q["rows"] == [{"answer": answer}], case + " / expected a query of the actual output asset")


def check_publish(r, evidence):
    case = r["case_id"]
    candidate = case == "candidate"
    before, target = r["before_release"], r["target_release"]
    fault, api = evidence["fault_ref"], evidence["api_ref"]
    state = evidence["state_ref"]["state"]
    expected = before if candidate else target
    need(fault["target"] == target and fault["before"] == before and fault["status"] == evidence["state_ref"]
         and state["activeReleaseId"] == expected and state["loadedReleaseId"] == r["loaded_at_fault"] == before,
         case + " / wrong release at failure")
    if candidate:
        need(fault["http"] == 422 and fault["response"]["error"]["code"] == "candidate_load_failed"
             and r["ui_at_fault"] == "failed", "candidate failure missing")
    else:
        need(fault["http"] in (200, 201) and fault["response"]["releaseId"] == target
             and fault["response"]["dagsterSyncStatus"] == "sync_pending" and state["lastSyncError"]
             and r["ui_at_fault"] == "pending", "final pending failure missing")
    after = api["status"]["state"]
    need(after["activeReleaseId"] == after["loadedReleaseId"] == expected and not after.get("lastSyncError")
         and any(x["releaseId"] == target and x["status"] == ("failed" if candidate else "active")
                 for x in api["releases"]), case + " / recovery not proven")
    run = evidence["dagster_ref"]["old_active_run" if candidate else "scheduled_run"]
    need(run["triggerKind"] == "schedule" and run["status"] == "success" and run["releaseId"] == expected
         and any(x["dagsterRunId"] == run["dagsterRunId"] and x["outputVersionId"] == run["outputVersionId"]
                 and x["status"] == "success" for x in evidence["ledger_ref"]["executions"]),
         case + " / missing real scheduled execution")
    check_model(case, evidence["data_ref"], run)


def check_execution(r, evidence, ids):
    case = r["case_id"]
    ledger, data = evidence["ledger_ref"], evidence["data_ref"]
    attempts, versions = ledger["attempts"], ledger["versions"]
    successes = [x for x in ledger["executions"] if x["status"] == "success"]
    need(len(successes) == int(r["ledger_successes"]) == 1 and
         len(versions) == int(r["commits"]) == 1, case + " / expected one ledger success and version")
    run = successes[0]
    need(run["execKey"] == r["exec_key"] and run["taskId"] == r["task_id"]
         and run["logicalPeriod"] == r["period"] and run["releaseId"] == r["before_release"]
         and run["outputVersionId"] == versions[0]["id"] == r["output_version"]
         and run["outputAssetId"] == versions[0]["assetId"]
         and run["dagsterRunId"] == (ids[0] if case == "drop" else r["success_run"]),
         case + " / ledger and asset identity mismatch")
    need(len(attempts) == int(r["attempts"]) == len(ids)
         and {x["dagsterRunId"] for x in attempts} == set(ids)
         and all(x["execKey"] == r["exec_key"] and x["taskId"] == r["task_id"] for x in attempts)
         and any(x["dagsterRunId"] == r["success_run"] and x["status"] == "success"
                 and x["outputVersionId"] == r["output_version"] for x in attempts),
         case + " / raw attempts mismatch")
    dag = evidence["dagster_ref"]
    api = evidence["api_ref"]
    if case in ("sync", "model", "drop"):
        need(len(ids) == 2 and dag["run_ids"] == ids and dag["failed"]["dagsterRunId"] == ids[0]
             and dag["failed"]["status"] == "failed" and api["submit"]["dagsterRunId"] == ids[0]
             and api["retry"] == r["success_run"] == ids[1], case + " / failed run or retry missing")
        result = dag["success"]
    else:
        result = dag["run"]
        if case == "dispatch":
            need(len(api["replies"]) == 2 and all(code in (200, 201) and reply["dagsterRunId"] == ids[0]
                                                    for code, reply in api["replies"]), "dispatch replay mismatch")
    need(result["dagsterRunId"] == run["dagsterRunId"] and result["outputVersionId"] == r["output_version"]
         and result["status"] == "success", case + " / wrong result")
    if case in ("sync", "drop"):
        q = data["query"]
        need((q["c"], q["d"], q["s"]) == (2, 2, 300) and int(r["actual_rows"]) == 2
             and (data["before"].get("confirmedWatermark") or "EMPTY") == r["watermark_before"] == "EMPTY"
             and data["after"]["confirmedWatermark"] == r["watermark_after"] == "2026-01-01 11:00:00+08",
             case + " / output rows or watermark mismatch")
    else:
        need(int(r["actual_rows"]) == 1, case + " / expected one model row")
        check_model(case, data, run)


def check_engine(runs, key, release, success, ids):
    observed = {}
    for run in runs:
        tags = {t["key"]: t["value"] for t in run["tags"]}
        if tags.get("ads/exec_key") != key:
            continue
        need(tags["ads/release_id"] == release, key + " / wrong Dagster release")
        need(run["runId"] not in observed, key + " / duplicate Run record")
        observed[run["runId"]] = run["status"]
    expected = {rid: "SUCCESS" if rid == success else "FAILURE" for rid in ids}
    need(observed == expected, key + " / actual Dagster Runs mismatch: " + str(observed))


def verify(path, backend_only=False):
    with path.open(encoding="utf-8-sig",newline="") as f:
        rows=list(csv.DictReader(f))
    need(len(rows)==len(PHASES) and {r["case_id"] for r in rows}==set(PHASES),"need all eight distinct fault cases")
    engine = read_json(path.parent / "engine.json")["data"]["runsOrError"]["results"]
    need(len(engine) < 100, "Dagster evidence may be truncated")
    for r in rows:
        k=r["case_id"]
        def check(ok, why):
            need(ok,k+" / "+why)
        check(r["phase"]==PHASES[k],"fault point missing")
        check(stamp(r["observed_at"])<=stamp(r["fault_at"])<stamp(r["verified_at"]),"timeline")
        refs=["fault_ref","dagster_ref","ledger_ref","data_ref","api_ref"]
        if k in ("candidate","final"):
            refs.append("state_ref")
        evidence = {key: read_json(path.parent / r[key]) for key in refs}
        check(r["before_release"] and r["loaded_after"]==r["active_after"] and r["active_after"],"not reconciled")
        check(r["watermark_before"] and r["watermark_after"] and r["expected_watermark"]==r["watermark_after"],"watermark mismatch")
        if k in ("candidate","final"):
            check(r["target_release"] and r["target_release"]!=r["before_release"],"missing new release")
            expected=r["before_release"] if k=="candidate" else r["target_release"]
            check(r["active_after"]==expected and r["ui_at_fault"] in ("failed","pending") and r["loaded_at_fault"]!=r["target_release"],"false activation")
            check(int(r["commits"])==0 and r["watermark_before"]==r["watermark_after"],"unexpected production write")
            check_publish(r, evidence)
            auto = evidence["dagster_ref"]["old_active_run" if k == "candidate" else "scheduled_run"]
            check_engine(engine, auto["execKey"], expected, auto["dagsterRunId"], [auto["dagsterRunId"]])
            window = evidence["ledger_ref"]["fault_window"]
            check(window["task_id"] == r["task_id"] and window["executions"] == []
                  and stamp(r["fault_at"]) <= stamp(window["at"]) <= stamp(r["verified_at"]),
                  "unexpected execution in publication fault window")
            if not backend_only:
                check_ui(path.parent / r["ui_ref"], r)
            continue
        check(r["active_after"]==r["before_release"],"unexpected release change")
        ids=[x.strip() for x in r["run_ids"].split("|") if x.strip()]
        check(ids and len(ids)==len(set(ids)) and r["success_run"] in ids,"missing or duplicate run")
        check(r["exec_key"] and r["task_id"] and r["period"] and r["output_version"],"missing identity")
        check(r["outcome"]=="success" and int(r["commits"])==1 and int(r["ledger_successes"])==1,"expected one committed success")
        check(int(r["attempts"])>=len(ids) and int(r["duplicate_rows"])==0,"attempts or duplicates")
        check(int(r["actual_rows"])==int(r["expected_rows"])>0,"nonempty fixture mismatch")
        if k in ("sync","drop"):
            check(r["watermark_after"] not in ("NA",r["watermark_before"]),"use an advancing incremental batch")
        if k in ("same","conflict","dispatch"):
            check(len(ids)==1,"duplicate launch")
        if k=="same":
            check(r["reply_a"]==r["reply_b"]==r["success_run"],"same key replies")
        if k=="conflict":
            check(r["reply_a"]==r["success_run"] and r["reply_b"]=="409","different content not rejected")
        if k=="drop":
            check(r["reused"]=="true","lost response must reuse committed result")
        check_execution(r, evidence, ids)
        check_engine(engine, r["exec_key"], r["active_after"], r["success_run"], ids)
        fault = evidence["fault_ref"]
        if k=="sync":
            marker=fault.get("marker") or {}
            check(marker.get("stage")=="sync_writing" and marker.get("pid"),
                  "sync evidence did not hit sync_writing")
            check("ducklake_runner.py" in (fault.get("process") or ""),
                  "sync evidence lacks the real DuckLake writer process")
        elif k=="model":
            hold=fault.get("hold") or {}
            check(hold.get("target")=="dbt_executing" and hold.get("runId"),
                  "model evidence did not hit dbt_executing")
            check("dbt" in (fault.get("process") or ""),
                  "model evidence lacks the real dbt child process")
        elif k=="dispatch":
            hold=fault.get("hold") or {}
            check(hold.get("target")=="launched_unacknowledged" and hold.get("runId")==r["success_run"],
                  "dispatch evidence does not name the original unacknowledged Run")
        elif k=="drop":
            check((fault.get("failed") or {}).get("status")=="failed" and
                  (fault.get("replay") or {}).get("dagsterRunId")==r["run_ids"].split("|")[0] and
                  fault.get("retry_run")==r["success_run"],
                  "drop evidence does not preserve committed response loss and retry reuse")
        elif k=="same":
            reps=fault.get("replies") or []
            check(len(reps)==2 and all(x.get("code") in (200,201) and
                  (x.get("response") or {}).get("dagsterRunId")==r["success_run"] for x in reps),
                  "same evidence lacks two real overlapping successful replies")
            check(reps[0].get("started")<reps[1].get("ended") and reps[1].get("started")<reps[0].get("ended"),
                  "same-key requests did not actually overlap")
        elif k=="conflict":
            check(fault.get("http")==409 and r["reply_b"]=="409",
                  "conflict evidence does not show the real 409 rejection")

if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--backend-only", action="store_true", help="exclude browser evidence; partial result only")
    args = parser.parse_args()
    try:
        verify(args.path, args.backend_only)
    except (ValueError, IndexError, KeyError, TypeError, OSError, AttributeError) as e:
        sys.exit("FAIL 06: "+str(e))
    print("PARTIAL 06 backend only; browser NOT checked" if args.backend_only else
          "PASS 06 evidence consistency; review screenshots and raw logs separately")
