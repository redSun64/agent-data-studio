"""Reconcile scenario 06 evidence summaries. Does not inject faults or authenticate logs."""
import csv, json, sys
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

def verify(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        rows=list(csv.DictReader(f))
    need(len(rows)==len(PHASES) and {r["case_id"] for r in rows}==set(PHASES),"need all eight distinct fault cases")
    for r in rows:
        k=r["case_id"]
        def check(ok, why):
            need(ok,k+" / "+why)
        check(r["phase"]==PHASES[k],"fault point missing")
        check(stamp(r["observed_at"])<=stamp(r["fault_at"])<stamp(r["verified_at"]),"timeline")
        refs=["fault_ref","dagster_ref","ledger_ref","data_ref","api_ref"]
        if k in ("candidate","final"):
            refs+=["ui_ref"]
        for key in refs:
            p=path.parent/r[key]
            check(r[key] and p.is_file() and p.stat().st_size>0,"missing "+key)
        check(r["before_release"] and r["loaded_after"]==r["active_after"] and r["active_after"],"not reconciled")
        check(r["watermark_before"] and r["watermark_after"] and r["expected_watermark"]==r["watermark_after"],"watermark mismatch")
        if k in ("candidate","final"):
            check(r["target_release"] and r["target_release"]!=r["before_release"],"missing new release")
            expected=r["before_release"] if k=="candidate" else r["target_release"]
            check(r["active_after"]==expected and r["ui_at_fault"] in ("failed","pending") and r["loaded_at_fault"]!=r["target_release"],"false activation")
            check(int(r["commits"])==0 and r["watermark_before"]==r["watermark_after"],"unexpected production write")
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
        # Stronger evidence checks: the CSV is a ledger, not proof by itself.
        # Read the raw JSON attachments and require the real fault/Run facts.
        def jload(key):
            p=path.parent/r[key]
            try:
                return json.loads(p.read_text(encoding="utf-8"))
            except Exception as e:
                check(False,key+" is not valid JSON: "+str(e))
                return {}
        fault=jload("fault_ref")
        if k=="candidate":
            check(fault.get("target")==r["target_release"],"candidate target evidence mismatch")
            ui=jload("ui_ref")
            check((ui.get("state") or {}).get("activeReleaseId")==r["before_release"],
                  "candidate UI/state still shows a different active release")
        elif k=="final":
            ui=jload("ui_ref")
            check((ui.get("state") or {}).get("activeReleaseId")==r["target_release"] and
                  (ui.get("state") or {}).get("loadedReleaseId")!=r["target_release"],
                  "final UI evidence does not show pending target")
            check((ui.get("state") or {}).get("lastSyncError"),"final UI evidence lacks pending error")
        elif k=="sync":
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
        if k not in ("candidate","final"):
            dagster_text=(path.parent/r["dagster_ref"]).read_text(encoding="utf-8")
            ledger_text=(path.parent/r["ledger_ref"]).read_text(encoding="utf-8")
            check(r["success_run"] in dagster_text,"dagster evidence does not name success_run")
            check(r["exec_key"] in ledger_text,"ledger evidence does not name exec_key")
            check(r["success_run"] in ledger_text,"ledger evidence does not name success_run")
if __name__=="__main__":
    try:
        verify(Path(sys.argv[1]))
    except (ValueError,IndexError,KeyError,TypeError,OSError) as e:
        sys.exit("FAIL 06: "+str(e))
    print("PASS 06 summary only; compare raw Dagster, ledger, UI, watermark and data evidence")
