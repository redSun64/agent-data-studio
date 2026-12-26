"""Run python3 check_03.py executions.csv. Checks consistency, not evidence authenticity."""
import csv, json, sys
from pathlib import Path
from datetime import datetime, timedelta
from decimal import Decimal

def require(ok, msg):
    if not ok:
        raise ValueError(msg)

def stamp(value):
    t=datetime.fromisoformat(value.replace("Z","+00:00"))
    require(t.tzinfo is not None,"missing time zone")
    return t

def verify_dispatch(root, row):
    def load(file):
        return json.loads(file.read_text(encoding="utf-8"))

    execution = load(root / row["evidence"])
    key = f"sched:{execution['workspaceId']}:{row['task_id']}:{row['period']}"
    for field, expected in {
        "execKey": key, "dagsterRunId": row["run_id"], "triggerKind": "schedule",
        "status": "success", "taskId": row["task_id"], "logicalPeriod": row["period"],
        "releaseId": row["release_id"], "outputVersionId": row["output_version"],
        "outputAssetId": row["asset_id"],
    }.items():
        require(execution[field] == expected, f"{key}: ledger mismatch {field}")

    if row["input_version"]:
        require(row["input_version"] in execution["boundInputs"].values(), f"{key}: wrong actual binding")
    require((stamp(execution["startedAt"]), stamp(execution["finishedAt"]), execution["attempt"]) ==
            (stamp(row["started_at"]), stamp(row["committed_at"]), int(row["attempt"])),
            f"{key}: execution time or attempt mismatch")
    tick_path = root / row["tick_ref"]
    schedules = load(tick_path)["data"]["schedulesOrError"]["results"]
    matches = [sc["name"] for sc in schedules for tick in sc["scheduleState"]["ticks"]
               if tick["status"] == "SUCCESS" and tick["timestamp"] == stamp(row["planned_at"]).timestamp()
               and tick["runIds"] == [row["run_id"]]]
    require(len(matches) == 1, f"{key}: expected one matching successful Schedule tick")
    runs = load(tick_path.with_name("allruns.json"))["data"]["runsOrError"]["results"]
    dispatched = []
    for run in runs:
        tags = {t["key"]: t["value"] for t in run["tags"]}
        if tags.get("ads/exec_key") == key:
            dispatched.append((run["runId"], run["status"], tags.get("dagster/schedule_name"),
                               tags.get("ads/release_id")))
    require(dispatched == [(row["run_id"], "SUCCESS", matches[0], row["release_id"])],
            f"{key}: missing, duplicate or mismatched Dagster Run")


def verify(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        rows=[r for r in csv.DictReader(f) if r["case"].strip() in ("3","03")]
    require(len(rows)==8,"need six scheduled successes and two readbacks")
    by={}
    reads={}
    for r in rows:
        n=r["node"]
        for k in (["evidence","tick_ref"] if n in ("A","B","C") else ["evidence"]):
            p=path.parent/r[k]
            require(r[k] and p.is_file() and p.stat().st_size>0,"missing "+k+" for "+n)
        if n in ("SQL_CURRENT","MCP_DEFAULT"):
            reads[n]=r
            continue
        require(n in ("A","B","C") and r["trigger"]=="schedule","unexpected node or manual trigger")
        require(all(r[k].strip() for k in ("release_id","task_id","run_id","output_version","asset_id")),"missing identifiers")
        t=stamp(r["planned_at"])
        require(t.minute=={"A":0,"B":15,"C":30}[n] and not t.second and not t.microsecond,"wrong firing offset")
        require(t.strftime("%Y-%m-%d-%H:00")==r["period"],"wrong period")
        require(t<=stamp(r["started_at"])<=stamp(r["committed_at"]),"invalid execution time")
        by.setdefault(r["period"],{})[n]=r
    require(len(by)==2 and len(reads)==2,"missing periods or readbacks")
    require(all(set(g)==set("ABC") for g in by.values()),"missing A/B/C")
    jobs=[r for g in by.values() for r in g.values()]
    require(len({r["release_id"] for r in jobs})==1,"expected a single release")
    for job in jobs:
        verify_dispatch(path.parent, job)
    require(len({r["run_id"] for r in jobs})==6,"duplicate run ID")
    require(len({r["task_id"] for r in jobs})==3 and len({r["asset_id"] for r in jobs})==3,"distinct A/B/C required")
    require(all(r["status"]=="success" and int(r["attempt"])>=1 for r in jobs),"non-success or no attempt")
    first,second=[by[k] for k in sorted(by)]
    require(stamp(second["A"]["planned_at"])-stamp(first["A"]["planned_at"])==timedelta(hours=1),"not consecutive")
    for n in "ABC":
        a,b=first[n],second[n]
        require(a["task_id"]==b["task_id"] and a["asset_id"]==b["asset_id"],"identity changed")
        require(a["run_id"]!=b["run_id"] and a["output_version"]!=b["output_version"],"reused period output")
    for g in (first,second):
        for u,v in ("AB","BC"):
            require(g[u]["output_version"]==g[v]["input_version"],"wrong binding "+u+v)
            require(stamp(g[u]["committed_at"])<=stamp(g[v]["started_at"]),"premature downstream")
    require(stamp(first["C"]["committed_at"])>stamp(second["C"]["committed_at"]),"no late C1")
    c1,c2=first["C"],second["C"]
    require(stamp(c1["started_at"])<=stamp(c1["bound_at"])<stamp(c2["committed_at"])<=stamp(c1["released_at"])<=stamp(c1["committed_at"]),"invalid hold or release window")
    for r,k in [(c1,"hold_ref"),(c1,"snapshot_ref"),(c2,"snapshot_ref"),(first["A"],"source_ref"),(second["A"],"source_ref")]:
        f=path.parent/r[k]
        require(r[k] and f.is_file() and f.stat().st_size,"missing "+k)
    for r in (c1,c2,*reads.values()):
        require(stamp(r["read_at"])>=stamp(c1["committed_at"]),"readback predates late commit")
    for r in reads.values():
        require(r["current_version"]==c2["output_version"],"readback did not use C2")
    for r,c,total in [(first["C"],2,300),(second["C"],4,1200)]+[(r,4,1200) for r in reads.values()]:
        require(int(r["row_count"])==c and Decimal(r["amount"])==total,"incorrect report")
        raw = json.loads((path.parent / (r["snapshot_ref"] or r["evidence"])).read_bytes())
        if r["node"] == "MCP_DEFAULT":
            require("error" not in raw and not raw["result"].get("isError"), "MCP returned error")
            raw = raw["result"]["structuredContent"]
            require(raw["tool"] == "s03_current_rpt", "unexpected MCP tool")
        require(raw["rows"] == [{"order_cnt": c, "total_amount": total}], "incorrect raw report")
    hold = json.loads((path.parent / c1["hold_ref"]).read_bytes())
    require(hold["target"] == "hold_before_write_lock" and hold["runId"] == c1["run_id"]
            and hold["boundAt"] == c1["bound_at"] and hold["releasedAt"] == c1["released_at"],
            "C1 hold evidence mismatch")
    asset = json.loads((path.parent / c2["evidence"]).with_name("asset_c_resolved.json").read_bytes())
    require(asset["id"] == c2["asset_id"] and asset["currentVersionId"] == c2["output_version"],
            "asset no longer points to C2")
    require(first["C"]["current_version"]==second["C"]["output_version"],"formal pointer demoted after C1")

if __name__=="__main__":
    try:
        verify(Path(sys.argv[1]))
    except (ValueError,KeyError,IndexError,ArithmeticError,OSError,TypeError) as e:
        sys.exit("FAIL 03: "+str(e))
    print("PASS 03 ledger and dispatch consistency; inspect raw evidence separately")
