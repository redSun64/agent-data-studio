"""Run python3 check_03.py executions.csv. Checks consistency, not evidence authenticity."""
import csv, sys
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
    require(first["C"]["current_version"]==second["C"]["output_version"],"formal pointer demoted after C1")

if __name__=="__main__":
    try:
        verify(Path(sys.argv[1]))
    except (ValueError,KeyError,IndexError,ArithmeticError,OSError) as e:
        sys.exit("FAIL 03: "+str(e))
    print("PASS 03 ledger consistency only; inspect raw evidence separately")
