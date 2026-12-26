"""Real Asia/Shanghai midnight boundary under the isolated Dagster clock."""
from datetime import datetime, timedelta, timezone
import time
from run_strict_03 import api, get_sched_ticks, gql, save, set_clock, wait_healthy, wait_sched_success

def call(path, body=None):
    return api("GET" if body is None else "POST", "/api/workspaces/default/" + path, body)[1]

def main():
    zone = timezone(timedelta(hours=8))
    midnight = datetime.now(zone).replace(hour=0, minute=0, second=0, microsecond=0)
    start = midnight.astimezone(timezone.utc)
    set_clock(start - timedelta(minutes=5), "before Shanghai midnight")
    wait_healthy()
    tasks = []
    for offset in (-1, 0):
        prev = None
        for index in range(2):
            name = f"midnight_{-offset}_{index}"
            sql = "select 42 as answer" if not prev else "select answer+1 as answer from {{ ref('" + prev["name"] + "') }}"
            ref = call("models", dict(name=name, materialization="table", sql=sql))
            deps = [] if not prev else [dict(upstreamTaskId=prev["id"], upstreamOutputName=prev["outputName"],
                                            depType="same_cycle", source="manual")]
            prev = call("tasks", dict(kind="model", refId=ref["id"], name=name, outputName="default."+name,
                        cron=f"{index*15} 0 * * *", timezone="Asia/Shanghai", bizDateOffsetDays=offset,
                        dependencies=deps, scheduleMode="cron", emptyPolicy="block",
                        firstPlannedAt=start.isoformat()))
            tasks.append(prev)
    pub = call("tasks/batch-publish", dict(taskIds=[t["id"] for t in tasks],
               expectedScheduleRevisions={t["id"]:t["scheduleRevision"] for t in tasks}, idempotencyKey="midnight"))
    save("publication.json", pub)
    versions = {}
    for index in range(2):
        set_clock(start+timedelta(minutes=index*15, seconds=5), "Shanghai "+str(index*15))
        for offset, task in zip((-1,0), tasks[index::2]):
            day = (midnight.date()+timedelta(days=offset)).isoformat()
            r = wait_sched_success(task["id"], day, 180)
            q = call("query", {"sql":"select answer from "+task["name"]})
            save(task["name"]+".json", dict(execution=r, result=q))
            assert r["bizDate"] == day and r["releaseId"] == pub["releaseId"]
            assert q["rows"] == [{"answer":42+index}]
            if not index:
                versions[offset] = r
            else:
                up = versions[offset]
                assert r["boundInputs"][up["outputAssetId"]] == up["outputVersionId"]
            print(day, task["name"], r["dagsterRunId"], q["rows"], flush=True)
    ticks = get_sched_ticks("all")
    save("ticks.json",ticks)
    for _ in range(45):
        raw = gql("{runsOrError(limit:30){...on Runs{results{runId status tags{key value}}}}}")
        runs = raw["data"]["runsOrError"]["results"]
        if len(runs)==4 and all(r["status"]=="SUCCESS" for r in runs):
            break
        time.sleep(1)
    save("engine.json",raw)
    ids=[rid for sc in ticks["data"]["schedulesOrError"]["results"] for tick in sc["scheduleState"]["ticks"]
         if tick["status"]=="SUCCESS" for rid in tick["runIds"]]
    assert len(ids)==len(runs)==4 and set(ids)=={r["runId"] for r in runs if r["status"]=="SUCCESS"}
    print("PASS R11")

if __name__=="__main__":
    main()
