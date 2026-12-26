"""Live period/selection validation, in review_p1_live's empty Compose fixture."""
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode


def run(h):
    h.wait(h.ready)
    tasks = []
    for name, cron, offset in [("hour_a","15 * * * *",0),("hour_b","55 * * * *",0),("daily_a","0 1 * * *",-1)]:
        deps = []
        sql = "select 42 as answer"
        if name == "hour_b":
            sql = "select answer+1 as answer from {{ ref('hour_a') }}"
            deps = [dict(upstreamTaskId=tasks[0]["id"],upstreamOutputName=tasks[0]["outputName"],depType="same_cycle")]
        ref = h.api("models",dict(name=name, materialization="table", sql=sql))
        tasks.append(h.api("tasks",dict(name=name, refId=ref["id"],kind="model",outputName="default."+name,
            scheduleMode="cron",cron=cron,timezone="Asia/Shanghai",bizDateOffsetDays=offset,dependencies=deps)))
    ids = [t["id"] for t in tasks]
    h.api("tasks/batch-publish",dict(taskIds=ids,expectedScheduleRevisions={t["id"]:t["scheduleRevision"] for t in tasks},idempotencyKey="period"))
    for t in tasks:
        h.api(h.path(t)+"/pause",dict(expectedScheduleRevision=h.current(t)["scheduleRevision"]))
    day = datetime.now(timezone(timedelta(hours=8))).date()
    today, yesterday = str(day), str(day-timedelta(days=1))
    def preview(payload, allowed):
        return h.call("tasks/run-preview?"+urlencode(dict(payload,taskIds=",".join(payload["taskIds"]))),allowed=allowed)
    for i,(selected,date,pk) in enumerate([
        (ids[:1],today,today+"-08:37"),(ids[:1],yesterday,today+"-08:00"),
        (ids[:1],yesterday,today+"-08:37"),(ids,"",""),(ids[::-1],"",""),
        (ids,today,today+"-08:00")]):
        payload=dict(taskIds=selected,bizDate=date,logicalPeriod=pk,mode="with_upstream")
        code,err=preview(payload,(400,422))
        for _ in range(2):
            rc,reason=h.call("tasks/batch-run",dict(payload,idempotencyKey="invalid"+str(i)),allowed=(400,422))
            assert code==rc, (err,reason)
        print("rejected",i,err,flush=True)
    assert not any(h.records(t) for t in tasks)
    for hour in ("08","00"):
        pk=today+"-"+hour+":00"
        body=dict(taskIds=ids[:2],bizDate=today,logicalPeriod=pk,mode="with_upstream")
        _,p=preview(body,(200,))
        print("preview",p,flush=True)
        assert p["items"][1]["plannedAtLocal"]==today+" "+hour+":55"
        resp=h.api("tasks/batch-run",dict(body,idempotencyKey="hour"+hour))
        a,b=[h.done(t,resp["dagsterRunId"]) for t in tasks[:2]]
        assert a["logicalPeriod"]==b["logicalPeriod"]==pk and b["boundInputs"][a["outputAssetId"]]==a["outputVersionId"]
        assert h.api("query",dict(sql="select answer from hour_b"))["rows"]==[{"answer":43}]
    print("PASS N03 N06 period and launch checks")
    return 0
