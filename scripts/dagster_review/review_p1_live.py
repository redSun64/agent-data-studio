"""Run from the repository root on an isolated local Docker host. Python 3.10+."""
import concurrent.futures as cf
import datetime as dt
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

name = "adsreview" + secrets.token_hex(5)
dbpass = secrets.token_hex(16)
env = dict(os.environ, ADS_DAGSTER_INTERNAL_TOKEN=secrets.token_hex(24))
root = Path.cwd()
failures = set()
UTC = dt.timezone.utc


def check(key, ok, details):
    print("PASS" if ok else "FAIL", key, details, flush=True)
    if not ok:
        failures.add(key)


def compose(*args, timeout=120):
    return subprocess.check_output(cmd + list(args), env=env, text=True, timeout=timeout).strip()


def sql_pg(query):
    return compose("exec", "-T", "review-pg", "psql", "-v", "ON_ERROR_STOP=1",
                   "-U", "postgres", "-d", "orders_src", "-c", query)


def call(path, payload=None, method=None, allowed=(200, 201)):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(base + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=120) as res:
            code, raw = res.status, res.read()
    except HTTPError as e:
        code, raw = e.code, e.read()
    if code not in allowed:
        raise RuntimeError(f"{path}: {code} {raw.decode(errors='replace')[:300].replace(dbpass, '***')}")
    return code, json.loads(raw or b'{}')


def api(path, payload=None):
    return call(path, payload)[1]


def wait(fn, seconds=150):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = fn()
        if result:
            return result
        time.sleep(1)
    raise TimeoutError(fn.__name__)


def ready():
    try:
        return api("dagster/status").get("healthy")
    except (OSError, RuntimeError):
        return False


def task(label, ref, minute, up=None, kind="model"):
    deps = [] if not up else [dict(upstreamTaskId=up["id"], upstreamOutputName=up["outputName"],
                                  depType="same_cycle", source="manual")]
    return api("tasks", dict(kind=kind, refId=ref, name="task_" + label, outputName="default." + label,
                            scheduleMode="cron", cron=f"{minute} * * * *", timezone="UTC",
                            bizDateOffsetDays=0, maxRetries=0, emptyPolicy="block", dependencies=deps))


def model(label, sql, minute, up=None):
    ref = api("models", dict(name=label, materialization="table", sql=sql))["id"]
    return task(label, ref, minute, up)


def path(t):
    return "tasks/" + t["id"]


def current(t):
    return api(path(t))["task"]


def patch(t, minute):
    return call(path(t), dict(cron=f"{minute} * * * *",
                             expectedScheduleRevision=t["scheduleRevision"]), "PATCH")[1]


def submit(t, period, key):
    return api(path(t) + "/run", dict(logicalPeriod=period, bizDate=period[:10],
                                      idempotencyKey=key))["dagsterRunId"]


def records(t):
    return api("dagster/executions?taskId=" + t["id"])["executions"] or []


def done(t, rid):
    def poll():
        for x in records(t):
            if x.get("dagsterRunId") == rid and x["status"] in ("success", "failed"):
                if x["status"] != "success":
                    raise RuntimeError(str(x.get("error"))[:300])
                print(t["name"], rid, x.get("outputVersionId"), x.get("boundInputs"), flush=True)
                return x
    return wait(poll)


def report(pin=None):
    body = {"sql": "select order_cnt,total_amount from review_c"}
    if pin:
        body["assetVersions"] = {pin["outputAssetId"]: pin["outputVersionId"]}
    r = api("query", body)["rows"][0]
    return list(map(int, [r["order_cnt"], r["total_amount"]] if isinstance(r, dict) else r))


def run():
    wait(ready)
    sql_pg("""create table orders(id int primary key, amount int, status text, updated_at timestamptz);
    insert into orders values(1,100,'paid','2026-01-01 03:00+00'),(2,200,'paid','2026-01-01 03:00+00'),
    (3,999,'unpaid','2026-01-01 03:00+00');""")
    db = api("connections", dict(name="review", kind="postgres", purpose="sync", host="review-pg",
                                port=5432, database="orders_src", username="postgres", password=dbpass,
                                allowSync=True, allowDirectQuery=False))
    job = api("sync-jobs", dict(name="review_sync", connectionId=db["id"], sourceSchema="public",
              sourceTable="orders", targetTable="review_a", mode="incremental", primaryKey="id",
              cursorField="updated_at", storageMode="local", filterRule=dict(version=1, mode="builder",
              tree=dict(type="group", op="AND", children=[dict(type="cond", op="=", column="status",
              value="paid", valueRaw="paid")]))))

    sql_pg("insert into orders values(4,400,'paid','2026-01-01 04:00+00'),(5,500,'paid','2026-01-01 04:00+00')")
    now = lambda: dt.datetime.now(UTC)
    due = (now() + dt.timedelta(seconds=145)).replace(second=0,microsecond=0)
    pk = due.strftime("%Y-%m-%d-%H:00")
    a = task("review_a",job["id"],due.minute,kind="sync")
    b = model("review_b","select * from {{ source('main','review_a') }}",due.minute,a)
    c = model("review_c","select count(*) order_cnt,sum(amount) total_amount from {{ ref('review_b') }}",due.minute,b)
    paused = model("review_paused","select * from {{ ref('review_b') }}",due.minute,b)
    tasks = [a,b,c,paused]
    rel = api("tasks/batch-publish",dict(taskIds=[t["id"] for t in tasks],
         expectedScheduleRevisions={t["id"]:t["scheduleRevision"] for t in tasks},idempotencyKey="pub"))
    print("release",rel["releaseId"],"due",due,"partition",pk,"tasks",[t["id"] for t in tasks],flush=True)
    api(path(paused)+"/pause",{"expectedScheduleRevision":current(paused)["scheduleRevision"]})
    def rows(t,kind):
        return [x for x in records(t) if x["taskId"]==t["id"] and x["logicalPeriod"]==pk and x["triggerKind"]==kind]
    def chain(kind):
        items=[rows(t,kind) for t in (a,b,c)]
        if any(x.get("status")=="failed" for group in items for x in group):
            raise RuntimeError("failed "+str([(x["execKey"],x.get("error","")[:160]) for group in items for x in group]))
        if not all(any(x["status"]=="success" for x in group) for group in items):
            return None
        return [next(x for x in group if x["status"]=="success") for group in items]
    def bound(xs):
        return all(x["outputVersionId"] and y["boundInputs"].get(x["outputAssetId"])==x["outputVersionId"] for x,y in zip(xs,xs[1:]))
    def trace(xs):
        return [{k:x.get(k) for k in ("taskId","logicalPeriod","triggerKind","dagsterRunId","outputAssetId","outputVersionId","boundInputs")} for x in xs]
    resp=api("tasks/batch-run",dict(taskIds=[a["id"],b["id"],c["id"]],mode="with_upstream",
             logicalPeriod=pk,bizDate=pk[:10],idempotencyKey="manual-abc"))
    manual=wait(lambda:chain("manual"))
    before=report()
    check("R01",before==[4,1200] and bound(manual) and all(len(rows(t,"manual"))==1 for t in (a,b,c))
          and all(x["dagsterRunId"] in resp["runIds"] for x in manual),(before,trace(manual)))
    plans=api("dagster/plan?lookbackHours=24&lookaheadHours=24")["plans"]
    slots=[x for x in plans if x["logicalPeriod"]==pk and x["taskId"]==c["id"]]
    check("R02",any(x["status"]=="waiting_time" and x.get("triggerKind")!="manual" for x in slots),slots)
    # Pin the manual snapshot before the scheduler reads the next source row.
    tool = api("tools", dict(name="review_pinned", description="fixed report", sourceMode="warehouse",
                             kind="sql", content="select order_cnt,total_amount from review_c", params=[]))
    api("endpoints", dict(slug="fixed", name="Fixed", authMode="none", toolIds=[tool["id"]]))
    api("releases", dict(summary="Pin 4/1200 before the automatic chain"))
    sql_pg("insert into orders values(6,600,'paid','2026-01-01 05:00+00')")
    if now()>=due:
        raise RuntimeError("BLOCKED: fixture missed firing window, increase lead time and rerun")
    print("inserted before tick",now(),flush=True)
    auto=wait(lambda:chain("schedule"),330)
    after=report()
    check("R03",after==[5,1800] and bound(auto) and report(manual[2])==[4,1200]
          and all(x["outputVersionId"]!=y["outputVersionId"] for x,y in zip(auto,manual)),(after,trace(auto)))
    time.sleep(22)
    check("R04",not current(paused)["enabled"] and not rows(paused,"schedule")
          and all(len(rows(t,"schedule"))==1 for t in (a,b,c)),
          {t["name"]:trace(rows(t,"schedule")) for t in tasks})
    request = Request(base.split("/api/")[0]+"/mcp/default/fixed", data=json.dumps({
        "jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"review_pinned","arguments":{}}
    }).encode(), headers={"Content-Type":"application/json","Accept":"application/json, text/event-stream"})
    with urlopen(request, timeout=30) as response:
        result = json.load(response)["result"]["structuredContent"]
    check("08-fixed-MCP",result["rows"]==[dict(order_cnt=4,total_amount=1200)] and report()==[5,1800], result)
    # The new source row ties the high watermark. The other equal-time row is filtered out.
    sql_pg("insert into orders values(7,700,'paid','2026-01-01 05:00+00'),(8,888,'unpaid','2026-01-01 05:00+00')")
    ab=api("tasks/batch-run",dict(taskIds=[a["id"],b["id"]],mode="with_upstream",
             logicalPeriod=pk,bizDate=pk[:10],idempotencyKey="manual-ab"))
    def ab_pair():
        grouped=[[x for x in rows(t,"manual") if x["dagsterRunId"] in ab["runIds"]] for t in (a,b)]
        if all(len(g)==1 and g[0]["status"]=="success" for g in grouped):
            return [g[0] for g in grouped]
    pair=wait(ab_pair)
    check("07-AB",bound(pair) and all(len(rows(t,"manual"))==2 for t in (a,b)),trace(pair))
    query={"sql":"select count(*) n,count(distinct id) d,sum(amount) s from review_a"}
    actual=api("query",query)["rows"]
    check("08-tied-cursor",actual==[dict(n=6,d=6,s=2500)],actual)
    # A cursor >= watermark re-reads the tied rows. Keep this replay
    # and verify no duplication before exercising a genuine zero-row batch.
    replay=done(a,submit(a,pk,"cursor-replay"))
    check("08-replay",api("query",query)["rows"]==actual,trace([replay]))
    def state():
        sync=next(j for j in api("sync-jobs")["syncJobs"] if j["id"]==job["id"])
        asset=api("assets/"+pair[0]["outputAssetId"])
        return sync["confirmedWatermark"],asset["currentVersionId"]
    prior=state()
    sql_pg("update orders set status='unpaid' where updated_at >= '2026-01-01 05:00+00'")
    empty=done(a,submit(a,pk,"empty"))
    check("08-empty",empty.get("noNewVersion") and not empty.get("outputVersionId") and state()==prior and api("query",query)["rows"]==actual,(prior,state(),trace([empty])))
    print("FAILED:",sorted(failures))
    return int(bool(failures))


if __name__ == "__main__":
    if not (root / "docker-compose.yml").is_file() or not (root / "dagster/factory.py").exists():
        sys.exit("Run in the Agent Data Studio repository root")
    with tempfile.TemporaryDirectory() as tmp:
        raw = (root / "docker-compose.yml").read_text(encoding="utf-8-sig")
        old = '${ADS_PORT:-8080}:8080'
        if raw.count(old) != 1 or 'ads_net:' not in raw:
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
        cfg.write_text(raw, encoding="utf-8")
        cmd = ["docker", "compose", "--project-directory", str(root), "-p", name, "-f", str(cfg)]
        print("ISOLATED PROJECT", name, flush=True)
        try:
            compose("up", "--no-build", "--pull", "never", "-d")
            base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
            if "--retry-hours" in sys.argv:
                import period_validation
                sys.exit(period_validation.retry_hours(sys.modules[__name__]))
            if "--validation" in sys.argv:
                import period_validation
                sys.exit(period_validation.run(sys.modules[__name__]))
            sys.exit(run())
        finally:
            compose("down", "-v", "--timeout", "5")
