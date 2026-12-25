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
    now=dt.datetime.now(UTC)
    today=now.date().isoformat()
    h1=f"{today}-08:00"; h2=f"{today}-09:00"
    sql_pg(f"""drop table if exists hour_orders;
      create table hour_orders(id int primary key, amount int, updated_at timestamptz);
      insert into hour_orders values
        (1,100,'{today} 08:10:00+00'),(2,200,'{today} 08:20:00+00'),
        (3,700,'{today} 09:10:00+00');""")
    db=api("connections",dict(name="trial_hour",kind="postgres",purpose="sync",host="review-pg",
        port=5432,database="orders_src",username="postgres",password=dbpass,
        allowSync=True,allowDirectQuery=False))
    var=lambda name: dict(type="cond",op=">=",column="updated_at",value="${"+name+"}",
        valueRaw="${"+name+"}",isVar=True,varName=name)
    def less(name): return dict(type="cond",op="<",column="updated_at",value="${"+name+"}",
        valueRaw="${"+name+"}",isVar=True,varName=name)
    job=api("sync-jobs",dict(name="trial_hour_sync",connectionId=db["id"],sourceSchema="public",
        sourceTable="hour_orders",targetTable="hour_probe",mode="full",primaryKey="id",
        cursorField="updated_at",storageMode="local",filterRule=dict(version=1,mode="builder",
        tree=dict(type="group",op="AND",children=[var("period_start"),less("period_end")]))))
    mdl=api("models",dict(name="trial_hour_model",materialization="table",
        sql="select id, amount from {{ source('main', 'hour_probe') }}"))
    a=task("trial_hour_sync",job["id"],0,kind="sync")
    b=task("trial_hour_model",mdl["id"],0,up=a)
    rel=api("tasks/batch-publish",dict(taskIds=[a["id"],b["id"]],
        expectedScheduleRevisions={a["id"]:a["scheduleRevision"],b["id"]:b["scheduleRevision"]},
        idempotencyKey="trial-hour-publish"))
    print("RELEASE",rel["releaseId"],flush=True)
    def snap():
        assets=[(x["id"],x.get("currentVersionId",""),x.get("rowCount",0),x.get("currentLogicalPeriod",""))
                for x in api("assets")["assets"]]
        j=api("sync-jobs/"+job["id"])
        return assets,(j.get("confirmedWatermark") or "",j.get("confirmedBatchId") or "",j.get("currentAssetId") or "")
    before=snap()
    def trial(period):
        c,r=call("tasks/trial",dict(taskIds=[b["id"]],bizDate=today,logicalPeriod=period,
            mode="with_upstream"),allowed=(200,201,400,422,500))
        print("trial",period,c,r.get("error"),r.get("status"),r.get("logicalPeriod"),flush=True)
        return c,r
    c1,r1=trial(h1); c2,r2=trial(h2)
    def by_task(r,tid):
        return next((x for x in (r.get("items") or []) if x.get("taskId")==tid),{})
    s1,m1=by_task(r1,a["id"]),by_task(r1,b["id"])
    s2,m2=by_task(r2,a["id"]),by_task(r2,b["id"])
    check("trial_both_http_200",c1==c2==200,(c1,c2))
    check("trial_both_use_requested_period",
          r1.get("logicalPeriod")==h1 and r2.get("logicalPeriod")==h2 and
          s1.get("logicalPeriod")==h1 and s2.get("logicalPeriod")==h2,
          (r1.get("logicalPeriod"),r2.get("logicalPeriod"),s1.get("logicalPeriod"),s2.get("logicalPeriod")))
    check("trial_actual_hour_windows_differ",
          r1.get("status")=="success" and r2.get("status")=="success" and
          s1.get("rowCount")==2 and s2.get("rowCount")==1 and
          m1.get("rowCount")==2 and m2.get("rowCount")==1,
          dict(h1_sync=s1.get("rowCount"),h1_model=m1.get("rowCount"),
               h2_sync=s2.get("rowCount"),h2_model=m2.get("rowCount"),errors=(r1.get("error"),r2.get("error"))))
    check("trial_versions_are_isolated_and_distinct",
          s1.get("outputVersionId") and s2.get("outputVersionId") and
          s1.get("outputVersionId")!=s2.get("outputVersionId") and
          m1.get("outputVersionId")!=m2.get("outputVersionId"),
          dict(h1=(s1.get("outputVersionId"),m1.get("outputVersionId")),
               h2=(s2.get("outputVersionId"),m2.get("outputVersionId"))))
    check("trial_does_not_pollute_formal_assets_or_watermark",before==snap(),
          dict(before=before,after=snap()))
    print("FAILED:",sorted(failures),flush=True)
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
            sys.exit(run())
        finally:
            compose("down", "-v", "--timeout", "5")
