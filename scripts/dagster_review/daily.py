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

    due=(dt.datetime.now(UTC)+dt.timedelta(seconds=105)).replace(second=0,microsecond=0)
    ts=[]
    for off in (-1,0):
        up=None
        for node in ('a','b'):
            label='daily_'+node+str(-off)
            sql="select 42 as answer" if not up else "select * from {{ ref('daily_a"+str(-off)+"') }}"
            ref=api("models",dict(name=label,materialization="table",sql=sql))["id"]
            deps=[] if not up else [dict(upstreamTaskId=up["id"],upstreamOutputName=up["outputName"],depType="same_cycle",source="manual")]
            up=api('tasks',dict(kind='model',refId=ref,name='task_'+label,outputName='default.'+label,scheduleMode='cron',cron=f'{due.minute} {due.hour} * * *',timezone='UTC',bizDateOffsetDays=off,maxRetries=0,emptyPolicy='block',dependencies=deps))
            ts.append(up)
    print('due',due)
    print(api('tasks/batch-publish',dict(taskIds=[t["id"] for t in ts],expectedScheduleRevisions={t["id"]: t["scheduleRevision"] for t in ts},idempotencyKey='daily'))['releaseId'])
    for n,t in enumerate(ts):
        def poll():
            return next((r for r in records(t) if r["triggerKind"]=="schedule" and r["status"] in ("failed","success")),None)
        x=wait(poll,190)
        print(t['name'],x['status'],x['logicalPeriod'],x['dagsterRunId'],x['outputVersionId'],x.get('boundInputs'))
        assert x['logicalPeriod']==(due+dt.timedelta(days=n//2-1)).date().isoformat() and x['status']=='success'
        if n%2: assert x['boundInputs'][prev['outputAssetId']]==prev['outputVersionId']
        prev=x
    print("PASS daily T-1 and T+0 UTC automatic with downstream")
    return 0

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
