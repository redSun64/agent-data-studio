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


import threading
def run():
    global base
    wait(ready)
    now=dt.datetime.now(UTC)
    t=model("recovery_probe","select 42 as answer",(now.minute+20)%60)
    rel=api("tasks/batch-publish",dict(taskIds=[t["id"]],expectedScheduleRevisions={t["id"]:t["scheduleRevision"]},idempotencyKey="probe-publish"))
    pk=(now-dt.timedelta(hours=1)).strftime("%Y-%m-%d-%H:00")
    def inner(endpoint,body=None):
        data=None if body is None else json.dumps(body).encode()
        req=Request(base.split("/api/")[0]+"/internal/dagster/test/"+endpoint,data=data,headers={"Content-Type":"application/json","X-ADS-Internal-Token":env["ADS_DAGSTER_INTERNAL_TOKEN"]})
        with urlopen(req,timeout=30) as res:return json.load(res)
    inner("arm-hook",dict(target="launched_unacknowledged",taskId=t["id"],logicalPeriod=pk,releaseAfter=100))
    payload=dict(logicalPeriod=pk,bizDate=pk[:10],mode="default",idempotencyKey="audit-disp")
    def first():
        try:print("first",api(path(t)+"/run",payload))
        except Exception as exc:print("interrupted",str(exc)[:120])
    th=threading.Thread(target=first,daemon=True);th.start()
    h=wait(lambda:next((x for x in (inner("holds").get("holds") or {}).values() if x.get("runId")),None),40)
    print("DISPATCH",h)
    compose("restart","studio")
    base="http://"+compose("port","studio","8080")+"/api/workspaces/default/"
    wait(ready)
    th.join(5)
    api("dagster/reconcile",{})
    def ledger():
        return [(x.get("dagsterRunId"),x["status"],x.get("outputVersionId")) for x in records(t)]
    original=wait(lambda: next((x for x in records(t) if x.get("dagsterRunId")==h["runId"] and x["status"]=="success"),None),120)
    check("dispatch_original_run_success",bool(original and original.get("outputVersionId")),
          dict(runId=h["runId"],outputVersionId=(original or {}).get("outputVersionId")))
    before=ledger()
    print("ledger before",before)
    replies=[]
    for i in range(2):
        code,obj=call(path(t)+"/run",payload,allowed=(200,201,409,422,500,503))
        replies.append((code,obj))
        print("same key replay",code,obj)
        api("dagster/reconcile",{})
    check("dispatch_same_key_reuses_original_run",
          all(c in (200,201) and o.get("dagsterRunId")==h["runId"] for c,o in replies),
          [(c,o.get("dagsterRunId"),o.get("error")) for c,o in replies])
    after=ledger()
    check("dispatch_no_duplicate_run_or_ledger",
          len(after)==1 and len({x[0] for x in after})==1 and after==before and
          len([x for x in after if x[1]=="success"])==1,
          dict(before=before,after=after))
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
        cfg.write_text(raw.replace("      ADS_ADDR:",'      ADS_ENABLE_TEST_FAULTS: "1"\n      ADS_ADDR:',1), encoding="utf-8")
        cmd = ["docker", "compose", "--project-directory", str(root), "-p", name, "-f", str(cfg)]
        print("ISOLATED PROJECT", name, flush=True)
        try:
            compose("up", "--no-build", "--pull", "never", "-d")
            base = "http://" + compose("port", "studio", "8080") + "/api/workspaces/default/"
            sys.exit(run())
        finally:
            compose("down", "-v", "--timeout", "5")
