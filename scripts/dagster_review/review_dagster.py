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
    # Avoid unrelated real ticks during the negative tests.
    now = dt.datetime.now(UTC)
    start = next(i for i in (0, 15, 30, 45) if (i - now.minute) % 60 >= 15)
    a = task("review_a", job["id"], start, kind="sync")
    src = "{{ source('main', 'review_a') }}"
    b = model("review_b", "select * from " + src, start + 4, a)
    c = model("review_c", "select count(*) as order_cnt,sum(amount) as total_amount from " + src, start + 8, a)
    due = (now + dt.timedelta(seconds=99)).replace(second=0, microsecond=0)
    clock = model("review_clock", "select 42 as answer", due.minute)
    tasks = [a, b, c, clock]
    rel = api("tasks/batch-publish", dict(taskIds=[t["id"] for t in tasks],
              expectedScheduleRevisions={t["id"]: t["scheduleRevision"] for t in tasks},
              idempotencyKey="review-publish"))
    print("RELEASE", rel["releaseId"], rel.get("dagsterLoadedReleaseId"), "DUE", due.isoformat(), flush=True)
    api(path(c) + "/pause", {"expectedScheduleRevision": current(c)["scheduleRevision"]})
    p1, p2 = [(now - dt.timedelta(hours=h)).strftime("%Y-%m-%d-%H:00") for h in (5, 4)]
    a1 = done(a, submit(a, p1, "one"))
    sql_pg("insert into orders values(4,400,'paid','2026-01-01 04:00+00'),(5,500,'paid','2026-01-01 04:00+00')")
    a2 = done(a, submit(a, p2, "two"))
    print("manual A outputs", a1["rowCount"], a2["rowCount"], flush=True)
    if a1["rowCount"] != 2 or a2["rowCount"] != 4:
        raise RuntimeError("Unexpected filtered source cardinality")
    # Give the sensor multiple ticks before checking the negative cases.
    time.sleep(22)
    for key, t in [("D2", c), ("D3", b)]:
        auto = [x["dagsterRunId"] for x in records(t) if x.get("triggerKind") == "schedule"
                and x["logicalPeriod"] in (p1, p2)]
        check(key, not auto and (key != "D2" or not current(c)["enabled"]),
              dict(enabled=current(t)["enabled"], unexpectedRuns=auto))
    while dt.datetime.now(UTC) < due + dt.timedelta(seconds=40):
        if any(x.get("triggerKind") == "schedule" and x["status"] == "success" for x in records(clock)):
            break
        time.sleep(2)
    ticks = [x["dagsterRunId"] for x in records(clock) if x.get("triggerKind") == "schedule"
             and x["status"] == "success" and x["logicalPeriod"] == due.strftime("%Y-%m-%d-%H:00")]
    check("D6", len(ticks) == 1, ticks)
    # Historical runs must read the old input but not demote the current report.
    latest = done(c, submit(c, p2, "report2"))
    before = report()
    old = done(c, submit(c, p1, "report1"))
    old_rows, after = report(old), report()
    active = api("assets/" + latest["outputAssetId"])["currentVersionId"]
    check("D1", before == after == [4, 1200] and old_rows == [2, 300] and
          active == latest["outputVersionId"] and a1["outputVersionId"] in old["boundInputs"].values(),
          dict(before=before, historical=old_rows, after=after, current=active))
    with cf.ThreadPoolExecutor(2) as pool:
        run_ids = list(pool.map(lambda _: submit(clock, p1, "parallel"), range(2)))
    check("D7", len(set(run_ids)) == 1, run_ids)
    x = patch(current(clock), 35)
    with cf.ThreadPoolExecutor(1) as pool:
        f = pool.submit(call, path(clock) + "/publish",
                        dict(expectedScheduleRevision=x["scheduleRevision"], idempotencyKey="race"),
                        None, (200, 409))
        raced = False
        while not f.done():
            if api("dagster/status")["state"].get("pendingCandidateId"):
                y = patch(x, 42)
                raced = y.get("draftDef", {}).get("cron") == "42 * * * *"
                break
            time.sleep(.05)
        code = f.result()[0]
    result = current(clock)
    saved = (result.get("draftDef") or {}).get("cron")
    check("D4", raced and saved == "42 * * * *",
          dict(overlap=raced, published=code, live=result.get("cron"), draft=saved))
    x = patch(current(a), start + 10)
    code, obj = call(path(a) + "/publish", dict(expectedScheduleRevision=x["scheduleRevision"],
                     idempotencyKey="order"), allowed=(200, 409, 422))
    check("D5", code in (409, 422) and current(a)["cron"] == a["cron"],
          dict(http=code, reason=obj.get("error"), upstream=start+10, downstream=start+4))
    result = compose("exec", "-T", "dagster-code", "python", "-c",
        """from factory import logical_period_for_firing,make_partitions_def
from datetime import datetime,timezone
t=dict(frequency='daily',timezone='UTC',bizDateOffsetDays=0)
pk,_=logical_period_for_firing(t, datetime.now(timezone.utc))
print(pk,make_partitions_def('daily','UTC').has_partition_key(pk))""")
    check("D8", result.endswith(" True"), result)
    print("FAILED:", sorted(failures), flush=True)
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
