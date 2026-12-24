#!/usr/bin/env python3
"""End-to-end DuckLake validation with two abrupt process-exit injections.

Scenario:
  1. Real dlt raw sync from local PostgreSQL fixture -> dbt-duckdb summary ->
     transactional DuckLake publication (raw table + model table + ledger).
  2. Append a row; crash the publisher before DuckLake COMMIT; restart and
     publish from staged input/candidate without re-running dlt or dbt.
  3. Append another row; crash after DuckLake COMMIT before control-plane
     source-position confirmation; restart, reconcile the DuckLake ledger
     without recalculating/publishing again, and confirm the source position.
  4. Retry already-published batches and read historical snapshots by
     snapshot ID.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from common import (
    EXIT_AFTER_COMMIT,
    EXIT_BEFORE_COMMIT,
    ROOT,
    apply_sql_file,
    connect_lake,
    ensure_layout,
    fetch_ledger,
    get_batch,
    get_position,
    latest_snapshot_id,
    open_control,
    pg_connect,
    resolve_workdir,
    snapshot_ids,
    sql_str,
)

JOB_ID = "orders_sync"


def fail(msg: str) -> None:
    raise AssertionError(msg)


def assert_eq(actual, expected, label: str) -> None:
    if actual != expected:
        fail(f"{label}: expected {expected!r}, got {actual!r}")


def wait_for_postgres(timeout: float = 60.0) -> None:
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            con = pg_connect()
            con.close()
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(0.5)
    fail(f"PostgreSQL fixture is not reachable: {last_err}")


def run_pipeline(workdir: Path, args: list[str], *, expect: int = 0) -> subprocess.CompletedProcess:
    cmd = [sys.executable, str(ROOT / "pipeline.py"), "--workdir", str(workdir), *args]
    res = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, timeout=600)
    if res.returncode != expect:
        fail(
            f"pipeline {' '.join(args)} exit {res.returncode}, expected {expect}\n"
            f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
        )
    return res


def control_row(workdir: Path, run_key: str) -> dict:
    lay = ensure_layout(workdir)
    ctl = open_control(lay.control_db)
    try:
        row = get_batch(ctl, JOB_ID, run_key)
        if row is None:
            fail(f"control row missing: {run_key}")
        return dict(row)
    finally:
        ctl.close()


def source_position(workdir: Path) -> dict:
    lay = ensure_layout(workdir)
    ctl = open_control(lay.control_db)
    try:
        row = get_position(ctl, JOB_ID)
        if row is None:
            fail("source position missing")
        return dict(row)
    finally:
        ctl.close()


def ledger_for(workdir: Path, batch_key: str) -> list[dict]:
    lay = ensure_layout(workdir)
    con = connect_lake(lay.lake_catalog, lay.lake_data)
    try:
        return fetch_ledger(con, batch_key=batch_key)
    finally:
        con.close()


def snapshot_view(workdir: Path, snapshot_id: int) -> dict:
    lay = ensure_layout(workdir)
    con = connect_lake(lay.lake_catalog, lay.lake_data)
    try:
        raw_ids = [
            int(r[0])
            for r in con.execute(
                "SELECT cast(order_id as bigint) FROM lake.main.raw_orders "
                f"AT (VERSION => {int(snapshot_id)}) ORDER BY 1"
            ).fetchall()
        ]
        model = [
            (str(r[0]), int(r[1]), int(r[2]))
            for r in con.execute(
                "SELECT cast(store as varchar), cast(gmv as bigint), cast(order_cnt as bigint) "
                f"FROM lake.main.mart_store_sales AT (VERSION => {int(snapshot_id)}) ORDER BY 1"
            ).fetchall()
        ]
        ledger_keys = sorted(
            str(r[0])
            for r in con.execute(
                "SELECT batch_key FROM lake.main.publish_ledger "
                f"AT (VERSION => {int(snapshot_id)})"
            ).fetchall()
        )
        return {"raw_ids": raw_ids, "model": model, "ledger_keys": ledger_keys}
    finally:
        con.close()


def verify_workspace(workdir: Path) -> dict:
    wait_for_postgres()
    workdir.mkdir(parents=True, exist_ok=True)
    if any(workdir.iterdir()):
        fail(f"verification needs an empty workdir: {workdir}")
    lay = ensure_layout(workdir)

    apply_sql_file(ROOT / "fixtures" / "init.sql")
    run_pipeline(workdir, ["init"])
    if not lay.control_db.is_file() or not lay.lake_catalog.is_file():
        fail("init did not create separate control SQLite and DuckLake catalog SQLite")

    # ---- Batch 1: normal staged dlt -> dbt -> DuckLake publish ----
    run_pipeline(workdir, ["stage", "--run-key", "batch-01"])
    run_pipeline(workdir, ["build", "--run-key", "batch-01"])
    run_pipeline(workdir, ["publish", "--run-key", "batch-01"])
    b1 = control_row(workdir, "batch-01")
    assert_eq(b1["status"], "confirmed", "batch-01 status")
    assert_eq(b1["dlt_runs"], 1, "batch-01 dlt_runs")
    assert_eq(b1["dbt_runs"], 1, "batch-01 dbt_runs")
    assert_eq(b1["publish_commits"], 1, "batch-01 publish_commits")
    snap1 = int(b1["ducklake_snapshot_id"])
    assert_eq(len(ledger_for(workdir, b1["batch_key"])), 1, "batch-01 ledger rows")
    pos1 = source_position(workdir)
    assert_eq(pos1["batch_key"], b1["batch_key"], "batch-01 source position batch")
    assert_eq(pos1["confirmed_watermark"], "2026-01-01 09:05:00", "batch-01 watermark")
    v1 = snapshot_view(workdir, snap1)
    assert_eq(v1["raw_ids"], [1, 2, 3], "batch-01 raw snapshot")
    assert_eq(v1["model"], [("A", 150, 2)], "batch-01 model snapshot")
    assert_eq(v1["ledger_keys"], [b1["batch_key"]], "batch-01 ledger snapshot")

    # ---- Batch 2: crash before DuckLake COMMIT ----
    apply_sql_file(ROOT / "fixtures" / "append_row4.sql")
    run_pipeline(workdir, ["stage", "--run-key", "batch-02"])
    run_pipeline(workdir, ["build", "--run-key", "batch-02"])
    b2_pre = control_row(workdir, "batch-02")
    assert_eq(b2_pre["status"], "built", "batch-02 pre-crash status")
    assert_eq(b2_pre["dlt_runs"], 1, "batch-02 pre-crash dlt_runs")
    assert_eq(b2_pre["dbt_runs"], 1, "batch-02 pre-crash dbt_runs")
    res = run_pipeline(
        workdir,
        ["publish", "--run-key", "batch-02", "--crash-point", "before_commit"],
        expect=EXIT_BEFORE_COMMIT,
    )
    if "PIPELINE_RESULT" in res.stdout:
        fail("before_commit crash must not finish the publish command")

    assert_eq(latest_snapshot_id(lay.lake_catalog), snap1, "snapshot after before-commit crash")
    assert_eq(ledger_for(workdir, b2_pre["batch_key"]), [], "batch-02 ledger after before-commit crash")
    b2_after_crash = control_row(workdir, "batch-02")
    assert_eq(b2_after_crash["status"], "built", "batch-02 status after before-commit crash")
    assert_eq(b2_after_crash["ducklake_snapshot_id"], None, "batch-02 snapshot after before-commit crash")
    assert_eq(b2_after_crash["dlt_runs"], 1, "batch-02 dlt_runs after crash")
    assert_eq(b2_after_crash["dbt_runs"], 1, "batch-02 dbt_runs after crash")
    pos = source_position(workdir)
    assert_eq(pos["batch_key"], b1["batch_key"], "source position after before-commit crash")
    v1_after_crash = snapshot_view(workdir, snap1)
    assert_eq(v1_after_crash["raw_ids"], [1, 2, 3], "raw after before-commit crash")
    assert_eq(v1_after_crash["model"], [("A", 150, 2)], "model after before-commit crash")
    for f in json.loads(b2_after_crash["staged_files_json"]):
        if not Path(f["path"]).is_file():
            fail(f"staged input disappeared after before-commit crash: {f['path']}")
    if not Path(b2_after_crash["candidate_parquet"]).is_file():
        fail("dbt candidate disappeared after before-commit crash")

    # Fresh process restart: reuse staged input + candidate, publish once.
    run_pipeline(workdir, ["publish", "--run-key", "batch-02"])
    b2 = control_row(workdir, "batch-02")
    assert_eq(b2["status"], "confirmed", "batch-02 status after restart")
    snap2 = int(b2["ducklake_snapshot_id"])
    if snap2 <= snap1:
        fail(f"batch-02 snapshot {snap2} must be newer than {snap1}")
    assert_eq(b2["dlt_runs"], 1, "batch-02 dlt_runs after restart")
    assert_eq(b2["dbt_runs"], 1, "batch-02 dbt_runs after restart")
    assert_eq(b2["publish_commits"], 1, "batch-02 publish_commits after restart")
    assert_eq(len(ledger_for(workdir, b2["batch_key"])), 1, "batch-02 ledger rows after restart")
    pos2 = source_position(workdir)
    assert_eq(pos2["batch_key"], b2["batch_key"], "batch-02 source position batch")
    assert_eq(pos2["confirmed_watermark"], "2026-01-01 09:05:00", "batch-02 watermark")
    v2 = snapshot_view(workdir, snap2)
    assert_eq(v2["raw_ids"], [0, 1, 2, 3], "batch-02 raw snapshot")
    assert_eq(v2["model"], [("A", 175, 3)], "batch-02 model snapshot")
    assert_eq(v2["ledger_keys"], sorted([b1["batch_key"], b2["batch_key"]]), "batch-02 ledger snapshot")

    # ---- Batch 3: crash after DuckLake COMMIT, before confirming position ----
    apply_sql_file(ROOT / "fixtures" / "append_row5.sql")
    run_pipeline(workdir, ["stage", "--run-key", "batch-03"])
    run_pipeline(workdir, ["build", "--run-key", "batch-03"])
    b3_pre = control_row(workdir, "batch-03")
    assert_eq(b3_pre["status"], "built", "batch-03 pre-crash status")
    run_pipeline(
        workdir,
        ["publish", "--run-key", "batch-03", "--crash-point", "after_commit"],
        expect=EXIT_AFTER_COMMIT,
    )

    snap3 = latest_snapshot_id(lay.lake_catalog)
    if snap3 is None or snap3 <= snap2:
        fail(f"after_commit crash did not leave a new committed snapshot: {snap3} vs {snap2}")
    assert_eq(len(ledger_for(workdir, b3_pre["batch_key"])), 1, "batch-03 ledger after commit crash")
    b3_after_crash = control_row(workdir, "batch-03")
    assert_eq(b3_after_crash["status"], "built", "batch-03 status after commit crash")
    assert_eq(b3_after_crash["ducklake_snapshot_id"], None, "batch-03 snapshot after commit crash")
    assert_eq(b3_after_crash["dlt_runs"], 1, "batch-03 dlt_runs after commit crash")
    assert_eq(b3_after_crash["dbt_runs"], 1, "batch-03 dbt_runs after commit crash")
    pos = source_position(workdir)
    assert_eq(pos["batch_key"], b2["batch_key"], "source position must not advance before confirmation")
    assert_eq(pos["confirmed_watermark"], "2026-01-01 09:05:00", "watermark before confirmation")
    v3_committed = snapshot_view(workdir, snap3)
    assert_eq(v3_committed["raw_ids"], [0, 1, 2, 3, 5], "batch-03 committed raw snapshot")
    assert_eq(v3_committed["model"], [("A", 175, 3), ("B", 10, 1)], "batch-03 committed model snapshot")
    assert_eq(
        v3_committed["ledger_keys"],
        sorted([b1["batch_key"], b2["batch_key"], b3_pre["batch_key"]]),
        "batch-03 committed ledger snapshot",
    )

    blocked = run_pipeline(workdir, ["stage", "--run-key", "batch-04"], expect=1)
    if "待确认批次" not in blocked.stderr:
        fail(f"expected a pending batch error, got {blocked.stderr}")

    # Fresh process restart: reconcile DuckLake ledger, no recompute/republish.
    run_pipeline(workdir, ["publish", "--run-key", "batch-03"])
    b3 = control_row(workdir, "batch-03")
    assert_eq(b3["status"], "confirmed", "batch-03 status after reconcile")
    assert_eq(b3["ducklake_snapshot_id"], snap3, "batch-03 reconciled snapshot")
    assert_eq(b3["dlt_runs"], 1, "batch-03 dlt_runs after reconcile")
    assert_eq(b3["dbt_runs"], 1, "batch-03 dbt_runs after reconcile")
    assert_eq(b3["publish_commits"], 1, "batch-03 publish_commits after reconcile")
    assert_eq(latest_snapshot_id(lay.lake_catalog), snap3, "no duplicate snapshot on reconcile")
    assert_eq(len(ledger_for(workdir, b3["batch_key"])), 1, "batch-03 ledger after reconcile")
    pos3 = source_position(workdir)
    assert_eq(pos3["batch_key"], b3["batch_key"], "batch-03 source position batch")
    assert_eq(pos3["confirmed_watermark"], "2026-01-01 09:06:00", "batch-03 watermark")

    # Published retry: full stage/build/publish must reuse everything and add no snapshot/rows.
    run_pipeline(workdir, ["stage", "--run-key", "batch-03"])
    run_pipeline(workdir, ["build", "--run-key", "batch-03"])
    run_pipeline(workdir, ["publish", "--run-key", "batch-03"])
    b3_retry = control_row(workdir, "batch-03")
    assert_eq(b3_retry["dlt_runs"], 1, "batch-03 dlt_runs after published retry")
    assert_eq(b3_retry["dbt_runs"], 1, "batch-03 dbt_runs after published retry")
    assert_eq(b3_retry["ducklake_snapshot_id"], snap3, "batch-03 snapshot after published retry")
    assert_eq(latest_snapshot_id(lay.lake_catalog), snap3, "published retry must not create a snapshot")
    assert_eq(len(ledger_for(workdir, b3["batch_key"])), 1, "published retry ledger count")

    # Retrying an older confirmed batch must not regress source position or head snapshot.
    run_pipeline(workdir, ["publish", "--run-key", "batch-02"])
    pos_after_old_retry = source_position(workdir)
    assert_eq(pos_after_old_retry["batch_key"], b3["batch_key"], "older retry keeps latest source position")
    assert_eq(latest_snapshot_id(lay.lake_catalog), snap3, "older retry keeps latest snapshot")
    b2_retry = control_row(workdir, "batch-02")
    assert_eq(b2_retry["dlt_runs"], 1, "batch-02 dlt_runs after retry")
    assert_eq(b2_retry["dbt_runs"], 1, "batch-02 dbt_runs after retry")
    assert_eq(b2_retry["ducklake_snapshot_id"], snap2, "batch-02 keeps original snapshot")

    # ---- Read historical versions by DuckLake snapshot ID ----
    catalog_snaps = snapshot_ids(lay.lake_catalog)
    for snap in (snap1, snap2, snap3):
        if snap not in catalog_snaps:
            fail(f"snapshot {snap} missing from DuckLake catalog")
    h1 = snapshot_view(workdir, snap1)
    assert_eq(h1["raw_ids"], [1, 2, 3], "snapshot 1 raw history")
    assert_eq(h1["model"], [("A", 150, 2)], "snapshot 1 model history")
    assert_eq(h1["ledger_keys"], [b1["batch_key"]], "snapshot 1 ledger history")
    h2 = snapshot_view(workdir, snap2)
    assert_eq(h2["raw_ids"], [0, 1, 2, 3], "snapshot 2 raw history")
    assert_eq(h2["model"], [("A", 175, 3)], "snapshot 2 model history")
    assert_eq(h2["ledger_keys"], sorted([b1["batch_key"], b2["batch_key"]]), "snapshot 2 ledger history")
    h3 = snapshot_view(workdir, snap3)
    assert_eq(h3["raw_ids"], [0, 1, 2, 3, 5], "snapshot 3 raw history")
    assert_eq(h3["model"], [("A", 175, 3), ("B", 10, 1)], "snapshot 3 model history")
    assert_eq(
        h3["ledger_keys"],
        sorted([b1["batch_key"], b2["batch_key"], b3["batch_key"]]),
        "snapshot 3 ledger history",
    )

    # Standalone checker is also runnable directly against the same workdir.
    check_res = subprocess.run(
        [sys.executable, str(ROOT / "check.py"), "--workdir", str(workdir)],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        timeout=300,
    )
    if check_res.returncode != 0 or "DUCKLAKE_CHECK_OK" not in check_res.stdout:
        fail(f"check.py failed\nstdout:\n{check_res.stdout}\nstderr:\n{check_res.stderr}")
    print(check_res.stdout.strip())

    return {
        "status": "ok",
        "workdir": str(workdir),
        "job_id": JOB_ID,
        "snapshots": {"batch-01": snap1, "batch-02": snap2, "batch-03": snap3},
        "crash_injections": {
            "before_commit_exit": EXIT_BEFORE_COMMIT,
            "after_commit_exit": EXIT_AFTER_COMMIT,
        },
        "source_position": pos3,
        "ledger_rows": 3,
        "dlt_runs": 3,
        "dbt_runs": 3,
    }


def main() -> int:
    p = argparse.ArgumentParser(description="Verify DuckLake staged publication and crash recovery")
    p.add_argument("--workdir", default=None)
    args = p.parse_args()
    workdir = resolve_workdir(args.workdir)
    try:
        result = verify_workspace(workdir)
    except Exception as exc:  # noqa: BLE001
        print(f"DUCKLAKE_VERIFY_FAILED: {exc}", file=sys.stderr)
        return 1
    print("DUCKLAKE_VERIFY_RESULT " + json.dumps(result, ensure_ascii=False, sort_keys=True))
    print("DUCKLAKE_VERIFY_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
