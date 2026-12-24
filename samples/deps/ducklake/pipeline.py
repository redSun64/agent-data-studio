#!/usr/bin/env python3
"""Staged dlt -> dbt -> transactional DuckLake publication pipeline.

Subcommands are separate processes so crash injections can abruptly exit a
publishing process and let the verifier start a clean one.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from common import (
    DUCKLAKE_CATALOG,
    EXIT_AFTER_COMMIT,
    EXIT_BEFORE_COMMIT,
    ROOT,
    compute_batch_key,
    compute_definition_hash,
    connect_lake,
    ensure_lake_tables,
    ensure_layout,
    fetch_ledger,
    get_batch,
    get_position,
    latest_snapshot_id,
    now_iso,
    open_control,
    query_dicts,
    record_event,
    resolve_workdir,
    sha256_file,
    sql_str,
)


def emit_result(payload: dict) -> None:
    print("PIPELINE_RESULT " + json.dumps(payload, ensure_ascii=False, sort_keys=True))


def parse_common(args: argparse.Namespace) -> tuple:
    workdir = resolve_workdir(args.workdir)
    lay = ensure_layout(workdir)
    return lay, args.job_id or "orders_sync", args.run_key


def cmd_init(args: argparse.Namespace) -> int:
    workdir = resolve_workdir(args.workdir)
    lay = ensure_layout(workdir)
    ctl = open_control(lay.control_db)
    ctl.close()
    con = connect_lake(lay.lake_catalog, lay.lake_data)
    try:
        ensure_lake_tables(con)
        snapshot = latest_snapshot_id(lay.lake_catalog)
    finally:
        con.close()
    emit_result(
        {
            "action": "init",
            "workdir": str(lay.workdir),
            "control_db": str(lay.control_db),
            "ducklake_catalog": str(lay.lake_catalog),
            "ducklake_data": str(lay.lake_data),
            "snapshot_id": snapshot,
        }
    )
    return 0


def staged_files_from_row(row) -> list[dict]:
    return json.loads(row["staged_files_json"] or "[]")


def staged_files_exist(files: list[dict]) -> bool:
    if not files:
        return False
    for item in files:
        p = Path(item["path"])
        if not p.is_file():
            return False
        if not item.get("sha256"):
            continue
        if sha256_file(p) != item["sha256"]:
            return False
    return True


def cmd_stage(args: argparse.Namespace) -> int:
    lay, job_id, run_key = parse_common(args)
    ctl = open_control(lay.control_db)
    row = get_batch(ctl, job_id, run_key)
    if row is not None:
        if row["status"] == "confirmed":
            record_event(ctl, "stage_reuse_confirmed", job_id=job_id, run_key=run_key, batch_key=row["batch_key"] or "")
            emit_result({"action": "stage", "reused": True, "reason": "confirmed", "batch_key": row["batch_key"]})
            return 0
        files = staged_files_from_row(row)
        if row["status"] in ("staged", "built") and staged_files_exist(files):
            record_event(ctl, "stage_reuse", job_id=job_id, run_key=run_key, batch_key=row["batch_key"] or "")
            emit_result(
                {
                    "action": "stage",
                    "reused": True,
                    "reason": "staged",
                    "batch_key": row["batch_key"],
                    "raw_row_count": row["raw_row_count"],
                }
            )
            return 0
        if row["status"] in ("staged", "built") and not staged_files_exist(files):
            raise RuntimeError(f"checkpoint 标记 {row['status']} 但暂存输入缺失或被修改: {run_key}")

    pending = ctl.execute(
        "SELECT job_id, run_key FROM sync_batches WHERE status IN ('staged', 'built') LIMIT 1"
    ).fetchone()
    if pending is not None:
        raise RuntimeError(f"待确认批次 {pending['job_id']}/{pending['run_key']}，请先恢复该批次")

    definition_hash = compute_definition_hash(ROOT / "dbt")
    pos = get_position(ctl, job_id)
    wm_start = (pos["confirmed_watermark"] if pos and pos["confirmed_watermark"] else "1970-01-01 00:00:00")

    batch_dir = lay.batches_dir / job_id / run_key
    staging_dir = batch_dir / "staging"
    pipelines_dir = batch_dir / "pipelines"
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    if pipelines_dir.exists():
        shutil.rmtree(pipelines_dir)
    staging_dir.mkdir(parents=True, exist_ok=True)
    pipelines_dir.mkdir(parents=True, exist_ok=True)
    batch_dir.mkdir(parents=True, exist_ok=True)

    pipeline_name = "ads_ducklake_" + "".join(c if c.isalnum() or c in "_-" else "_" for c in run_key)
    cfg = {
        "host": os.environ.get("PGHOST", "postgres"),
        "port": os.environ.get("PGPORT", "5432"),
        "database": os.environ.get("PGDATABASE", "ads_ducklake"),
        "user": os.environ.get("PGUSER", "ads"),
        "source_schema": "public",
        "source_table": "orders",
        "primary_key": "order_id",
        "resource_name": "orders",
        "pipeline_name": pipeline_name,
        "pipelines_dir": str(pipelines_dir),
        "bucket_url": staging_dir.as_uri(),
        "dataset_name": "data",
    }
    cfg_path = batch_dir / "dlt_config.json"
    cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")

    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    res = subprocess.run(
        [sys.executable, str(ROOT / "dlt_sync.py"), str(cfg_path)],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    log_text = (res.stdout or "") + "\n" + (res.stderr or "")
    (batch_dir / "dlt.log").write_text(log_text, encoding="utf-8")
    if res.returncode != 0:
        raise RuntimeError(f"dlt 同步失败（退出码 {res.returncode}）: {log_text[-1500:]}")

    dlt_result = None
    for line in (res.stdout or "").splitlines():
        idx = line.find("ADS_DLT_RESULT ")
        if idx >= 0:
            dlt_result = json.loads(line[idx + len("ADS_DLT_RESULT ") :].strip())
            break
    if dlt_result is None:
        raise RuntimeError("dlt 未输出 ADS_DLT_RESULT 摘要")

    files = sorted(p for p in staging_dir.rglob("*.parquet") if p.is_file())
    if not files:
        raise RuntimeError("dlt 未在独立暂存目录生成 Parquet 文件")

    import duckdb

    con = duckdb.connect()
    try:
        file_list = ", ".join(sql_str(str(p)) for p in files)
        stats = con.execute(
            "SELECT count(*), cast(max(cast(updated_at as timestamp)) as varchar) "
            f"FROM read_parquet([{file_list}], union_by_name=true)"
        ).fetchone()
        raw_row_count = int(stats[0])
        wm_end = stats[1] or ""
    finally:
        con.close()

    file_entries = []
    for p in files:
        file_entries.append(
            {
                "path": str(p.resolve()),
                "relative_path": p.relative_to(staging_dir).as_posix(),
                "size_bytes": p.stat().st_size,
                "sha256": sha256_file(p),
            }
        )
    batch_key = compute_batch_key(job_id, run_key, wm_start, wm_end, definition_hash)
    created_at = row["created_at"] if row is not None else now_iso()
    manifest = {
        "job_id": job_id,
        "run_key": run_key,
        "batch_key": batch_key,
        "source_table": "public.orders",
        "watermark_start": wm_start,
        "watermark_end": wm_end,
        "definition_hash": definition_hash,
        "row_count": raw_row_count,
        "files": file_entries,
        "dlt_load_ids": [p.get("load_id", "") for p in dlt_result.get("load_packages", [])],
        "dlt_state_path": dlt_result.get("state_path", ""),
        "dlt_state_files": dlt_result.get("state_files", []),
        "dlt_rows_yielded": dlt_result.get("rows_yielded", 0),
        "created_at": now_iso(),
    }
    manifest_path = staging_dir / "staging-manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    now = now_iso()
    dlt_runs = (int(row["dlt_runs"]) if row is not None else 0) + 1
    dbt_runs = int(row["dbt_runs"]) if row is not None else 0
    publish_commits = int(row["publish_commits"]) if row is not None else 0
    ctl.execute(
        """
        INSERT INTO sync_batches(
          job_id, run_key, batch_key, status, source_watermark_start, source_watermark_end,
          definition_hash, staging_dir, staged_files_json, manifest_json, raw_row_count,
          dlt_runs, dbt_runs, publish_commits, created_at, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(job_id, run_key) DO UPDATE SET
          batch_key=excluded.batch_key, status=excluded.status,
          source_watermark_start=excluded.source_watermark_start,
          source_watermark_end=excluded.source_watermark_end,
          definition_hash=excluded.definition_hash,
          staging_dir=excluded.staging_dir,
          staged_files_json=excluded.staged_files_json,
          manifest_json=excluded.manifest_json,
          raw_row_count=excluded.raw_row_count,
          dlt_runs=excluded.dlt_runs,
          updated_at=excluded.updated_at
        """,
        (
            job_id,
            run_key,
            batch_key,
            "staged",
            wm_start,
            wm_end,
            definition_hash,
            str(staging_dir),
            json.dumps(file_entries, ensure_ascii=False),
            json.dumps(manifest, ensure_ascii=False),
            raw_row_count,
            dlt_runs,
            dbt_runs,
            publish_commits,
            created_at,
            now,
        ),
    )
    ctl.commit()
    record_event(
        ctl,
        "staged",
        job_id=job_id,
        run_key=run_key,
        batch_key=batch_key,
        detail={"files": len(file_entries), "rows": raw_row_count, "watermark_end": wm_end},
    )
    emit_result(
        {
            "action": "stage",
            "reused": False,
            "batch_key": batch_key,
            "raw_row_count": raw_row_count,
            "watermark_end": wm_end,
            "files": len(file_entries),
        }
    )
    return 0


def cmd_build(args: argparse.Namespace) -> int:
    lay, job_id, run_key = parse_common(args)
    ctl = open_control(lay.control_db)
    row = get_batch(ctl, job_id, run_key)
    if row is None:
        raise RuntimeError(f"缺少同步批次，请先 stage: {job_id}/{run_key}")

    candidate_parquet = Path(row["candidate_parquet"]) if row["candidate_parquet"] else None
    if row["status"] == "confirmed":
        record_event(ctl, "build_reuse_confirmed", job_id=job_id, run_key=run_key, batch_key=row["batch_key"] or "")
        emit_result({"action": "build", "reused": True, "reason": "confirmed", "batch_key": row["batch_key"]})
        return 0
    if row["status"] == "built" and candidate_parquet and candidate_parquet.is_file():
        record_event(ctl, "build_reuse", job_id=job_id, run_key=run_key, batch_key=row["batch_key"] or "")
        emit_result(
            {
                "action": "build",
                "reused": True,
                "reason": "candidate",
                "batch_key": row["batch_key"],
                "model_row_count": row["model_row_count"],
            }
        )
        return 0
    if row["status"] not in ("staged", "built"):
        raise RuntimeError(f"批次状态 {row['status']} 不能构建模型: {run_key}")

    files = staged_files_from_row(row)
    if not staged_files_exist(files):
        raise RuntimeError(f"已暂存输入不可用: {run_key}")
    definition_hash = compute_definition_hash(ROOT / "dbt")
    if definition_hash != row["definition_hash"]:
        raise RuntimeError("模型定义已变化；同一 run_key 必须复用固定定义，请使用新的 run_key")

    batch_dir = lay.batches_dir / job_id / run_key
    candidate_dir = batch_dir / "candidate"
    if candidate_dir.exists():
        shutil.rmtree(candidate_dir)
    target_dir = candidate_dir / "target"
    outputs_dir = candidate_dir / "outputs"
    target_dir.mkdir(parents=True, exist_ok=True)
    outputs_dir.mkdir(parents=True, exist_ok=True)
    project_dir = candidate_dir / "project"
    shutil.copytree(ROOT / "dbt", project_dir)

    db_path = target_dir / "orders.duckdb"
    file_list = ", ".join(sql_str(Path(f["path"]).resolve().as_posix()) for f in files)
    import duckdb

    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            "CREATE OR REPLACE TABLE raw_orders AS "
            "SELECT cast(order_id as bigint) as order_id, "
            "cast(order_date as date) as order_date, "
            "cast(store as varchar) as store, "
            "cast(amount as bigint) as amount, "
            "cast(status as varchar) as status, "
            "cast(updated_at as timestamp) as updated_at "
            f"FROM read_parquet([{file_list}], union_by_name=true)"
        )
    finally:
        con.close()

    env = os.environ.copy()
    env.update(
        {
            "DBT_DUCKDB_PATH": str(db_path),
            "DBT_PROFILES_DIR": str(project_dir),
            "DBT_NO_PARTIAL_PARSE": "1",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "PYTHONUNBUFFERED": "1",
        }
    )
    dbt_bin = os.environ.get("ADS_DBT_BIN") or shutil.which("dbt") or "dbt"
    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target-path",
        str(target_dir),
        "--select",
        "+mart_store_sales",
    ]
    res = subprocess.run(
        cmd,
        cwd=str(candidate_dir),
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    log_text = (res.stdout or "") + "\n" + (res.stderr or "")
    log_path = candidate_dir / "dbt.log"
    log_path.write_text(log_text, encoding="utf-8")
    if res.returncode != 0:
        raise RuntimeError(f"dbt build 失败（退出码 {res.returncode}）: {log_text[-1500:]}")
    for required in (target_dir / "manifest.json", target_dir / "run_results.json"):
        if not required.is_file():
            raise RuntimeError(f"dbt 构建产物缺失: {required}")
    run_results = json.loads((target_dir / "run_results.json").read_text(encoding="utf-8"))
    failures = [
        r
        for r in run_results.get("results", [])
        if str(r.get("status", "")).lower() not in ("success", "pass", "warn")
    ]
    if failures:
        raise RuntimeError(f"dbt 存在未通过资源: {[r.get('unique_id') for r in failures]}")

    candidate_parquet = outputs_dir / "mart_store_sales.parquet"
    con = duckdb.connect(str(db_path))
    try:
        con.execute(
            "COPY (SELECT cast(store as varchar) as store, cast(gmv as bigint) as gmv, "
            "cast(order_cnt as bigint) as order_cnt FROM mart_store_sales ORDER BY store) "
            f"TO {sql_str(str(candidate_parquet))} (FORMAT PARQUET)"
        )
        model_row_count = int(con.execute("SELECT count(*) FROM mart_store_sales").fetchone()[0])
    finally:
        con.close()
    candidate_sha = sha256_file(candidate_parquet)

    now = now_iso()
    dbt_runs = int(row["dbt_runs"]) + 1
    ctl.execute(
        """
        UPDATE sync_batches SET
          status='built', candidate_dir=?, candidate_parquet=?, candidate_db=?,
          candidate_sha256=?, dbt_log_path=?, model_row_count=?, dbt_runs=?, updated_at=?
        WHERE job_id=? AND run_key=?
        """,
        (
            str(candidate_dir),
            str(candidate_parquet),
            str(db_path),
            candidate_sha,
            str(log_path),
            model_row_count,
            dbt_runs,
            now,
            job_id,
            run_key,
        ),
    )
    ctl.commit()
    record_event(
        ctl,
        "built",
        job_id=job_id,
        run_key=run_key,
        batch_key=row["batch_key"] or "",
        detail={"model_row_count": model_row_count, "adapter": "dbt-duckdb", "candidate_sha256": candidate_sha},
    )
    emit_result(
        {
            "action": "build",
            "reused": False,
            "batch_key": row["batch_key"],
            "model_row_count": model_row_count,
            "candidate_parquet": str(candidate_parquet),
        }
    )
    return 0


def confirm_control(ctl, row, ledger: dict, snapshot_id: int | None, *, reused: bool) -> None:
    now = now_iso()
    commits = int(row["publish_commits"])
    if reused:
        commits = max(commits, 1)
    else:
        commits += 1
    ctl.execute("BEGIN IMMEDIATE")
    try:
        ctl.execute(
            """
            UPDATE sync_batches SET
              status='confirmed', ducklake_snapshot_id=?, publish_commits=?,
              source_watermark_end=?, confirmed_at=?, updated_at=?
            WHERE job_id=? AND run_key=?
            """,
            (
                snapshot_id,
                commits,
                ledger.get("watermark_end", row["source_watermark_end"]),
                now,
                now,
                row["job_id"],
                row["run_key"],
            ),
        )
        ctl.execute(
            """
            INSERT INTO source_positions(job_id, confirmed_watermark, batch_key, updated_at)
            VALUES (?,?,?,?)
            ON CONFLICT(job_id) DO UPDATE SET
              confirmed_watermark=excluded.confirmed_watermark,
              batch_key=excluded.batch_key,
              updated_at=excluded.updated_at
            """,
            (
                row["job_id"],
                ledger.get("watermark_end", row["source_watermark_end"]),
                row["batch_key"],
                now,
            ),
        )
        ctl.execute(
            "INSERT INTO events(ts, kind, job_id, run_key, batch_key, detail) VALUES (?,?,?,?,?,?)",
            (
                now,
                "reconciled_confirmed" if reused else "confirmed",
                row["job_id"],
                row["run_key"],
                row["batch_key"],
                json.dumps({"snapshot_id": snapshot_id, "watermark_end": ledger.get("watermark_end")}, ensure_ascii=False),
            ),
        )
        ctl.commit()
    except Exception:
        ctl.rollback()
        raise


def cmd_publish(args: argparse.Namespace) -> int:
    lay, job_id, run_key = parse_common(args)
    ctl = open_control(lay.control_db)
    row = get_batch(ctl, job_id, run_key)
    if row is None:
        raise RuntimeError(f"缺少同步批次，请先 stage/build: {job_id}/{run_key}")
    if not row["batch_key"]:
        raise RuntimeError(f"批次缺少稳定 batch_key: {run_key}")

    crash_point = args.crash_point or ""
    if crash_point not in ("", "before_commit", "after_commit"):
        raise RuntimeError(f"未知退出注入点: {crash_point}")

    con = connect_lake(lay.lake_catalog, lay.lake_data)
    try:
        try:
            ledger_rows = fetch_ledger(con, batch_key=row["batch_key"], job_id=job_id)
        except Exception as exc:  # initialize lazily only for a fresh catalog
            if "publish_ledger" not in str(exc).lower():
                raise
            ensure_lake_tables(con)
            ledger_rows = fetch_ledger(con, batch_key=row["batch_key"], job_id=job_id)
        run_rows = fetch_ledger(con, run_key=run_key, job_id=job_id)
    except Exception:
        con.close()
        raise

    if len(ledger_rows) > 1:
        con.close()
        raise RuntimeError(f"DuckLake 账本出现重复 batch_key: {row['batch_key']}")
    if run_rows and (not ledger_rows or any(r["batch_key"] != row["batch_key"] for r in run_rows)):
        con.close()
        raise RuntimeError(f"run_key={run_key} 已对应其它 batch_key，拒绝重复发布")

    if ledger_rows:
        ledger = ledger_rows[0]
        con.close()
        if row["status"] == "confirmed" and row["ducklake_snapshot_id"] is not None:
            record_event(
                ctl,
                "publish_retry_reused",
                job_id=job_id,
                run_key=run_key,
                batch_key=row["batch_key"],
                detail={"snapshot_id": row["ducklake_snapshot_id"]},
            )
            emit_result(
                {
                    "action": "publish",
                    "reused": True,
                    "reason": "already_confirmed",
                    "batch_key": row["batch_key"],
                    "snapshot_id": row["ducklake_snapshot_id"],
                }
            )
            return 0
        snapshot_id = latest_snapshot_id(lay.lake_catalog)
        if snapshot_id is None:
            raise RuntimeError("DuckLake 账本存在但无法读取 snapshot_id")
        confirm_control(ctl, row, ledger, snapshot_id, reused=True)
        emit_result(
            {
                "action": "publish",
                "reused": True,
                "reason": "ledger_reconciled",
                "batch_key": row["batch_key"],
                "snapshot_id": snapshot_id,
            }
        )
        return 0

    if row["status"] != "built":
        con.close()
        raise RuntimeError(f"批次尚未构建候选结果（status={row['status']}）: {run_key}")
    files = staged_files_from_row(row)
    if not staged_files_exist(files):
        con.close()
        raise RuntimeError(f"已暂存输入不可用: {run_key}")
    candidate_parquet = Path(row["candidate_parquet"])
    if not candidate_parquet.is_file():
        con.close()
        raise RuntimeError(f"模型候选产物不存在: {candidate_parquet}")
    if row["candidate_sha256"] and sha256_file(candidate_parquet) != row["candidate_sha256"]:
        con.close()
        raise RuntimeError("模型候选产物校验和不匹配")

    manifest = json.loads(row["manifest_json"] or "{}")
    file_list = ", ".join(sql_str(Path(f["path"]).resolve().as_posix()) for f in files)
    published_at = now_iso()
    ledger_values = (
        row["batch_key"],
        run_key,
        job_id,
        row["source_watermark_start"],
        row["source_watermark_end"],
        int(row["raw_row_count"]),
        int(row["model_row_count"]),
        row["definition_hash"],
        published_at,
    )

    try:
        con.execute("BEGIN TRANSACTION")
        con.execute(f"DELETE FROM {DUCKLAKE_CATALOG}.main.raw_orders")
        con.execute(
            f"INSERT INTO {DUCKLAKE_CATALOG}.main.raw_orders "
            "(order_id, order_date, store, amount, status, updated_at) "
            "SELECT cast(order_id as bigint), cast(order_date as date), cast(store as varchar), "
            "cast(amount as bigint), cast(status as varchar), cast(updated_at as timestamp) "
            f"FROM read_parquet([{file_list}], union_by_name=true)"
        )
        con.execute(f"DELETE FROM {DUCKLAKE_CATALOG}.main.mart_store_sales")
        con.execute(
            f"INSERT INTO {DUCKLAKE_CATALOG}.main.mart_store_sales (store, gmv, order_cnt) "
            "SELECT cast(store as varchar), cast(gmv as bigint), cast(order_cnt as bigint) "
            f"FROM read_parquet({sql_str(str(candidate_parquet))}, union_by_name=true)"
        )
        con.execute(
            f"INSERT INTO {DUCKLAKE_CATALOG}.main.publish_ledger VALUES (?,?,?,?,?,?,?,?,?)",
            ledger_values,
        )
        if crash_point == "before_commit":
            # Abrupt process exit while the DuckLake transaction is uncommitted.
            os._exit(EXIT_BEFORE_COMMIT)
        con.execute("COMMIT")
    except Exception:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        con.close()
        raise
    con.close()

    if crash_point == "after_commit":
        # DuckLake snapshot is committed, but source position in the simulated
        # control plane has not been confirmed yet.
        os._exit(EXIT_AFTER_COMMIT)

    snapshot_id = latest_snapshot_id(lay.lake_catalog)
    if snapshot_id is None:
        raise RuntimeError("DuckLake 提交后未能读取 snapshot_id")
    ledger = {
        "batch_key": row["batch_key"],
        "run_key": run_key,
        "job_id": job_id,
        "watermark_start": row["source_watermark_start"],
        "watermark_end": row["source_watermark_end"],
        "raw_row_count": int(row["raw_row_count"]),
        "model_row_count": int(row["model_row_count"]),
        "definition_hash": row["definition_hash"],
        "published_at": published_at,
    }
    confirm_control(ctl, row, ledger, snapshot_id, reused=False)
    record_event(
        ctl,
        "publish_committed",
        job_id=job_id,
        run_key=run_key,
        batch_key=row["batch_key"],
        detail={"snapshot_id": snapshot_id, "files": len(files), "manifest": bool(manifest)},
    )
    emit_result(
        {
            "action": "publish",
            "reused": False,
            "batch_key": row["batch_key"],
            "snapshot_id": snapshot_id,
        }
    )
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    lay = ensure_layout(resolve_workdir(args.workdir))
    ctl = open_control(lay.control_db)
    batches = query_dicts(ctl, "SELECT * FROM sync_batches ORDER BY created_at, run_key")
    positions = query_dicts(ctl, "SELECT * FROM source_positions ORDER BY job_id")
    events = query_dicts(ctl, "SELECT * FROM events ORDER BY id")
    result = {"workdir": str(lay.workdir), "batches": batches, "source_positions": positions, "events": events}
    emit_result(result)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="DuckLake staged pipeline")
    p.add_argument("--workdir", default=None)
    p.add_argument("--job-id", default="orders_sync")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init")

    stage = sub.add_parser("stage")
    stage.add_argument("--run-key", required=True)

    build = sub.add_parser("build")
    build.add_argument("--run-key", required=True)

    publish = sub.add_parser("publish")
    publish.add_argument("--run-key", required=True)
    publish.add_argument("--crash-point", choices=["before_commit", "after_commit"], default=None)

    sub.add_parser("status")
    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    handlers = {
        "init": cmd_init,
        "stage": cmd_stage,
        "build": cmd_build,
        "publish": cmd_publish,
        "status": cmd_status,
    }
    try:
        if args.cmd == "status":
            return handlers[args.cmd](args)
        workdir = resolve_workdir(args.workdir)
        workdir.mkdir(parents=True, exist_ok=True)
        # The sample runs one publisher per catalog. Holding this lock through
        # the DuckLake transaction and checkpoint write also serializes restart.
        with (workdir / ".pipeline.lock").open("ab") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return handlers[args.cmd](args)
    except Exception as exc:  # noqa: BLE001
        print(f"PIPELINE_ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
