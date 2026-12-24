#!/usr/bin/env python3
"""Standalone read-back checks for the DuckLake validation workspace.

Verifies control SQLite vs. the DuckLake publish ledger, snapshot time travel,
staged/candidate inputs, and the atomic visibility of each batch's data + ledger
record at one DuckLake snapshot ID.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from common import (
    DUCKLAKE_CATALOG,
    connect_lake,
    ensure_layout,
    fetch_ledger,
    latest_snapshot_id,
    open_control,
    query_dicts,
    resolve_workdir,
    sha256_file,
    snapshot_ids,
    sql_str,
)


def table_at(table: str, snapshot_id: int) -> str:
    return f"{DUCKLAKE_CATALOG}.main.{table} AT (VERSION => {int(snapshot_id)})"


def candidate_rows(candidate_parquet: Path) -> list[tuple]:
    import duckdb

    con = duckdb.connect()
    try:
        rows = con.execute(
            "SELECT cast(store as varchar), cast(gmv as bigint), cast(order_cnt as bigint) "
            f"FROM read_parquet({sql_str(str(candidate_parquet))}) ORDER BY 1"
        ).fetchall()
        return [tuple(r) for r in rows]
    finally:
        con.close()


def staged_rows(files: list[dict]) -> int:
    import duckdb

    file_list = ", ".join(sql_str(str(Path(f["path"]).resolve())) for f in files)
    con = duckdb.connect()
    try:
        return int(con.execute(f"SELECT count(*) FROM read_parquet([{file_list}], union_by_name=true)").fetchone()[0])
    finally:
        con.close()


def check_workspace(workdir: Path, job_id: str) -> dict:
    lay = ensure_layout(workdir)
    if not lay.control_db.is_file():
        raise AssertionError(f"control SQLite missing: {lay.control_db}")
    if not lay.lake_catalog.is_file():
        raise AssertionError(f"DuckLake catalog SQLite missing: {lay.lake_catalog}")
    ctl = open_control(lay.control_db)
    all_batches = query_dicts(
        ctl,
        "SELECT * FROM sync_batches WHERE job_id=? ORDER BY created_at, run_key",
        (job_id,),
    )
    confirmed = [b for b in all_batches if b["status"] == "confirmed"]
    if not confirmed:
        raise AssertionError("no confirmed batches in control SQLite")

    confirmed.sort(key=lambda b: (int(b["ducklake_snapshot_id"] or -1), b["run_key"]))
    snap_ids = snapshot_ids(lay.lake_catalog)
    latest = latest_snapshot_id(lay.lake_catalog)
    if latest is None:
        raise AssertionError("DuckLake has no snapshots")

    con = connect_lake(lay.lake_catalog, lay.lake_data)
    summary_batches = []
    try:
        ledger_all = fetch_ledger(con)
        ledger_keys = [r["batch_key"] for r in ledger_all]
        if len(ledger_keys) != len(set(ledger_keys)):
            raise AssertionError(f"duplicate batch_key in DuckLake ledger: {ledger_keys}")
        confirmed_keys = [b["batch_key"] for b in confirmed]
        if set(ledger_keys) != set(confirmed_keys):
            raise AssertionError(
                f"DuckLake ledger keys {sorted(ledger_keys)} != confirmed control keys {sorted(confirmed_keys)}"
            )
        ledger_by_key = {r["batch_key"]: r for r in ledger_all}

        seen_snapshots = set()
        for b in confirmed:
            run_key = b["run_key"]
            batch_key = b["batch_key"]
            snapshot_id = b["ducklake_snapshot_id"]
            if snapshot_id is None:
                raise AssertionError(f"confirmed batch {run_key} missing snapshot_id")
            snapshot_id = int(snapshot_id)
            if snapshot_id in seen_snapshots:
                raise AssertionError(f"multiple batches mapped to snapshot {snapshot_id}")
            seen_snapshots.add(snapshot_id)
            if snapshot_id not in snap_ids:
                raise AssertionError(f"snapshot {snapshot_id} not found in ducklake_snapshot")

            manifest = json.loads(b["manifest_json"] or "{}")
            files = json.loads(b["staged_files_json"] or "[]")
            if not files:
                raise AssertionError(f"batch {run_key} has no staged files")
            for f in files:
                p = Path(f["path"])
                if not p.is_file():
                    raise AssertionError(f"staged input missing for {run_key}: {p}")
                if f.get("sha256") and sha256_file(p) != f["sha256"]:
                    raise AssertionError(f"staged input checksum mismatch for {run_key}: {p}")
            if int(manifest.get("row_count", -1)) != int(b["raw_row_count"]):
                raise AssertionError(f"manifest row_count mismatch for {run_key}")
            actual_staged = staged_rows(files)
            if actual_staged != int(b["raw_row_count"]):
                raise AssertionError(
                    f"staged parquet count {actual_staged} != raw_row_count {b['raw_row_count']} for {run_key}"
                )

            ledger_at = query_dicts(
                con,
                "SELECT batch_key, run_key, watermark_end, raw_row_count, model_row_count, definition_hash "
                f"FROM {table_at('publish_ledger', snapshot_id)} WHERE batch_key=?",
                (batch_key,),
            )
            if len(ledger_at) != 1:
                raise AssertionError(f"ledger row {batch_key} not visible exactly once at snapshot {snapshot_id}")
            row_at = ledger_at[0]
            if row_at["run_key"] != run_key or int(row_at["raw_row_count"]) != int(b["raw_row_count"]):
                raise AssertionError(f"ledger row mismatch at snapshot {snapshot_id} for {run_key}")
            if int(row_at["model_row_count"]) != int(b["model_row_count"]):
                raise AssertionError(f"ledger model_row_count mismatch at snapshot {snapshot_id}")
            if row_at["watermark_end"] != b["source_watermark_end"]:
                raise AssertionError(f"ledger watermark_end mismatch at snapshot {snapshot_id}")
            if row_at["definition_hash"] != b["definition_hash"]:
                raise AssertionError(f"ledger definition_hash mismatch at snapshot {snapshot_id}")

            previous = max([s for s in snap_ids if s < snapshot_id], default=None)
            if previous is not None:
                try:
                    prev_rows = query_dicts(
                        con,
                        "SELECT batch_key "
                        f"FROM {table_at('publish_ledger', previous)} WHERE batch_key=?",
                        (batch_key,),
                    )
                except Exception as exc:  # table may predate setup snapshot
                    if "not exist" not in str(exc).lower() and "catalog" not in str(exc).lower():
                        raise
                    prev_rows = []
                if prev_rows:
                    raise AssertionError(
                        f"ledger row {batch_key} already visible before its snapshot {snapshot_id} (prev {previous})"
                    )

            raw_count = int(
                con.execute(f"SELECT count(*) FROM {table_at('raw_orders', snapshot_id)}").fetchone()[0]
            )
            if raw_count != int(b["raw_row_count"]):
                raise AssertionError(
                    f"raw snapshot {snapshot_id} count {raw_count} != expected {b['raw_row_count']}"
                )

            model_at = [
                tuple(r)
                for r in con.execute(
                    "SELECT cast(store as varchar), cast(gmv as bigint), cast(order_cnt as bigint) "
                    f"FROM {table_at('mart_store_sales', snapshot_id)} ORDER BY 1"
                ).fetchall()
            ]
            if b["candidate_parquet"]:
                cp = Path(b["candidate_parquet"])
                if not cp.is_file():
                    raise AssertionError(f"candidate artifact missing for {run_key}: {cp}")
                if b["candidate_sha256"] and sha256_file(cp) != b["candidate_sha256"]:
                    raise AssertionError(f"candidate checksum mismatch for {run_key}")
                expected_model = candidate_rows(cp)
                if model_at != expected_model:
                    raise AssertionError(
                        f"model snapshot {snapshot_id} rows {model_at} != candidate {expected_model} for {run_key}"
                    )
            if len(model_at) != int(b["model_row_count"]):
                raise AssertionError(
                    f"model snapshot {snapshot_id} row count {len(model_at)} != {b['model_row_count']}"
                )

            summary_batches.append(
                {
                    "run_key": run_key,
                    "batch_key": batch_key,
                    "snapshot_id": snapshot_id,
                    "raw_rows": raw_count,
                    "model_rows": len(model_at),
                    "model_data": [list(r) for r in model_at],
                    "ledger_count": len(ledger_at),
                }
            )

        latest_confirmed = confirmed[-1]
        if int(latest_confirmed["ducklake_snapshot_id"]) != latest:
            raise AssertionError(
                f"latest DuckLake snapshot {latest} != latest confirmed snapshot {latest_confirmed['ducklake_snapshot_id']}"
            )
        pos = query_dicts(ctl, "SELECT * FROM source_positions WHERE job_id=?", (job_id,))
        if len(pos) != 1:
            raise AssertionError(f"source position row missing/duplicated for job {job_id}: {pos}")
        pos = pos[0]
        if pos["batch_key"] != latest_confirmed["batch_key"]:
            raise AssertionError(
                f"source position batch {pos['batch_key']} != latest confirmed {latest_confirmed['batch_key']}"
            )
        if pos["confirmed_watermark"] != latest_confirmed["source_watermark_end"]:
            raise AssertionError(
                f"source position watermark {pos['confirmed_watermark']!r} != {latest_confirmed['source_watermark_end']!r}"
            )
        latest_ledger = ledger_by_key[latest_confirmed["batch_key"]]
        if pos["confirmed_watermark"] != latest_ledger["watermark_end"]:
            raise AssertionError("source position watermark does not match DuckLake ledger")

        data_files = sorted(lay.lake_data.rglob("*.parquet"))
        if not data_files:
            raise AssertionError(f"no local Parquet data files under {lay.lake_data}")
    finally:
        con.close()

    return {
        "job_id": job_id,
        "workdir": str(lay.workdir),
        "control_db": str(lay.control_db),
        "ducklake_catalog": str(lay.lake_catalog),
        "ducklake_data": str(lay.lake_data),
        "latest_snapshot_id": latest,
        "snapshot_ids": snap_ids,
        "source_position": {
            "confirmed_watermark": pos["confirmed_watermark"],
            "batch_key": pos["batch_key"],
        },
        "ledger_rows": len(ledger_all),
        "parquet_data_files": len(data_files),
        "batches": summary_batches,
    }


def main() -> int:
    p = argparse.ArgumentParser(description="Check DuckLake validation workspace")
    p.add_argument("--workdir", default=None)
    p.add_argument("--job-id", default="orders_sync")
    args = p.parse_args()
    workdir = resolve_workdir(args.workdir)
    try:
        result = check_workspace(workdir, args.job_id)
    except Exception as exc:  # noqa: BLE001
        print(f"DUCKLAKE_CHECK_FAILED: {exc}", file=sys.stderr)
        return 1
    print("DUCKLAKE_CHECK_RESULT " + json.dumps(result, ensure_ascii=False, sort_keys=True))
    print("DUCKLAKE_CHECK_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
