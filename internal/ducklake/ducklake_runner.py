#!/usr/bin/env python3
"""Controlled DuckLake publication/read executor for Agent Data Studio.

The Go service owns tasks, checkpoints, asset versions and recovery. This
executor only performs structured DuckDB/DuckLake operations against the
workspace catalog and local Parquet data directory supplied by Go.

Subcommands are selected in the JSON config file:
  publish_sync   write one raw table + ledger rows + commit id in one transaction
  publish_cdc    apply one folded CDC micro-batch (upsert/delete) + ledger + commit id
  publish_models write model result tables + ledger rows + commit id in one transaction
  resolve        resolve a publication id to its unique DuckLake snapshot
  inspect        inspect table metadata at a fixed snapshot
  export         export a table snapshot to a Parquet file for read paths

Test-only crash injection exits with 85 (before COMMIT) or 86 (after COMMIT).
It is refused unless both the Go service and this config explicitly enable it.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time as time_module
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path

EXIT_BEFORE_COMMIT = 85
EXIT_AFTER_COMMIT = 86
EXIT_CONFLICT = 60
LAKE = "lake"

LEDGER_DDL = f"""
CREATE TABLE IF NOT EXISTS {LAKE}.main.publish_ledger (
  entry_key VARCHAR,
  publication_id VARCHAR,
  kind VARCHAR,
  workspace_id VARCHAR,
  job_id VARCHAR,
  run_key VARCHAR,
  batch_key VARCHAR,
  asset_id VARCHAR,
  model_id VARCHAR,
  table_name VARCHAR,
  watermark_start VARCHAR,
  watermark_end VARCHAR,
  raw_row_count BIGINT,
  model_row_count BIGINT,
  definition_hash VARCHAR,
  input_hash VARCHAR,
  candidate_hash VARCHAR,
  payload_hash VARCHAR,
  published_at VARCHAR
)
"""

LEDGER_COLUMNS = [
    "entry_key",
    "publication_id",
    "kind",
    "workspace_id",
    "job_id",
    "run_key",
    "batch_key",
    "asset_id",
    "model_id",
    "table_name",
    "watermark_start",
    "watermark_end",
    "raw_row_count",
    "model_row_count",
    "definition_hash",
    "input_hash",
    "candidate_hash",
    "payload_hash",
    "published_at",
]


class ConflictError(RuntimeError):
    pass


def sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def sql_ident(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def now_iso() -> str:
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parquet_expr(files: list[str]) -> str:
    quoted = [sql_str(str(Path(f).resolve())) for f in files]
    if len(quoted) == 1:
        return f"read_parquet({quoted[0]})"
    return f"read_parquet([{', '.join(quoted)}], union_by_name=true)"


def connect_lake(cfg: dict):
    import duckdb

    dconf = dict(cfg.get("duckdb_config") or {})
    ext_dir = os.environ.get("ADS_DUCKDB_EXTENSION_DIR") or dconf.get("extension_directory")
    if ext_dir:
        dconf["extension_directory"] = ext_dir
    con = duckdb.connect(config=dconf) if dconf else duckdb.connect()
    con.execute("LOAD ducklake")
    try:
        con.execute("LOAD sqlite")
    except Exception:
        pass
    conn_str = "ducklake:sqlite:" + str(cfg["catalog_path"])
    data_path = sql_str(str(Path(cfg["data_dir"])).rstrip("/") + "/")
    con.execute(
        f"ATTACH {sql_str(conn_str)} AS {LAKE} "
        f"(DATA_PATH {data_path}, DATA_INLINING_ROW_LIMIT 0)"
    )
    return con


def json_value(value):
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        if value == value.to_integral_value():
            return int(value)
        return float(value)
    if isinstance(value, (datetime, date, time)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", errors="replace")
    return str(value)


def ledger_rows_for(con, publication_id: str, entry_keys: list[str]):
    """Return existing ledger rows for this publication/entry keys, or None if
    the ledger table has not been created yet."""
    try:
        placeholders = ",".join("?" for _ in entry_keys)
        sql = (
            "SELECT entry_key, publication_id, payload_hash, kind, table_name, run_key "
            f"FROM {LAKE}.main.publish_ledger WHERE publication_id = ?"
        )
        params: list = [publication_id]
        if entry_keys:
            sql += f" OR entry_key IN ({placeholders})"
            params.extend(entry_keys)
        cur = con.execute(sql, params)
        return [dict(zip([d[0].lower() for d in cur.description], r)) for r in cur.fetchall()]
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).lower()
        if "does not exist" in msg or "not found" in msg or "catalog error" in msg and "publish_ledger" in msg:
            return None
        if "publish_ledger" in msg and ("does not exist" in msg or "not found" in msg):
            return None
        # DuckLake may report a missing table with a different wording; retry a
        # catalog lookup before giving up.
        try:
            found = con.execute(
                "SELECT 1 FROM duckdb_tables() WHERE table_name = 'publish_ledger' LIMIT 1"
            ).fetchone()
            if not found:
                return None
        except Exception:
            pass
        raise


def resolve_snapshot_ids_from_function(con, publication_id: str):
    candidates = [
        "SELECT * FROM snapshots()",
        "SELECT * FROM lake.snapshots()",
        "SELECT * FROM snapshots('lake')",
        "SELECT * FROM lake.snapshots('lake')",
        "SELECT * FROM ducklake_snapshots()",
    ]
    errors = []
    for q in candidates:
        try:
            cur = con.execute(q)
            cols = [d[0].lower() for d in cur.description]
            rows = cur.fetchall()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{q}: {exc}")
            continue
        if "snapshot_id" in cols:
            id_idx = cols.index("snapshot_id")
        else:
            id_idx = next((i for i, c in enumerate(cols) if "snapshot" in c and "id" in c), None)
        msg_idx = next(
            (i for i, c in enumerate(cols) if c in ("commit_message", "message", "commit_msg")),
            None,
        )
        if msg_idx is None:
            errors.append(f"{q}: missing commit_message column (columns={cols})")
            continue
        if id_idx is None:
            errors.append(f"{q}: missing snapshot_id column (columns={cols})")
            continue
        return [int(r[id_idx]) for r in rows if r[msg_idx] == publication_id]
    raise RuntimeError("无法读取 DuckLake snapshots(): " + " | ".join(errors)[:1200])


def resolve_ids_from_catalog_sqlite(cfg: dict, publication_id: str):
    catalog = str(cfg["catalog_path"])
    if not os.path.isfile(catalog):
        return []
    scon = sqlite3.connect(catalog, timeout=30)
    try:
        tables = [
            str(r[0])
            for r in scon.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'ducklake%'"
            ).fetchall()
        ]
        # Prefer the canonical snapshot table, then any compatible metadata table.
        ordered = sorted(tables, key=lambda t: (0 if t == "ducklake_snapshot" else 1, t))
        for table in ordered:
            cols = [r[1].lower() for r in scon.execute(f'PRAGMA table_info("{table}")').fetchall()]
            msg_col = next((c for c in ("commit_message", "message", "commit_msg") if c in cols), None)
            id_col = next((c for c in ("snapshot_id", "id") if c in cols), None)
            if not msg_col or not id_col:
                continue
            rows = scon.execute(
                f'SELECT "{id_col}" FROM "{table}" WHERE "{msg_col}" = ?', (publication_id,)
            ).fetchall()
            ids = [int(r[0]) for r in rows if r[0] is not None]
            if ids:
                return ids
        return []
    except sqlite3.Error:
        return []
    finally:
        scon.close()


def resolve_snapshot_id(con, cfg: dict, publication_id: str) -> int | None:
    ids: list[int]
    try:
        ids = resolve_snapshot_ids_from_function(con, publication_id)
    except Exception:
        ids = []
    if not ids:
        ids = resolve_ids_from_catalog_sqlite(cfg, publication_id)
    ids = sorted(set(ids))
    if not ids:
        return None
    if len(ids) > 1:
        raise ConflictError(f"发布标识 {publication_id} 匹配到多个 DuckLake 快照: {ids}")
    return ids[0]


def set_commit_message(con, msg: str) -> None:
    con.execute(f"CALL {LAKE}.set_commit_message('agent-data-studio', {sql_str(msg)})")


def describe_query(con, sql: str):
    cur = con.execute(f"DESCRIBE {sql}")
    rows = cur.fetchall()
    out = []
    for r in rows:
        name = str(r[0])
        typ = str(r[1])
        nullable = True
        if len(r) > 2 and r[2] is not None:
            nullable = str(r[2]).strip().lower() not in ("no", "false", "0")
        out.append({"name": name, "type": typ, "nullable": nullable, "primaryKey": False})
    return out


def table_exists(con, schema: str, table: str) -> bool:
    return con.execute(
        "SELECT 1 FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? AND table_name = ? LIMIT 1",
        [LAKE, schema, table],
    ).fetchone() is not None


def ensure_table_for_parquet(con, schema: str, table: str, files: list[str], replace: bool) -> list[dict]:
    pq = parquet_expr(files)
    cols = describe_query(con, f"SELECT * FROM {pq}")
    if not cols:
        raise RuntimeError(f"候选 Parquet 没有列: {table}")
    qt = f"{LAKE}.{sql_ident(schema)}.{sql_ident(table)}"
    if not table_exists(con, schema, table):
        defs = ", ".join(f"{sql_ident(c['name'])} {c['type']}" for c in cols)
        con.execute(f"CREATE TABLE {qt} ({defs})")
        return cols
    existing = describe_query(con, f"SELECT * FROM {qt} LIMIT 0")
    existing_names = {c["name"] for c in existing}
    for c in cols:
        if c["name"] not in existing_names:
            con.execute(f"ALTER TABLE {qt} ADD COLUMN {sql_ident(c['name'])} {c['type']}")
    # Return the post-evolution table schema so inserts can cast to stable types.
    return describe_query(con, f"SELECT * FROM {qt} LIMIT 0")


def publish_entry(con, entry: dict, replace_mode: str, primary_key: str) -> None:
    schema = entry.get("schema") or "main"
    table = entry["table"]
    files = entry.get("candidate_files") or []
    if not files:
        raise RuntimeError(f"发布表 {table} 缺少候选 Parquet 文件")
    for f in files:
        if not os.path.isfile(f):
            raise RuntimeError(f"候选 Parquet 文件不存在: {f}")
    table_cols = ensure_table_for_parquet(con, schema, table, files, replace_mode != "incremental")
    parquet_cols = describe_query(con, f"SELECT * FROM {parquet_expr(files)}")
    pq_names = [c["name"] for c in parquet_cols]
    existing_by_name = {c["name"]: c["type"] for c in table_cols}
    select_parts = []
    insert_names = []
    for name in pq_names:
        typ = existing_by_name.get(name, "VARCHAR")
        select_parts.append(f"CAST({sql_ident(name)} AS {typ}) AS {sql_ident(name)}")
        insert_names.append(sql_ident(name))
    qt = f"{LAKE}.{sql_ident(schema)}.{sql_ident(table)}"
    pq = parquet_expr(files)
    if primary_key:
        pk = sql_ident(primary_key)
        if primary_key not in pq_names:
            raise RuntimeError(f"候选表 {table} 缺少主键列 {primary_key}")
        if con.execute(
            f"SELECT {pk} FROM {pq} GROUP BY {pk} HAVING {pk} IS NULL OR count(*) > 1 LIMIT 1"
        ).fetchone() is not None:
            raise RuntimeError(f"候选表 {table} 的主键 {primary_key} 包含空值或重复值")
    if replace_mode == "incremental":
        if not primary_key:
            raise RuntimeError(f"增量发布表 {table} 缺少主键")
        con.execute(f"DELETE FROM {qt} WHERE {pk} IN (SELECT {pk} FROM {pq})")
    elif replace_mode == "append":
        pass
    else:
        con.execute(f"DELETE FROM {qt}")
    con.execute(
        f"INSERT INTO {qt} ({', '.join(insert_names)}) "
        f"SELECT {', '.join(select_parts)} FROM {pq}"
    )


def publish_cdc_entry(con, entry: dict) -> None:
    """Apply one folded CDC micro-batch. The staged Parquet carries all source
    columns plus a BOOLEAN __cdc_deleted marker; primary key columns identify
    the rows to replace (`_cdc`) or the whole table to rebuild (`_cdc_replace`)."""
    schema = entry.get("schema") or "main"
    table = entry["table"]
    files = entry.get("candidate_files") or []
    if not files:
        raise RuntimeError(f"CDC 发布表 {table} 缺少候选 Parquet 文件")
    for f in files:
        if not os.path.isfile(f):
            raise RuntimeError(f"候选 Parquet 文件不存在: {f}")
    pks = entry.get("primary_keys") or []
    if not pks and entry.get("primary_key"):
        pks = [entry["primary_key"]]
    if not pks:
        raise RuntimeError(f"CDC 发布表 {table} 缺少主键")
    pq = parquet_expr(files)
    parquet_cols = describe_query(con, f"SELECT * FROM {pq}")
    pq_names = [c["name"] for c in parquet_cols]
    if "__cdc_deleted" not in pq_names:
        raise RuntimeError(f"CDC 候选文件缺少 __cdc_deleted 标记列: {table}")
    data_cols = [c for c in parquet_cols if c["name"] != "__cdc_deleted"]
    qt = f"{LAKE}.{sql_ident(schema)}.{sql_ident(table)}"
    if not table_exists(con, schema, table):
        defs = ", ".join(f"{sql_ident(c['name'])} {c['type']}" for c in data_cols)
        con.execute(f"CREATE TABLE {qt} ({defs})")
    else:
        existing = describe_query(con, f"SELECT * FROM {qt} LIMIT 0")
        existing_names = {c["name"] for c in existing}
        for c in data_cols:
            if c["name"] not in existing_names:
                con.execute(f"ALTER TABLE {qt} ADD COLUMN {sql_ident(c['name'])} {c['type']}")
    table_cols = describe_query(con, f"SELECT * FROM {qt} LIMIT 0")
    existing_by_name = {c["name"]: c["type"] for c in table_cols}
    for pk_name in pks:
        if pk_name not in pq_names:
            raise RuntimeError(f"CDC 候选表 {table} 缺少主键列 {pk_name}")
    pk_sql = [sql_ident(p) for p in pks]
    null_check = " OR ".join(f"{p} IS NULL" for p in [sql_ident(p) for p in pks])
    dup_where = " AND ".join(f"{p} IS NOT NULL" for p in pk_sql)
    if con.execute(
        f"SELECT 1 FROM {pq} WHERE {null_check} LIMIT 1"
    ).fetchone() is not None:
        raise RuntimeError(f"CDC 候选表 {table} 的主键包含空值")
    if con.execute(
        f"SELECT 1 FROM {pq} WHERE {dup_where} GROUP BY {', '.join(pk_sql)} HAVING count(*) > 1 LIMIT 1"
    ).fetchone() is not None:
        raise RuntimeError(f"CDC 候选表 {table} 的主键包含重复值")
    insert_names = [sql_ident(c["name"]) for c in data_cols]
    select_parts = []
    for c in data_cols:
        typ = existing_by_name.get(c["name"], "VARCHAR")
        select_parts.append(f"CAST({sql_ident(c['name'])} AS {typ})")
    mode = entry.get("replace_mode") or "cdc"
    if mode == "cdc_replace":
        con.execute(f"DELETE FROM {qt}")
    else:
        if len(pks) == 1:
            pk = pk_sql[0]
            con.execute(f"DELETE FROM {qt} WHERE {pk} IN (SELECT {pk} FROM {pq})")
        else:
            cols_t = ", ".join(pk_sql)
            con.execute(f"DELETE FROM {qt} WHERE ({cols_t}) IN (SELECT {cols_t} FROM {pq})")
    con.execute(
        f"INSERT INTO {qt} ({', '.join(insert_names)}) "
        f"SELECT {', '.join(select_parts)} FROM {pq} WHERE NOT __cdc_deleted"
    )


def insert_ledger_row(con, entry: dict, entry_key: str, publication_id: str) -> None:
    values = []
    published_at = entry.get("published_at") or now_iso()
    mapping = {
        "entry_key": entry_key,
        "publication_id": publication_id,
        "kind": entry.get("kind") or "",
        "workspace_id": entry.get("workspace_id") or "",
        "job_id": entry.get("job_id") or "",
        "run_key": entry.get("run_key") or "",
        "batch_key": entry.get("batch_key") or "",
        "asset_id": entry.get("asset_id") or "",
        "model_id": entry.get("model_id") or "",
        "table_name": entry.get("table") or "",
        "watermark_start": entry.get("watermark_start") or "",
        "watermark_end": entry.get("watermark_end") or "",
        "raw_row_count": int(entry.get("raw_row_count") or 0),
        "model_row_count": int(entry.get("model_row_count") or 0),
        "definition_hash": entry.get("definition_hash") or "",
        "input_hash": entry.get("input_hash") or "",
        "candidate_hash": entry.get("candidate_hash") or "",
        "payload_hash": entry.get("payload_hash") or "",
        "published_at": published_at,
    }
    for col in LEDGER_COLUMNS:
        values.append(mapping[col])
    placeholders = ", ".join("?" for _ in LEDGER_COLUMNS)
    con.execute(
        f"INSERT INTO {LAKE}.main.publish_ledger ({', '.join(LEDGER_COLUMNS)}) VALUES ({placeholders})",
        values,
    )


def inspect_tables(con, snapshot_id: int, tables: list[str]) -> dict:
    out = {}
    for table in tables:
        qt = f"{LAKE}.main.{sql_ident(table)} AT (VERSION => {int(snapshot_id)})"
        cols = describe_query(con, f"SELECT * FROM {qt}")
        count = int(con.execute(f"SELECT COUNT(*) FROM {qt}").fetchone()[0])
        cur = con.execute(f"SELECT * FROM {qt} LIMIT 100")
        names = [d[0] for d in cur.description]
        samples = []
        for row in cur.fetchall():
            samples.append({names[i]: json_value(v) for i, v in enumerate(row)})
        out[table] = {"columns": cols, "sampleRows": samples, "rowCount": count}
    return out


def validate_reused_ledger(rows: list[dict], entries: list[dict], publication_id: str) -> None:
    expected = {e["entry_key"]: e for e in entries}
    if len(rows) != len(expected):
        raise ConflictError(
            f"发布账本与预期条目不匹配: expected {len(expected)} rows, found {len(rows)}"
        )
    seen = set()
    for row in rows:
        key = row.get("entry_key")
        if key not in expected or key in seen:
            raise ConflictError(f"发布账本出现非预期或重复 entry_key: {key}")
        if row.get("publication_id") != publication_id:
            raise ConflictError(f"entry_key {key} 已绑定其它发布标识 {row.get('publication_id')}")
        exp = expected[key]
        if row.get("payload_hash") != (exp.get("payload_hash") or ""):
            raise ConflictError(
                f"entry_key {key} 的候选哈希冲突: ledger={row.get('payload_hash')} local={exp.get('payload_hash')}"
            )
        seen.add(key)


def do_publish(cfg: dict) -> dict:
    publication_id = cfg["publication_id"]
    entries = cfg.get("entries") or []
    if not entries:
        raise RuntimeError("发布没有候选项")
    for e in entries:
        e.setdefault("workspace_id", cfg.get("workspace_id", ""))
    crash_point = cfg.get("crash_point") or ""
    if crash_point:
        if not cfg.get("test_fault_enabled") or not os.environ.get("ADS_DUCKLAKE_ENABLE_FAULT_INJECT") == "1":
            raise RuntimeError("故障注入仅在显式测试开关下可用")
        if crash_point not in ("before_commit", "after_commit"):
            raise RuntimeError(f"未知故障注入点: {crash_point}")
    con = connect_lake(cfg)
    try:
        entry_keys = [e["entry_key"] for e in entries]
        existing = ledger_rows_for(con, publication_id, entry_keys)
        if existing:
            validate_reused_ledger(existing, entries, publication_id)
            snapshot_id = resolve_snapshot_id(con, cfg, publication_id)
            if snapshot_id is None:
                raise ConflictError("发布账本已存在但无法按发布标识定位唯一快照")
            tables = inspect_tables(con, snapshot_id, [e["table"] for e in entries])
            return {
                "action": cfg.get("command"),
                "reused": True,
                "snapshot_id": snapshot_id,
                "tables": tables,
            }
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(LEDGER_DDL)
            for e in entries:
                raw_mode = e.get("replace_mode") or "replace"
                if raw_mode in ("cdc", "cdc_replace"):
                    publish_cdc_entry(con, e)
                else:
                    mode = raw_mode if raw_mode in ("incremental", "append") else "replace"
                    pk = e.get("primary_key") or cfg.get("primary_key") or ""
                    publish_entry(con, e, mode, pk)
                insert_ledger_row(con, e, e["entry_key"], publication_id)
            set_commit_message(con, publication_id)
            hold_stage = cfg.get("hold_stage") or ""
            if hold_stage:
                if not cfg.get("test_fault_enabled") or not os.environ.get("ADS_DUCKLAKE_ENABLE_FAULT_INJECT") == "1":
                    raise RuntimeError("故障等待仅在显式测试开关下可用")
                if hold_stage != "sync_writing":
                    raise RuntimeError(f"未知写入故障等待阶段: {hold_stage}")
                hold_dir = Path(cfg.get("hold_dir") or "")
                if not str(hold_dir):
                    raise RuntimeError("故障等待缺少 hold_dir")
                hold_dir.mkdir(parents=True, exist_ok=True)
                marker = {
                    "stage": hold_stage,
                    "publicationId": publication_id,
                    "pid": os.getpid(),
                    "at": datetime.utcnow().isoformat() + "Z",
                    "entries": [
                        {
                            "table": e.get("table"),
                            "entryKey": e.get("entry_key"),
                            "candidateHash": e.get("candidate_hash"),
                        }
                        for e in entries
                    ],
                }
                tmp_marker = hold_dir / "hold.json.tmp"
                tmp_marker.write_text(json.dumps(marker, ensure_ascii=False), encoding="utf-8")
                os.replace(tmp_marker, hold_dir / "hold.json")
                # Hold while the real DuckLake transaction is uncommitted and
                # the data/ledger writes are already present in this process.
                while True:
                    time_module.sleep(1)
            if crash_point == "before_commit":
                # Abrupt exit while the DuckLake transaction is uncommitted.
                os._exit(EXIT_BEFORE_COMMIT)
            con.execute("COMMIT")
        except BaseException:
            try:
                con.execute("ROLLBACK")
            except Exception:
                pass
            raise
        if crash_point == "after_commit":
            # DuckLake is committed, but Go control-plane confirmation is not.
            os._exit(EXIT_AFTER_COMMIT)
        snapshot_id = resolve_snapshot_id(con, cfg, publication_id)
        if snapshot_id is None:
            raise RuntimeError("DuckLake 提交后无法按发布标识解析快照")
        tables = inspect_tables(con, snapshot_id, [e["table"] for e in entries])
        return {
            "action": cfg.get("command"),
            "reused": False,
            "snapshot_id": snapshot_id,
            "tables": tables,
        }
    finally:
        try:
            con.close()
        except Exception:
            pass


def do_resolve(cfg: dict) -> dict:
    con = connect_lake(cfg)
    try:
        publication_id = cfg["publication_id"]
        entry_keys = cfg.get("entry_keys") or []
        rows = ledger_rows_for(con, publication_id, entry_keys)
        snapshot_id = resolve_snapshot_id(con, cfg, publication_id)
        tables = {}
        if snapshot_id is not None and cfg.get("tables"):
            tables = inspect_tables(con, snapshot_id, cfg["tables"])
        return {
            "action": "resolve",
            "ledger_exists": bool(rows),
            "ledger_rows": rows or [],
            "snapshot_id": snapshot_id or 0,
            "tables": tables,
        }
    finally:
        con.close()


def do_inspect(cfg: dict) -> dict:
    con = connect_lake(cfg)
    try:
        snapshot_id = int(cfg["snapshot_id"])
        tables = inspect_tables(con, snapshot_id, cfg.get("tables") or [])
        return {"action": "inspect", "snapshot_id": snapshot_id, "tables": tables}
    finally:
        con.close()


def do_export(cfg: dict) -> dict:
    con = connect_lake(cfg)
    try:
        schema = cfg.get("schema") or "main"
        table = cfg["table"]
        snapshot_id = int(cfg["snapshot_id"])
        target = cfg["target_path"]
        Path(target).parent.mkdir(parents=True, exist_ok=True)
        qt = f"{LAKE}.{sql_ident(schema)}.{sql_ident(table)} AT (VERSION => {snapshot_id})"
        con.execute(
            f"COPY (SELECT * FROM {qt}) TO {sql_str(target)} (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        return {
            "action": "export",
            "snapshot_id": snapshot_id,
            "table": table,
            "target_path": target,
        }
    finally:
        con.close()


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: ducklake_runner.py <config.json>", file=sys.stderr)
        return 2
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        cfg = json.load(fh)
    cmd = cfg.get("command")
    try:
        if cmd in ("publish_sync", "publish_cdc", "publish_models"):
            result = do_publish(cfg)
        elif cmd == "resolve":
            result = do_resolve(cfg)
        elif cmd == "inspect":
            result = do_inspect(cfg)
        elif cmd == "export":
            result = do_export(cfg)
        else:
            raise RuntimeError(f"未知 DuckLake 执行命令: {cmd}")
        print("ADS_DUCKLAKE_RESULT " + json.dumps(result, ensure_ascii=False, default=str))
        return 0
    except ConflictError as exc:
        print(f"DUCKLAKE_CONFLICT: {exc}", file=sys.stderr)
        return EXIT_CONFLICT
    except Exception as exc:  # noqa: BLE001
        print(f"DUCKLAKE_ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
