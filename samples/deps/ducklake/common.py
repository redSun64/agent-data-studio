#!/usr/bin/env python3
"""Shared helpers for the standalone DuckLake validation sample.

Only the files in samples/deps/ducklake are part of this validation. The
control-plane SQLite database here is intentionally independent from the Go
platform database and only simulates checkpoint/source-position bookkeeping.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
EXIT_BEFORE_COMMIT = 85
EXIT_AFTER_COMMIT = 86
DUCKLAKE_CATALOG = "lake"

CONTROL_SCHEMA = """
CREATE TABLE IF NOT EXISTS sync_batches (
  job_id TEXT NOT NULL,
  run_key TEXT NOT NULL,
  batch_key TEXT,
  status TEXT NOT NULL,
  source_watermark_start TEXT NOT NULL DEFAULT '',
  source_watermark_end TEXT NOT NULL DEFAULT '',
  definition_hash TEXT NOT NULL DEFAULT '',
  staging_dir TEXT NOT NULL DEFAULT '',
  staged_files_json TEXT NOT NULL DEFAULT '[]',
  manifest_json TEXT NOT NULL DEFAULT '{}',
  candidate_dir TEXT NOT NULL DEFAULT '',
  candidate_parquet TEXT NOT NULL DEFAULT '',
  candidate_db TEXT NOT NULL DEFAULT '',
  candidate_sha256 TEXT NOT NULL DEFAULT '',
  dbt_log_path TEXT NOT NULL DEFAULT '',
  raw_row_count INTEGER NOT NULL DEFAULT 0,
  model_row_count INTEGER NOT NULL DEFAULT 0,
  dlt_runs INTEGER NOT NULL DEFAULT 0,
  dbt_runs INTEGER NOT NULL DEFAULT 0,
  publish_commits INTEGER NOT NULL DEFAULT 0,
  ducklake_snapshot_id INTEGER,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  confirmed_at TEXT,
  PRIMARY KEY (job_id, run_key)
);
CREATE TABLE IF NOT EXISTS source_positions (
  job_id TEXT PRIMARY KEY,
  confirmed_watermark TEXT NOT NULL DEFAULT '',
  batch_key TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts TEXT NOT NULL,
  kind TEXT NOT NULL,
  job_id TEXT NOT NULL DEFAULT '',
  run_key TEXT NOT NULL DEFAULT '',
  batch_key TEXT NOT NULL DEFAULT '',
  detail TEXT NOT NULL DEFAULT ''
);
"""


@dataclass
class Layout:
    workdir: Path
    control_db: Path
    lake_catalog: Path
    lake_data: Path
    batches_dir: Path


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def resolve_workdir(value: str | None = None) -> Path:
    raw = value or os.environ.get("DUCKLAKE_WORKDIR") or str(ROOT / "work")
    return Path(raw).expanduser().resolve()


def ensure_layout(workdir: Path) -> Layout:
    workdir = workdir.resolve()
    lay = Layout(
        workdir=workdir,
        control_db=workdir / "control" / "checkpoint.sqlite",
        lake_catalog=workdir / "ducklake" / "catalog.sqlite",
        lake_data=workdir / "ducklake" / "data",
        batches_dir=workdir / "batches",
    )
    for d in (lay.control_db.parent, lay.lake_catalog.parent, lay.lake_data, lay.batches_dir):
        d.mkdir(parents=True, exist_ok=True)
    return lay


def open_control(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path), timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    con.executescript(CONTROL_SCHEMA)
    con.commit()
    return con


def record_event(con: sqlite3.Connection, kind: str, *, job_id: str = "", run_key: str = "", batch_key: str = "", detail: Any = "") -> None:
    if not isinstance(detail, str):
        detail = json.dumps(detail, ensure_ascii=False, sort_keys=True)
    con.execute(
        "INSERT INTO events(ts, kind, job_id, run_key, batch_key, detail) VALUES (?,?,?,?,?,?)",
        (now_iso(), kind, job_id, run_key, batch_key or "", detail),
    )
    con.commit()


def get_batch(con: sqlite3.Connection, job_id: str, run_key: str) -> sqlite3.Row | None:
    return con.execute(
        "SELECT * FROM sync_batches WHERE job_id=? AND run_key=?", (job_id, run_key)
    ).fetchone()


def get_position(con: sqlite3.Connection, job_id: str) -> sqlite3.Row | None:
    return con.execute("SELECT * FROM source_positions WHERE job_id=?", (job_id,)).fetchone()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def compute_definition_hash(dbt_dir: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(dbt_dir.rglob("*")):
        if not p.is_file() or "__pycache__" in p.parts:
            continue
        rel = p.relative_to(dbt_dir).as_posix()
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update(p.read_bytes())
        h.update(b"\0")
    return h.hexdigest()


def compute_batch_key(job_id: str, run_key: str, wm_start: str, wm_end: str, definition_hash: str) -> str:
    material = "|".join([job_id, run_key, wm_start, wm_end, definition_hash])
    return "bk_" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]


def sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def sql_ident(value: str) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def connect_lake(catalog: Path, data_dir: Path):
    """Open an in-memory DuckDB coordinator attached to a SQLite DuckLake."""
    import duckdb

    con = duckdb.connect()
    con.execute("LOAD ducklake")
    try:
        con.execute("LOAD sqlite")
    except Exception:
        # DuckLake may load its metadata backend itself; ATTACH below remains
        # authoritative and fails loudly if the catalog backend is unavailable.
        pass
    conn_str = "ducklake:sqlite:" + str(catalog)
    dat = sql_str(str(data_dir).rstrip("/") + "/")
    # DATA_INLINING_ROW_LIMIT 0 forces all rows into local Parquet data files.
    con.execute(
        f"ATTACH {sql_str(conn_str)} AS {DUCKLAKE_CATALOG} "
        f"(DATA_PATH {dat}, DATA_INLINING_ROW_LIMIT 0)"
    )
    return con


def ensure_lake_tables(con) -> None:
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DUCKLAKE_CATALOG}.main.raw_orders (
          order_id BIGINT,
          order_date DATE,
          store VARCHAR,
          amount BIGINT,
          status VARCHAR,
          updated_at TIMESTAMP
        )
        """
    )
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DUCKLAKE_CATALOG}.main.mart_store_sales (
          store VARCHAR,
          gmv BIGINT,
          order_cnt BIGINT
        )
        """
    )
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DUCKLAKE_CATALOG}.main.publish_ledger (
          batch_key VARCHAR,
          run_key VARCHAR,
          job_id VARCHAR,
          watermark_start VARCHAR,
          watermark_end VARCHAR,
          raw_row_count BIGINT,
          model_row_count BIGINT,
          definition_hash VARCHAR,
          published_at VARCHAR
        )
        """
    )


def query_dicts(con, sql: str, params: tuple | list = ()) -> list[dict[str, Any]]:
    cur = con.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def fetch_ledger(con, *, batch_key: str | None = None, run_key: str | None = None, job_id: str | None = None) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if batch_key is not None:
        clauses.append("batch_key=?")
        params.append(batch_key)
    if run_key is not None:
        clauses.append("run_key=?")
        params.append(run_key)
    if job_id is not None:
        clauses.append("job_id=?")
        params.append(job_id)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = (
        "SELECT batch_key, run_key, job_id, watermark_start, watermark_end, "
        "raw_row_count, model_row_count, definition_hash, published_at "
        f"FROM {DUCKLAKE_CATALOG}.main.publish_ledger{where} ORDER BY published_at, batch_key"
    )
    return query_dicts(con, sql, params)


def latest_snapshot_id(catalog: Path) -> int | None:
    # Use a read-write connection so SQLite can recover a hot journal left by
    # an abruptly terminated writer before returning committed state.
    con = sqlite3.connect(str(catalog), timeout=30)
    try:
        con.execute("PRAGMA busy_timeout=30000")
        row = con.execute(
            "SELECT max(snapshot_id) FROM ducklake_snapshot"
        ).fetchone()
        if not row or row[0] is None:
            return None
        return int(row[0])
    except sqlite3.OperationalError:
        return None
    finally:
        con.close()


def snapshot_ids(catalog: Path) -> list[int]:
    con = sqlite3.connect(str(catalog), timeout=30)
    try:
        con.execute("PRAGMA busy_timeout=30000")
        rows = con.execute("SELECT snapshot_id FROM ducklake_snapshot ORDER BY snapshot_id").fetchall()
        return [int(r[0]) for r in rows]
    except sqlite3.OperationalError:
        return []
    finally:
        con.close()


def pg_env() -> dict[str, str]:
    return {
        "host": os.environ.get("PGHOST", "postgres"),
        "port": os.environ.get("PGPORT", "5432"),
        "dbname": os.environ.get("PGDATABASE", "ads_ducklake"),
        "user": os.environ.get("PGUSER", "ads"),
        "password": os.environ.get("PGPASSWORD", "ads_fixture_pw"),
    }


def pg_connect():
    import psycopg2

    cfg = pg_env()
    return psycopg2.connect(
        host=cfg["host"],
        port=int(cfg["port"]),
        dbname=cfg["dbname"],
        user=cfg["user"],
        password=cfg["password"],
        connect_timeout=3,
    )


def apply_sql_file(path: Path) -> None:
    sql = path.read_text(encoding="utf-8")
    con = pg_connect()
    try:
        con.autocommit = True
        with con.cursor() as cur:
            cur.execute(sql)
    finally:
        con.close()


def read_sql_file(path: Path) -> str:
    return path.read_text(encoding="utf-8")
