#!/usr/bin/env python3
"""Real dlt raw sync: local PostgreSQL fixture -> staged Parquet files.

This mirrors the platform's dlt_runner.py (filesystem destination, Parquet,
merge resource with a primary key), but stays inside the DuckLake sample and
only connects to the local synthetic PostgreSQL fixture.
"""
from __future__ import annotations

import json
import os
import sys

import dlt
import sqlalchemy
from sqlalchemy import create_engine, text


def quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: dlt_sync.py <config.json>", file=sys.stderr)
        return 2
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    password = os.environ.get("PGPASSWORD", "")
    url = sqlalchemy.engine.URL.create(
        "postgresql+psycopg2",
        username=cfg.get("user") or os.environ.get("PGUSER", "ads"),
        password=password,
        host=cfg.get("host") or os.environ.get("PGHOST", "postgres"),
        port=int(cfg.get("port") or os.environ.get("PGPORT", "5432")),
        database=cfg.get("database") or os.environ.get("PGDATABASE", "ads_ducklake"),
    )
    engine = create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 5})

    schema = cfg.get("source_schema") or "public"
    table = cfg["source_table"]
    pk = cfg.get("primary_key") or "order_id"
    resource_name = cfg.get("resource_name") or table
    state = {"rows_yielded": 0}

    @dlt.resource(name=resource_name, primary_key=pk, write_disposition="merge")
    def rows():
        stmt_text = (
            f"SELECT * FROM {quote_ident(schema)}.{quote_ident(table)} "
            f"ORDER BY {quote_ident(pk)} ASC"
        )
        with engine.connect().execution_options(stream_results=True) as conn:
            result = conn.execute(text(stmt_text))
            while True:
                chunk = result.fetchmany(1000)
                if not chunk:
                    break
                for row in chunk:
                    state["rows_yielded"] += 1
                    yield dict(row._mapping)

    pipeline = dlt.pipeline(
        pipeline_name=cfg["pipeline_name"],
        destination=dlt.destinations.filesystem(bucket_url=cfg["bucket_url"]),
        dataset_name=cfg.get("dataset_name") or "data",
        pipelines_dir=cfg["pipelines_dir"],
        dev_mode=False,
        full_refresh=False,
    )
    info = pipeline.run(rows(), loader_file_format="parquet")
    packages = []
    for pkg in (info.load_packages or []):
        packages.append(
            {
                "load_id": getattr(pkg, "load_id", ""),
                "state": str(getattr(pkg, "state", "")),
            }
        )
    state_dir = os.path.join(cfg["pipelines_dir"], cfg["pipeline_name"])
    state_files = []
    for base, _dirs, files in os.walk(state_dir):
        for name in files:
            if name.endswith(".json"):
                state_files.append(os.path.join(base, name))
    result = {
        "load_packages": packages,
        "rows_yielded": state["rows_yielded"],
        "dataset_name": cfg.get("dataset_name") or "data",
        "pipeline_name": cfg["pipeline_name"],
        "state_path": os.path.join(state_dir, "state.json"),
        "state_files": sorted(state_files),
    }
    print("ADS_DLT_RESULT " + json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"DLT_SYNC_ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
