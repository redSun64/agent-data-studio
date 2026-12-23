#!/usr/bin/env python3
"""dlt runner for Agent Data Studio (full + watermark incremental, Parquet).

Configuration is passed as a JSON file; secrets are only read from environment.
"""
import json
import os
import sys

import dlt
import sqlalchemy
from sqlalchemy import create_engine, text


def qi(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: dlt_runner.py <config.json>", file=sys.stderr)
        return 2
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    password = os.environ.get("ADS_PG_PASSWORD", "")
    url = sqlalchemy.engine.URL.create(
        "postgresql+psycopg2",
        username=cfg["username"],
        password=password,
        host=cfg["host"],
        port=int(cfg["port"]),
        database=cfg["database"],
    )
    engine = create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 5})

    schema = cfg.get("source_schema") or "public"
    table = cfg["source_table"]
    pk = cfg["primary_key"]
    cursor = cfg.get("cursor_field") or ""
    mode = cfg.get("mode") or "incremental"
    watermark = cfg.get("watermark") or ""

    state = {"rows_yielded": 0}

    @dlt.resource(name=cfg.get("resource_name") or table, primary_key=pk, write_disposition="merge")
    def rows():
        params = {}
        if mode == "incremental" and cursor and watermark:
            stmt_text = (
                f"SELECT * FROM {qi(schema)}.{qi(table)} "
                f"WHERE {qi(cursor)} >= :ads_watermark "
                f"ORDER BY {qi(cursor)} ASC, {qi(pk)} ASC"
            )
            params["ads_watermark"] = watermark
        else:
            stmt_text = f"SELECT * FROM {qi(schema)}.{qi(table)} ORDER BY {qi(pk)} ASC"
        with engine.connect().execution_options(stream_results=True) as conn:
            result = conn.execute(text(stmt_text), params)
            while True:
                chunk = result.fetchmany(1000)
                if not chunk:
                    break
                for row in chunk:
                    state["rows_yielded"] += 1
                    yield dict(row._mapping)

    bucket_url = cfg["bucket_url"]
    dataset_name = cfg.get("dataset_name") or "data"
    pipeline = dlt.pipeline(
        pipeline_name=cfg["pipeline_name"],
        destination=dlt.destinations.filesystem(bucket_url=bucket_url),
        dataset_name=dataset_name,
        pipelines_dir=cfg["pipelines_dir"],
        dev_mode=False,
        full_refresh=False,
    )
    info = pipeline.run(rows(), loader_file_format="parquet")
    packages = []
    for pkg in (info.load_packages or []):
        packages.append({"load_id": getattr(pkg, "load_id", ""), "state": str(getattr(pkg, "state", ""))})
    result = {
        "load_packages": packages,
        "rows_yielded": state["rows_yielded"],
        "dataset_name": dataset_name,
        "pipeline_name": cfg["pipeline_name"],
        "state_path": os.path.join(cfg["pipelines_dir"], cfg["pipeline_name"], "state.json"),
    }
    print("ADS_DLT_RESULT " + json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"DLT_RUNNER_ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
