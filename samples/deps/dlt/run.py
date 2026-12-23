#!/usr/bin/env python3
"""dlt paginated + incremental filesystem/Parquet sample (no external network)."""
import glob
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import dlt
import duckdb

ROWS = [
    {"id": 1, "store": "A", "amount": 100, "updated_at": "2026-01-01 09:00:00"},
    {"id": 2, "store": "A", "amount": 50, "updated_at": "2026-01-01 09:05:00"},
    {"id": 3, "store": "B", "amount": 90, "updated_at": "2026-01-01 09:05:00"},
    {"id": 4, "store": "A", "amount": 25, "updated_at": "2026-01-01 09:05:00"},
    {"id": 5, "store": "B", "amount": 10, "updated_at": "2026-01-01 09:06:00"},
    {"id": 6, "store": "A", "amount": 40, "updated_at": "2026-01-01 09:07:00"},
]
REQUESTS = []


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        page = int(qs.get("page", ["1"])[0])
        since = qs.get("updated_after", [""])[0]
        REQUESTS.append((page, since))
        if parsed.path == "/items":
            items = [r for r in ROWS if not since or r["updated_at"] > since]
            size = 2
            start = (page - 1) * size
            chunk = items[start : start + size]
            next_page = page + 1 if start + size < len(items) else None
            body = json.dumps({"items": chunk, "page": page, "next_page": next_page}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_response(404)
            self.end_headers()


def start_server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def make_resource(base_url):
    @dlt.resource(name="orders", primary_key="id", write_disposition="merge")
    def orders(updated_at=dlt.sources.incremental("updated_at", initial_value="2026-01-01 00:00:00")):
        page = 1
        since = updated_at.last_value or ""
        while True:
            url = f"{base_url}/items?page={page}&updated_after={urllib.parse.quote(since)}"
            with urllib.request.urlopen(url, timeout=5) as resp:
                data = json.loads(resp.read())
            yield data["items"]
            if not data.get("next_page"):
                break
            page = data["next_page"]

    return orders


def main():
    srv, base = start_server()
    lake = "file:///work/lake"
    pipeline = dlt.pipeline(
        pipeline_name="ads_orders_dlt",
        destination=dlt.destinations.filesystem(bucket_url=lake),
        dataset_name="ads_orders",
        pipelines_dir="/work/pipelines",
        dev_mode=False,
    )
    orders = make_resource(base)
    info1 = pipeline.run(orders, loader_file_format="parquet")
    print("RUN1_REQUESTS", REQUESTS[:])
    print("RUN1_LOAD_PACKAGES", [p.load_id for p in info1.load_packages])
    files1 = glob.glob("/work/lake/**/*.parquet", recursive=True)
    print("RUN1_FILES", len(files1))
    con = duckdb.connect()
    count1 = con.execute("select count(*) from read_parquet(?, union_by_name=true)", [files1]).fetchone()[0]
    print("RUN1_ROWS", count1)
    assert count1 == 6, count1

    ROWS.append({"id": 7, "store": "A", "amount": 70, "updated_at": "2026-01-01 09:10:00"})
    REQUESTS.clear()
    orders2 = make_resource(base)
    info2 = pipeline.run(orders2, loader_file_format="parquet")
    print("RUN2_REQUESTS", REQUESTS[:])
    print("RUN2_LOAD_PACKAGES", [p.load_id for p in info2.load_packages])
    files2 = glob.glob("/work/lake/**/*.parquet", recursive=True)
    count2 = con.execute("select count(*) from read_parquet(?, union_by_name=true)", [files2]).fetchone()[0]
    print("RUN2_ROWS", count2)
    assert count2 == 7, count2
    # Incremental run must fetch page 1 only and carry the previous timestamp cursor.
    assert REQUESTS[0][1] >= "2026-01-01 09:07:00", REQUESTS
    state_files = glob.glob("/work/pipelines/**/state.json", recursive=True)
    print("STATE_FILES", len(state_files), state_files[:1])
    assert state_files, "dlt state file missing"
    srv.shutdown()


if __name__ == "__main__":
    main()
