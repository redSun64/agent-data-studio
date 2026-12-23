#!/usr/bin/env bash
set -euo pipefail
dbt --version
rm -rf target
/usr/bin/time -v dbt build --profiles-dir . --project-dir . 2>&1
# Independent query of the mart via DuckDB Python adapter.
python3 - <<'PY'
import duckdb
con = duckdb.connect("target/ads.duckdb", read_only=True)
schema, table = con.execute("select table_schema, table_name from information_schema.tables where table_name = 'mart_store_sales'").fetchone()
rows = con.execute(f'select store, gmv, order_cnt from "{schema}"."{table}" order by store').fetchall()
print("MART_SCHEMA", schema, "MART_ROWS", rows)
assert rows == [("A", 175, 3)], rows
PY
