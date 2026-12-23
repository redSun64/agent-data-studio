#!/usr/bin/env bash
# Negative test: duplicate primary key must fail unique tests and exit non-zero.
set -uo pipefail
rm -rf /tmp/ads-dbt-fail
cp -r /work /tmp/ads-dbt-fail
printf '1,2026-01-01,A,100,paid,2026-01-01 09:00\n' >> /tmp/ads-dbt-fail/seeds/orders.csv
cd /tmp/ads-dbt-fail
rm -rf target
set +e
dbt build --profiles-dir . --project-dir . > /tmp/dbt-fail.log 2>&1
rc=$?
set -e
cat /tmp/dbt-fail.log
echo "DUPLICATE_BUILD_EXIT=$rc"
if [ "$rc" -eq 0 ]; then
  echo "expected duplicate seed to fail unique test" >&2
  exit 1
fi
