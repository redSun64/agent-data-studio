#!/usr/bin/env bash
set -eu
repo=$(cd "$(dirname "$0")/../.." && pwd)
dir=$(mktemp -d "${TMPDIR:-/tmp}/ads03.XXXXXXXX")
echo "Evidence: $dir"
cp "$repo/docker-compose.yml" "$repo"/scripts/dagster_review/{run_strict_03.py,midnight.py,run_with_clock.py,compose.s03.override.yml,check_03.py} "$dir/"
cd "$dir"
project=adsclock$(openssl rand -hex 5)
mkdir -p clock
export ADS_CLOCK_FILE="$PWD/clock/now.txt" STRICT03_OUT="$PWD/strict03"
export ADS_DAGSTER_INTERNAL_TOKEN=$(openssl rand -hex 24) TEST_DB_PASS=$(openssl rand -hex 16)
if [ "${1:-}" = midnight ]; then
    python3 -c 'import time; t=time.time();print(int((t+28800)//86400)*86400-28800-300,t)' >clock/now.txt
else
    python3 -c 'import time; t=time.time();print(int(t//3600)*3600-7500,t)' >clock/now.txt
fi
sed 's/${ADS_PORT:-8080}:8080/127.0.0.1::8080/g' docker-compose.yml >base-test.yml
dc(){ docker compose -p "$project" -f base-test.yml -f compose.s03.override.yml "$@"; }
trap 'dc down -v -t 5 >s03down.log 2>&1' EXIT
dc up --no-build --pull never -d >s03up.log 2>&1
export ADS_E2E_URL=http://$(dc port studio 8080) DAGSTER_GQL_URL=http://$(dc port dagster-webserver 3000)/graphql E2E_PG_CONTAINER=$(dc ps -q e2e-pg)
if [ "${1:-}" = midnight ]; then
    python3 -u midnight.py
    exit
fi
if [ "${1:-}" = recovery ]; then
    python3 -u run_strict_03.py --recovery
    exit
fi
args=()
if [ "${1:-}" = history ]; then
    export CODE_CONTAINER=$(dc ps -q dagster-code)
    args=(--history)
fi
python3 -u run_strict_03.py "${args[@]}" >s03.log 2>&1 && python3 check_03.py strict03/executions.csv >>s03.log 2>&1 || { tail -10 s03.log;exit 1; }
tail -5 s03.log
