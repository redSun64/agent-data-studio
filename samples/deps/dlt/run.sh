#!/usr/bin/env bash
set -euo pipefail
rm -rf /work/lake /work/pipelines
dlt --version
/usr/bin/time -v python3 /work/run.py 2>&1
