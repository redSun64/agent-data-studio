#!/usr/bin/env bash
# Build a benchmark image that contains the real dbt-duckdb environment plus
# the Go cdcbench binary. Run from repository root.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
IMAGE="${1:-ads-cdcbench-dbt}"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT
docker run --rm -v "$ROOT":/src -w /src -v ads-gomod:/go/pkg/mod -v ads-gobuild:/root/.cache/go-build \
  golang:1.25-bookworm sh -c 'export PATH=/usr/local/go/bin:$PATH; CGO_ENABLED=1 go build -o /tmp/cdcbench ./cmd/cdcbench && cp /tmp/cdcbench /src/samples/deps/dbt-concurrent/cdcbench.bin'
docker build -f "$ROOT/samples/deps/dbt-concurrent/Dockerfile" -t "$IMAGE" "$ROOT"
rm -f "$ROOT/samples/deps/dbt-concurrent/cdcbench.bin"
