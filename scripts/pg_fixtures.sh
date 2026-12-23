#!/usr/bin/env bash
set -euo pipefail
# Apply PostgreSQL fixture scripts without embedding credentials.
# Usage: DATABASE_URL='postgresql://user:pass@host:5432/db' scripts/pg_fixtures.sh init|append|inject_duplicate|fix_duplicate|late_same_watermark_low_pk
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STEP="${1:-init}"
case "$STEP" in
  init) SQL="$ROOT/fixtures/postgres/init.sql" ;;
  append) SQL="$ROOT/fixtures/postgres/append.sql" ;;
  inject_duplicate) SQL="$ROOT/fixtures/postgres/inject_duplicate.sql" ;;
  fix_duplicate) SQL="$ROOT/fixtures/postgres/fix_duplicate.sql" ;;
  late_same_watermark_low_pk) SQL="$ROOT/fixtures/postgres/late_same_watermark_low_pk.sql" ;;
  *) echo "unknown step: $STEP" >&2; exit 2 ;;
esac
if [ -z "${DATABASE_URL:-}" ]; then
  echo "DATABASE_URL is required" >&2
  exit 2
fi
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f "$SQL"
