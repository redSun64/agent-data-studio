#!/usr/bin/env bash
# Backup the Agent Data Studio data directory (SQLite control plane + immutable
# Parquet versions + sync/model run artifacts) into a timestamped tarball.
#
# Usage: scripts/backup.sh [DATA_DIR] [OUT_FILE]
#   DATA_DIR defaults to /srv/ads-data (container /data volume)
#   OUT_FILE defaults to ./ads-backup-<UTC timestamp>.tar.gz
#
# For a hot SQLite snapshot while the service is running, also fetch
# GET /api/system/backup with an admin/local bearer token (when configured);
# this script uses SQLite's online .backup command when sqlite3 is available.
set -euo pipefail

DATA_DIR="${1:-/srv/ads-data}"
STAMP="$(date -u +%Y%m%d-%H%M%S)"
OUT="${2:-./ads-backup-${STAMP}.tar.gz}"

if [[ ! -d "$DATA_DIR" ]]; then
  echo "data dir not found: $DATA_DIR" >&2
  exit 1
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
cp -a "$DATA_DIR" "$TMP/data"

if command -v sqlite3 >/dev/null 2>&1 && [[ -f "$DATA_DIR/ads.db" ]]; then
  for db in ads.db workflows.db; do
    if [[ -f "$DATA_DIR/$db" ]]; then
      # Consistent online snapshot of the SQLite database.
      cp "$DATA_DIR/$db" "$TMP/data/$db.orig"
      sqlite3 "$DATA_DIR/$db" ".backup '$TMP/data/$db'"
      rm -f "$TMP/data/$db-wal" "$TMP/data/$db-shm" "$TMP/data/$db.orig"
    fi
  done
fi

tar -C "$TMP" -czf "$OUT" data
echo "backup written: $OUT"
