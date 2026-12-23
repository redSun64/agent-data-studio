#!/usr/bin/env bash
# Restore an Agent Data Studio backup tarball produced by scripts/backup.sh.
#
# Usage: scripts/restore.sh <BACKUP.tar.gz> <TARGET_DATA_DIR>
# Stop the service before restoring. The target directory must not exist or be
# empty to avoid overwriting unrelated data.
set -euo pipefail

BACKUP="${1:?usage: scripts/restore.sh <backup.tar.gz> <target-data-dir>}"
TARGET="${2:?usage: scripts/restore.sh <backup.tar.gz> <target-data-dir>}"

if [[ -e "$TARGET" && -n "$(ls -A "$TARGET" 2>/dev/null || true)" ]]; then
  echo "target data directory must be empty: $TARGET" >&2
  exit 1
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
tar -C "$TMP" -xzf "$BACKUP"
if [[ ! -d "$TMP/data" ]]; then
  echo "invalid backup archive: missing data/" >&2
  exit 1
fi
mkdir -p "$TARGET"
cp -a "$TMP/data/." "$TARGET/"
chown -R 10001:10001 "$TARGET" 2>/dev/null || true
echo "restored into $TARGET"
