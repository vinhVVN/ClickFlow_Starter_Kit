#!/usr/bin/env bash
# Check anytime; install/rollback only at a safe Airflow task boundary.
set -euo pipefail
PATCH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODE="${1:-}"
case "$MODE" in
  --check|--install|--rollback) shift ;;
  *) echo "Usage: $0 {--check|--install|--rollback} [repo] [V3 backup path for rollback]" >&2; exit 2 ;;
esac
ROOT="$(cd "${1:-$HOME/ClickFlow_Starter_Kit}" && pwd)"
DEST="$ROOT/pipelines/silver_events/run_range.py"
HELPER="$ROOT/pipelines/silver_events/resume_v3_state.py"
SRC="$PATCH/pipelines/silver_events/run_range.py"
V3=ab4ef1ee3424c8d182383def7e752cf74ec508a165b9008ae298224e9dcdc03e
V31=3e579cea05127968bd1d765674119135b3f40472000ba86705184b6cb7f3a39f
V3HELPER=10b3981fd346094b861728018e9437e5cdf02e10df86eb5c9aebd98e72c5c560
hash_file() { sha256sum -- "$1" | cut -d' ' -f1; }
stop() { echo "STOP: $*" >&2; exit 2; }
check() {
    [[ -f "$DEST" && -f "$HELPER" && -f "$SRC" ]] || stop "Required V3 files missing."
    [[ "$(hash_file "$HELPER")" == "$V3HELPER" ]] || stop "resume_v3_state.py differs. Do not overwrite."
    [[ "$(hash_file "$SRC")" == "$V31" ]] || stop "V3.1 patch integrity check failed."
    ACTUAL="$(hash_file "$DEST")"
    [[ "$ACTUAL" == "$V3" || "$ACTUAL" == "$V31" ]] || stop "Live run_range.py differs: SHA256=$ACTUAL. Send diff; do not force."
    # No files created; no Spark import.
    python3 - "$SRC" "$HELPER" <<'PY'
import sys
from pathlib import Path
for path in sys.argv[1:]:
    compile(Path(path).read_bytes(), path, "exec")
PY
}
check
if [[ "$MODE" == --check ]]; then
    echo "V3_1_CHECK_OK live_sha256=$ACTUAL (read-only; no installation)"
    exit 0
fi
# Operator must pause both DAGs and confirm no queued/running writer before this.
# Same lock as orchestration/phase3_cosmetics.py; do not truncate lock file.
mkdir -p "$ROOT/runtime"
exec 9>>"$ROOT/runtime/phase3_writer.lock"
flock -n 9 || { echo "STOP: coordinator active; wait for task boundary. Nothing installed." >&2; exit 3; }
# Recheck after acquiring the lock.
check
if [[ "$MODE" == --install ]]; then
    if [[ "$ACTUAL" == "$V31" ]]; then
        echo "V3.1 already installed."
        exit 0
    fi
    BACKUP="$(mktemp -d "$ROOT/runtime/merge-v3-backup.XXXXXX")"
    cp -p -- "$DEST" "$BACKUP/run_range.py"
    INPUT="$SRC"
    echo "V3_BACKUP=$BACKUP/run_range.py"
else
    if [[ "$ACTUAL" == "$V3" ]]; then
        echo "V3 already installed."
        exit 0
    fi
    INPUT="${2:-}"
    [[ -n "$INPUT" && -f "$INPUT" ]] || stop "Pass exact V3_BACKUP file path."
    [[ "$(hash_file "$INPUT")" == "$V3" ]] || stop "Backup is not the exact V3 baseline."
fi
TMP="$(mktemp "$(dirname "$DEST")/.run_range.XXXXXX")"
trap 'rm -f -- "$TMP"' EXIT
cp -- "$INPUT" "$TMP"
chmod --reference="$DEST" "$TMP"
mv -f -- "$TMP" "$DEST"
if [[ "$MODE" == --install ]]; then
    echo "MERGE_V3_1_INSTALLED $DEST"
else
    echo "MERGE_V3_ROLLBACK_OK $DEST"
fi
