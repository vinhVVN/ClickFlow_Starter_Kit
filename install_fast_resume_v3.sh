#!/usr/bin/env bash
# Apply only after pausing both DAGs and ensuring no old writer runs.
set -euo pipefail
PATCH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${1:-$HOME/ClickFlow_Starter_Kit}" && pwd)"
DEST="$ROOT/pipelines/silver_events"
SRC="$PATCH/pipelines/silver_events"
V2=4589b9ba7ae018b19ba73c845d62acfd4005d9ab62aa0bcd80f8200f204c79a3
V3="$(sha256sum "$SRC/run_range.py" | cut -d' ' -f1)"
ACTUAL="$(sha256sum "$DEST/run_range.py" | cut -d' ' -f1)"
if [[ "$ACTUAL" != "$V2" && "$ACTUAL" != "$V3" ]]; then
  echo "STOP: run_range.py differs from the supported V2. Do not overwrite." >&2
  echo "Existing SHA256=$ACTUAL" >&2
  exit 2
fi
if [[ -f "$DEST/resume_v3_state.py" ]] && ! cmp -s "$DEST/resume_v3_state.py" "$SRC/resume_v3_state.py"; then
  echo "STOP: helper name conflict." >&2
  exit 2
fi
# Compile without importing cluster dependencies or starting Spark.
python3 -m py_compile "$SRC/run_range.py" "$SRC/resume_v3_state.py"
mkdir -p "$ROOT/runtime"
# Lock used by the existing coordinator on this host; also stop writers on all other hosts.
exec 9>"$ROOT/runtime/phase3_writer.lock"
flock -n 9 || { echo "STOP: active local coordinator" >&2; exit 3; }
if [[ "$ACTUAL" == "$V3" ]]; then
  cmp -s "$DEST/resume_v3_state.py" "$SRC/resume_v3_state.py" || { echo "STOP: helper missing" >&2; exit 2; }
  echo "V3 already installed."
  exit 0
fi
BACKUP="$(mktemp -d "$ROOT/runtime/fast-resume-v2.XXXXXX")"
cp -p "$DEST/run_range.py" "$BACKUP/run_range.py"
echo "V2_BACKUP=$BACKUP/run_range.py"
# Install helper first; swap runner atomically.
install -m 0644 "$SRC/resume_v3_state.py" "$DEST/resume_v3_state.py"
TMP="$(mktemp "$DEST/.run_range.XXXXXX")"
trap 'rm -f "$TMP"' EXIT
install -m 0644 "$SRC/run_range.py" "$TMP"
mv -f "$TMP" "$DEST/run_range.py"
echo "FAST_RESUME_V3_INSTALLED $DEST/run_range.py"
