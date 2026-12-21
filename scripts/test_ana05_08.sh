#!/usr/bin/env bash
# Isolated local verification. Optional offline jars in DELTA_JARS (comma-separated).
set -euo pipefail
cd "$(dirname "$0")/.."
export TZ=UTC SPARK_LOCAL_IP=127.0.0.1
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
submit="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"
deps=(--packages io.delta:delta-spark_2.12:3.3.2)
if [[ -n "${DELTA_JARS:-}" ]]; then deps=(--jars "$DELTA_JARS"); fi
python -m unittest discover -s tests -v
for script in verify_ana04 verify_ana05_08 verify_ana05_08_edges verify_ana05_08_scale verify_ana08_window; do
    "$submit" --master 'local[2]' --driver-memory 2g --conf spark.ui.enabled=false \
        --conf spark.ui.showConsoleProgress=false "${deps[@]}" "scripts/$script.py"
done
python scripts/audit_ana05_08.py
