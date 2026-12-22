#!/usr/bin/env bash
# Local fixtures and synthetic data only. Use a dedicated local Spark installation.
set -euo pipefail
cd "$(dirname "$0")/.."
export TZ=UTC SPARK_LOCAL_IP=127.0.0.1
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
submit="${SPARK_HOME:+$SPARK_HOME/bin/}spark-submit"
deps=(--packages io.delta:delta-spark_2.12:3.3.2)
if [[ -n "${DELTA_JARS:-}" ]]; then deps=(--jars "$DELTA_JARS"); fi
python3 -m unittest discover -s tests -v
for script in verify_ana05_08 verify_ana05_08_scale; do
    "$submit" --master 'local[2]' --deploy-mode client --driver-memory 2g \
        --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false \
        --conf spark.eventLog.enabled=false --conf spark.hadoop.fs.defaultFS=file:/// \
        --conf spark.sql.catalogImplementation=in-memory \
        "${deps[@]}" "scripts/$script.py" --full
done
python3 scripts/audit_ana09_11.py
