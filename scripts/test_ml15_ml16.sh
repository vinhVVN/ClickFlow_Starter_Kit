#!/usr/bin/env bash
# Local fixtures only. Never silently skip a failed suite.
set -uo pipefail
cd "$(dirname "$0")/.."
PYTHON_BIN="${PYTHON_BIN:-python3}"
OUT="${ML_TEST_OUTPUT:-results/ml15_ml16/local}"
mkdir -p "$OUT"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_PYTHON="$PYTHON_BIN"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
failed=0
for pattern in test_ml15_dashboard.py test_epp_prefix.py test_epp_popularity.py test_epp_labels.py test_epp_split.py test_epp_train_readiness.py test_epp_tv3_handoff.py; do
  printf 'START %s\n' "$pattern"
  "$PYTHON_BIN" -B -m unittest discover -s tests/integration -p "$pattern" -v > "$OUT/${pattern%.py}.txt" 2>&1
  code=$?
  printf 'FINISH %s exit=%s\n' "$pattern" "$code"
  if [ "$code" -ne 0 ]; then failed=1; fi
done
exit "$failed"
