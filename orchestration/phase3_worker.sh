#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source runtime/phase3.env
export CLICKFLOW_DRIVER_HOST="$(tailscale ip -4 | head -n 1)"
test -n "$CLICKFLOW_DRIVER_HOST"
exec "$CF_SPARK_PYTHON" -m orchestration.phase3_cosmetics "$@"
