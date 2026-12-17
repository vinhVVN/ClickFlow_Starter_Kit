#!/usr/bin/env bash
# Read-only checks. Exit nonzero on a missing required command or service.
set -euo pipefail
java -version
python3 --version
hadoop version
spark-submit --version
hdfs dfsadmin -report
yarn node -list -all
hdfs dfs -ls /clickflow
df -h
