#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER=flink-jobmanager:8081
running=$(flink list --running --jobmanager "$JOBMANAGER")

for job in bars_1m spreads_1m features_10s; do
  if grep -q " : $job (RUNNING)" <<< "$running"; then
    echo "$job already running"
    continue
  fi
  flink run --detached --jobmanager "$JOBMANAGER" --python "/opt/flink/jobs/$job.py"
done
