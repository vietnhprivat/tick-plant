#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER=${FLINK_JOBMANAGER:-flink-jobmanager:8081}
SAVEPOINTS=${FLINK_CHECKPOINTS:-/opt/flink/checkpoints}/savepoints

if ! curl -sf "http://$JOBMANAGER/overview" > /dev/null; then
  echo "Flink is not running"
  exit 0
fi

running=$(flink list --running --jobmanager "$JOBMANAGER" \
  | sed -nE 's/^.* : ([0-9a-f]{32}) : (.+) \(RUNNING\)$/\1 \2/p')

while read -r job_id name; do
  [[ -n $job_id ]] || continue
  echo "stopping $name ($job_id) with a savepoint"
  flink stop --jobmanager "$JOBMANAGER" --savepointPath "file://$SAVEPOINTS/$name" "$job_id" \
    || echo "savepoint failed for $name, retained checkpoints remain" >&2
done <<< "$running"
