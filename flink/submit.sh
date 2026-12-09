#!/usr/bin/env bash
set -euo pipefail
shopt -s nullglob

JOBMANAGER=${FLINK_JOBMANAGER:-flink-jobmanager:8081}
CHECKPOINTS=${FLINK_CHECKPOINTS:-/opt/flink/checkpoints}
RECORDS=$CHECKPOINTS/jobs
SAVEPOINTS=$CHECKPOINTS/savepoints

present_jobs() {
  flink list --all --jobmanager "$JOBMANAGER" \
    | sed -nE 's/^.* : ([0-9a-f]{32}) : (.+) \(([A-Z]+)\)$/\1 \2 \3/p' \
    | awk '$3 !~ /^(FINISHED|CANCELED|FAILED)$/ {print $1, $2}'
}

latest_restore_point() {
  local name=$1
  local directories=("$SAVEPOINTS/$name")
  local marker
  for marker in "$RECORDS/$name"/*; do
    directories+=("$CHECKPOINTS/$(basename "$marker")")
  done
  { find "${directories[@]}" -mindepth 2 -maxdepth 2 -name _metadata -printf '%T@ %h\n' 2> /dev/null || true; } \
    | sort -n | tail -n 1 | cut -d' ' -f2
}

submit() {
  local name=$1
  local restore_point=$2
  local arguments=(--detached --jobmanager "$JOBMANAGER")
  if [[ -n $restore_point ]]; then
    echo "$name restoring from $restore_point" >&2
    arguments+=(--fromSavepoint "$restore_point")
  fi
  local output
  output=$(flink run "${arguments[@]}" --python "/opt/flink/jobs/$name.py")
  echo "$output" >&2
  grep -oE 'JobID [0-9a-f]{32}' <<< "$output" | cut -d' ' -f2
}

prune() {
  local keep=" $* "
  local directory
  for directory in "$CHECKPOINTS"/*/; do
    local job_id
    job_id=$(basename "$directory")
    [[ $job_id =~ ^[0-9a-f]{32}$ ]] || continue
    [[ $keep == *" $job_id "* ]] && continue
    echo "pruning checkpoints of $job_id"
    rm -rf "$directory"
  done
  for directory in "$SAVEPOINTS"/*/*/; do
    [[ -f $directory/_metadata ]] || continue
    [[ $keep == *" ${directory%/} "* ]] && continue
    echo "pruning savepoint ${directory%/}"
    rm -rf "$directory"
  done
  local marker
  for marker in "$RECORDS"/*/*; do
    [[ $keep == *" $(basename "$marker") "* ]] && continue
    rm -f "$marker"
  done
}

present=$(present_jobs)
read -r -a keep <<< "$(awk '{print $1}' <<< "$present" | tr '\n' ' ')"

for job in bars_1m spreads_1m features_10s; do
  mkdir -p "$RECORDS/$job"
  restore_point=$(latest_restore_point "$job")
  if [[ -n $restore_point ]]; then
    keep+=("$(basename "$(dirname "$restore_point")")" "$restore_point")
  fi
  job_id=$(awk -v name="$job" '$2 == name {print $1}' <<< "$present")
  if [[ -n $job_id ]]; then
    echo "$job already present as $job_id"
  else
    job_id=$(submit "$job" "$restore_point")
  fi
  for present_id in $job_id; do
    touch "$RECORDS/$job/$present_id"
    keep+=("$present_id")
  done
done

prune "${keep[@]}"
