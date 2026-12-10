#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  echo "usage: $0 RUN_ID TARGET_EVENTS_PER_SECOND MAX_OFFSETS_PER_TRIGGER TRIGGER_INTERVAL" >&2
  exit 2
fi

run_id="$1"
target_rate="$2"
max_offsets="$3"
trigger_interval="$4"
if [[ ! "$run_id" =~ ^[A-Za-z0-9_-]{1,40}$ ]]; then
  echo "run ID must contain only letters, digits, underscores, and hyphens" >&2
  exit 2
fi
if [[ "$target_rate" != "25" && "$target_rate" != "50" && "$target_rate" != "200" && "$target_rate" != "1000" && "$target_rate" != "2000" ]]; then
  echo "target rate must be 25, 50, 200, 1000, or 2000 events/s" >&2
  exit 2
fi
if [[ ! "$max_offsets" =~ ^[0-9]+$ || "$max_offsets" -le 0 ]]; then
  echo "max offsets must be a positive integer" >&2
  exit 2
fi
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$repo_root"
if [[ -n "${PYTHON:-}" ]]; then
  python_bin="$PYTHON"
elif [[ -x "$HOME/.venvs/dataforge-m7-py311/bin/python" ]]; then
  python_bin="$HOME/.venvs/dataforge-m7-py311/bin/python"
else
  python_bin="python3"
fi
trigger_interval="$("$python_bin" -c 'import sys; from labs.streaming_cdc.latency import normalize_trigger_interval; print(normalize_trigger_interval(sys.argv[1]))' "$trigger_interval")"

prefix="m7-${run_id}"
visibility_file="labs/streaming_cdc/_state/${run_id}-visibility.jsonl"
container_visibility="/workspace/labs/streaming_cdc/_state/${run_id}-visibility.jsonl"
receipt="docs/evidence/m7/${run_id}.json"
samples="docs/evidence/m7/${run_id}-latency.jsonl.gz"
lag_samples="docs/evidence/m7/${run_id}-lag.json"
mkdir -p labs/streaming_cdc/_state docs/evidence/m7
if [[ -e "$visibility_file" || -e "$receipt" || -e "$samples" || -e "$lag_samples" ]]; then
  echo "refusing to overwrite evidence for run ${run_id}" >&2
  exit 2
fi

export DATAFORGE_W8_MAX_OFFSETS_PER_TRIGGER="$max_offsets"
export DATAFORGE_W8_TRIGGER_INTERVAL="$trigger_interval"
export DATAFORGE_W8_WATERMARK_DURATION="10 minutes"
export DATAFORGE_W8_ORDER_TOPIC_PARTITIONS="${M7_ORDER_TOPIC_PARTITIONS:-3}"
export DATAFORGE_W8_STARTUP_BUDGET_SEC="${DATAFORGE_W8_STARTUP_BUDGET_SEC:-900}"
export DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC="${DATAFORGE_W8_STARTUP_COMPONENT_WAIT_SEC:-600}"
export DATAFORGE_W8_LATENCY_ORDER_PREFIX="$prefix"
export DATAFORGE_W8_LATENCY_RECEIPT="$container_visibility"

stack_attempted=0
teardown() {
  if [[ "$stack_attempted" -eq 1 ]]; then
    "$python_bin" -m labs.streaming_cdc.cli down
  fi
}
trap teardown EXIT

"$python_bin" -m labs.streaming_cdc.cli up
stack_attempted=1
batch_size="$((target_rate / 2))"
if [[ "$batch_size" -lt 1 ]]; then
  batch_size=1
fi
"$python_bin" -m labs.streaming_cdc.latency run \
  --run-id "$run_id" \
  --order-prefix "$prefix" \
  --target-rate "$target_rate" \
  --warmup-seconds 60 \
  --measurement-seconds 300 \
  --batch-size "$batch_size" \
  --visibility-file "$visibility_file" \
  --receipt "$receipt" \
  --samples "$samples" \
  --lag-samples "$lag_samples"
"$python_bin" -m labs.streaming_cdc.cli down
stack_attempted=0
trap - EXIT
printf 'Latency receipt: %s\n' "$receipt"
