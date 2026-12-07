#!/bin/sh
set -eu
. "$(dirname "$0")/demo-common.sh"

prepare_tools
wait_for_ingest

printf '%s\n' 'Warming Ollama and checking for a reply'
warm_run=$(run_tool loadgen --count 1 --escalate-ratio 0)
warm_summary=$(run_tool verify "$warm_run" --wait)
if ! printf '%s\n' "$warm_summary" | grep -q '^replied: 1$'; then
  printf 'Warmup did not produce a reply.\n%s\n' "$warm_summary" >&2
  exit 1
fi

run_file=$(mktemp)
worker_killed=0
cleanup() {
  status=$?
  trap - EXIT
  rm -f "$run_file"
  if [ "$worker_killed" -eq 1 ]; then
    docker compose start ai-worker || status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

run_tool loadgen --count 200 >"$run_file" &
load_pid=$!
sleep 5
printf '\n%s\n\n' '=== SIGKILL ai-worker during load ==='
worker_killed=1
docker compose kill --signal SIGKILL ai-worker
sleep 10
docker compose start ai-worker
worker_killed=0

wait "$load_pid"
run_id=$(cat "$run_file")
printf 'Run ID %s\n' "$run_id"
run_tool verify "$run_id" --wait
