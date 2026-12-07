#!/bin/sh
set -eu
. "$(dirname "$0")/demo-common.sh"

mode=${1:-}
case "$mode" in
  retries|outage) ;;
  *) printf 'Usage: %s retries|outage\n' "$0" >&2; exit 1 ;;
esac
prepare_tools
wait_for_ingest

worker_overridden=0
ollama_stopped=0
override=
cleanup() {
  status=$?
  trap - EXIT
  if [ "$worker_overridden" -eq 1 ]; then
    docker compose up -d --no-deps ai-worker || status=1
  fi
  if [ "$ollama_stopped" -eq 1 ]; then
    docker compose start ollama || status=1
  fi
  if [ -n "$override" ]; then rm -f "$override"; fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [ "$mode" = retries ]; then
  override=$(mktemp runs/.faults-XXXXXX)
  cat >"$override" <<'YAML'
services:
  ai-worker:
    environment:
      FAIL_RATE: "0.3"
YAML
  worker_overridden=1
  docker compose -f docker-compose.yml -f "$override" up -d --no-deps --force-recreate ai-worker
  run_id=$(run_tool loadgen --count 30)
  printf 'Run ID %s\n' "$run_id"
  printf '%s\n' 'Jaeger retries: http://localhost:16686/search?service=ai-worker&operation=worker.process'
else
  printf '%s\n' '=== Stopping Ollama for the outage demo ==='
  ollama_stopped=1
  docker compose stop ollama
  run_id=$(run_tool loadgen --count 20)
  printf 'Run ID %s\n' "$run_id"
  sleep 60
  docker compose start ollama
  ollama_stopped=0

  # Let the original deliveries settle before listing the dead letters for replay.
  snapshot="runs/$run_id.before-replay.txt"
  run_tool verify "$run_id" --wait >"$snapshot" || [ "$?" -eq 1 ]
  grep -q '^sent: ' "$snapshot"
  dlq_file="runs/$run_id.dlq.jsonl"
  run_tool dlq list >"$dlq_file"
  cat "$dlq_file"
  entries=$(node -e '
    const fs = require("node:fs");
    const ids = new Set(JSON.parse(fs.readFileSync(process.argv[1], "utf8")).ids);
    for (const line of fs.readFileSync(process.argv[2], "utf8").split("\n").filter(Boolean)) {
      const entry = JSON.parse(line);
      if (ids.has(entry.id)) console.log(entry.seq);
    }
  ' "runs/$run_id.json" "$dlq_file")
  for seq in $entries; do
    run_tool dlq replay "$seq"
  done
fi

run_tool verify "$run_id" --wait
