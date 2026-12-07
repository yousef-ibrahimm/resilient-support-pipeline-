cd "$(dirname "$0")/.."

prepare_tools() {
  if [ ! -f node_modules/tsx/dist/cli.mjs ]; then
    npm ci --no-audit --no-fund >&2
  fi
  npm run build -w common >&2
  mkdir -p runs
}

run_tool() {
  tool=$1
  shift
  node node_modules/tsx/dist/cli.mjs "tools/$tool.ts" "$@"
}

wait_for_ingest() {
  for attempt in $(seq 1 60); do
    if curl --fail --silent http://localhost:3000/health >/dev/null; then
      return
    fi
    sleep 1
  done
  printf '%s\n' 'Ingest did not become ready on port 3000.' >&2
  return 1
}
