#!/usr/bin/env bash
set -euo pipefail

docker run --detach \
  --name mcp-ozon-ci \
  --read-only \
  --tmpfs /tmp:size=16m,mode=1777 \
  --cap-drop ALL \
  --security-opt no-new-privileges=true \
  --memory 768m \
  --cpus 2.0 \
  --pids-limit 256 \
  --stop-timeout 70 \
  --env MCP_ACTOR_ID=admin \
  --env MCP_DEV_ALLOW_NON_LOOPBACK=true \
  --env MCP_MAX_SESSIONS=8 \
  --env MCP_SESSION_IDLE_TIMEOUT_SECONDS=90 \
  --publish 127.0.0.1:8787:8787 \
  mcp-ozon:ci

cleanup() {
  local status=$?
  docker logs mcp-ozon-ci || status=1
  docker rm --force mcp-ozon-ci >/dev/null || status=1
  exit "$status"
}
trap cleanup EXIT

wait_for_ready() {
  for attempt in $(seq 1 30); do
    if curl --max-time 2 --fail --silent --show-error http://127.0.0.1:8787/readyz; then
      break
    fi
    if [[ "$attempt" == "30" ]]; then
      echo "Container did not become healthy." >&2
      exit 1
    fi
    sleep 1
  done
}
wait_for_ready

test "$(docker inspect --format '{{.Config.User}}' mcp-ozon-ci)" = "mcp"
test "$(docker inspect --format '{{.HostConfig.ReadonlyRootfs}}' mcp-ozon-ci)" = "true"
test "$(docker inspect --format '{{join .HostConfig.CapDrop ","}}' mcp-ozon-ci)" = "ALL"
docker inspect --format '{{join .HostConfig.SecurityOpt ","}}' mcp-ozon-ci \
  | grep --fixed-strings 'no-new-privileges=true'

# Exercise the optimized release binary without marketplace access.
# The harness exposes only schema listing and the process-local
# list_members tool, then proves controlled overload and recovery.
python3 scripts/mcp-session-load-smoke.py \
  --url http://127.0.0.1:8787/mcp \
  --mode local --ci-budget \
  --clients 8 \
  --calls 5 \
  --timeout-seconds 10 | tee "$RUNNER_TEMP/local.json"
python3 scripts/mcp-session-load-smoke.py \
  --url http://127.0.0.1:8787/mcp \
  --mode schema --ci-budget \
  --clients 32 \
  --calls 3 \
  --timeout-seconds 10 \
  --expect-overload | tee "$RUNNER_TEMP/schema.json"
{
  echo '### MCP performance (successful requests only)'
  echo '| Mode | Completed | 503 | p95 / limit (ms) | p99 / limit (ms) |'
  echo '| --- | --- | --- | --- | --- |'
  jq -r '"| \(.mode) | \(.outcomes.successful)/\(.clients) | \(.requests.http_503) | \(.budget.p95_ms) / \(.budget.max_p95_ms) | \(.budget.p99_ms) / \(.budget.max_p99_ms) |"' \
    "$RUNNER_TEMP/local.json" "$RUNNER_TEMP/schema.json"
} >> "$GITHUB_STEP_SUMMARY"

curl --fail --silent --show-error http://127.0.0.1:8787/metrics \
  | grep '^mcp_http_' >/dev/null
# A session issued by the previous process must never be accepted again.
endpoint=http://127.0.0.1:8787/mcp
rpc=(curl --silent --show-error --max-time 5
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream'
  -H 'MCP-Protocol-Version: 2025-06-18')
stale="$("${rpc[@]}" --fail --dump-header - --output /dev/null \
  --data '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"restart","version":"1"}}}' \
  "$endpoint" | tr -d '\r' | awk 'tolower($1)=="mcp-session-id:" {print $2}')"
[[ "$stale" =~ ^[A-Za-z0-9_-]{1,256}$ ]]
docker stop --timeout 70 mcp-ozon-ci
test "$(docker inspect --format '{{.State.ExitCode}}' mcp-ozon-ci)" = 0
docker start mcp-ozon-ci
wait_for_ready
code="$("${rpc[@]}" --output /dev/null --write-out '%{http_code}' \
  -H "Mcp-Session-Id: $stale" --data '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' "$endpoint")"
test "$code" = 404
python3 scripts/mcp-session-load-smoke.py --mode local --clients 1 --calls 1
if [[ "$GITHUB_EVENT_NAME" == pull_request ]]; then
  MCP_SOAK_SECONDS=90 bash tests/load/soak.sh
else
  bash tests/load/soak.sh
fi
