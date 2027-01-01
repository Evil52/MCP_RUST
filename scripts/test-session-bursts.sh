#!/usr/bin/env bash
set -euo pipefail

curl -fsSL --retry 3 --max-time 90 \
  https://github.com/grafana/k6/releases/download/v2.4.0/k6-v2.4.0-linux-amd64.tar.gz \
  -o "$RUNNER_TEMP/k6.tar.gz"
echo "5a5ecf23529ccf93135bc7e5b0c1cd5126ecf5f2672e22eed1556a0ab74abb87  $RUNNER_TEMP/k6.tar.gz" \
  | sha256sum --check
tar -xzf "$RUNNER_TEMP/k6.tar.gz" -C "$RUNNER_TEMP"
export K6_NO_USAGE_REPORT=true
for clients in 10 100 1000; do
  fixture="$(docker run --detach --read-only --tmpfs /tmp:size=16m,mode=1777 \
    --cap-drop ALL --security-opt no-new-privileges=true --cpus 2 --memory 768m \
    --pids-limit 256 --stop-timeout 70 --publish 127.0.0.1::8787 \
    -e RUST_LOG=error -e MCP_ACTOR_ID=admin -e MCP_DEV_ALLOW_NON_LOOPBACK=true \
    -e MCP_MAX_SESSIONS=64 -e MCP_SESSION_IDLE_TIMEOUT_SECONDS=90 mcp-ozon:ci)"
  trap 'docker rm --force "$fixture" >/dev/null' EXIT
  address="$(docker port "$fixture" 8787/tcp)"
  curl -fsS --retry 6 --retry-all-errors --retry-delay 1 --max-time 3 "http://$address/readyz"
  MCP_LOAD_PORT="${address##*:}" MCP_LOAD_CLIENTS="$clients" \
    "$RUNNER_TEMP/k6-v2.4.0-linux-amd64/k6" run --quiet tests/load/mcp-sessions.js
  docker rm --force "$fixture" >/dev/null
  trap - EXIT
done
