#!/usr/bin/env bash
# Run only against the existing isolated CI fixture. No customer API requests.
set -euo pipefail

seconds="${MCP_SOAK_SECONDS:-600}"
[[ "$seconds" =~ ^[1-9][0-9]{0,5}$ ]] && ((seconds <= 259200)) || exit 64
sample() {
  docker exec mcp-ozon-ci sh -ec '
    awk "/^VmRSS:/ { print \$2 }" /proc/1/status
    ls /proc/1/fd | wc -l'
}
batch() {
  python3 scripts/mcp-session-load-smoke.py --clients 8 --mode local --calls 100 \
    | jq -e '.outcomes.successful == 8 and .requests.http_503 == 0
      and .sessions.delete_acknowledged == 8 and .latency_ms.p95 <= 100' >/dev/null
}
# Warm the allocator before comparing retained resources between batches.
batch
read -r rss_start fd_start <<<"$(sample | xargs)"
[[ "$rss_start" =~ ^[1-9][0-9]*$ && "$fd_start" =~ ^[1-9][0-9]*$ ]]
end=$((SECONDS + seconds))
batches=0
while ((SECONDS < end)); do
  batch
  batches=$((batches + 1))
  read -r rss fd <<<"$(sample | xargs)"
  [[ "$rss" =~ ^[1-9][0-9]*$ && "$fd" =~ ^[1-9][0-9]*$ ]]
  if ((rss > rss_start + 65536 || fd > fd_start + 32)); then
    echo "Resource budget exceeded: RSS ${rss_start}->${rss} KiB, descriptors ${fd_start}->${fd}" >&2
    exit 1
  fi
  if ((batches % 25 == 0)); then echo "batches=$batches rss_kib=$rss fd=$fd"; fi
done
echo "soak passed: seconds=$seconds batches=$batches"
