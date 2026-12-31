#!/usr/bin/env bash
# Run only against the existing isolated CI fixture. No customer API requests.
set -euo pipefail

seconds="${MCP_SOAK_SECONDS:-600}"
[[ "$seconds" =~ ^[1-9][0-9]{0,5}$ ]] && ((seconds <= 259200)) || exit 64

sample() {
  local raw pattern
  if ! raw="$(docker exec mcp-ozon-ci sh -ec '
    set -o pipefail
    awk "/^VmRSS:/ && \$3 == \"kB\" { print \$2 }" /proc/1/status
    ls -1 /proc/1/fd | awk "END {print NR}"')"; then
    echo "Resource probe failed" >&2
    return 1
  fi
  # Two positive counts, small enough for growth comparisons in Bash.
  pattern='^([1-9][0-9]{0,15})'$'\n''([1-9][0-9]{0,15})$'
  if [[ ! "$raw" =~ $pattern ]]; then
    echo "Invalid resource sample" >&2
    return 1
  fi
  rss="${BASH_REMATCH[1]}"
  fd="${BASH_REMATCH[2]}"
}

batch() {
  if ! python3 scripts/mcp-session-load-smoke.py --clients 8 --mode local --calls 100 \
    | jq -es 'length == 1 and (.[0] | .outcomes.successful == 8
      and .requests.http_503 == 0 and .sessions.delete_acknowledged == 8
      and (.latency_ms.p95 | type == "number" and . >= 0 and . <= 100))' >/dev/null; then
    echo "Local load batch failed (8 clients, 8 deletions, zero HTTP 503s, p95 <= 100 ms required)" >&2
    return 1
  fi
}

# Warm the allocator before comparing retained resources between batches.
batch
sample
rss_start="$rss"
fd_start="$fd"
rss_peak="$rss"
fd_peak="$fd"
end=$((SECONDS + seconds))
batches=0
while ((batches == 0 || SECONDS < end)); do
  batch
  batches=$((batches + 1))
  sample
  if ((rss > rss_peak)); then rss_peak="$rss"; fi
  if ((fd > fd_peak)); then fd_peak="$fd"; fi
  if ((rss > rss_start + 65536 || fd > fd_start + 32)); then
    echo "Resource budget exceeded: RSS ${rss_start}->${rss} KiB, descriptors ${fd_start}->${fd}" >&2
    exit 1
  fi
  if ((batches % 25 == 0)); then echo "batches=$batches rss_kib=$rss fd=$fd"; fi
done
printf 'soak passed: seconds=%s batches=%s rss_start_kib=%s rss_peak_kib=%s fd_start=%s fd_peak=%s\n' \
  "$seconds" "$batches" "$rss_start" "$rss_peak" "$fd_start" "$fd_peak"
