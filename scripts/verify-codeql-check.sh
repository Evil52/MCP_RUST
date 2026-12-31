#!/usr/bin/env bash
# Require GitHub Code Scanning's independent verdict on this exact PR head.
# With --json, return the same check snapshot for the release's other gates.
set -euo pipefail

wait_seconds="${3-0}"
if (( $# < 2 || $# > 4 )) || [[ "$1" != "Evil52/MCP_RUST" ]] \
  || [[ ! "$2" =~ ^[0-9a-f]{40}$ ]] || [[ ! "$wait_seconds" =~ ^(0|[1-9][0-9]{0,2})$ ]] \
  || (( wait_seconds > 300 )) || [[ $# -eq 4 && "$4" != "--json" ]]; then
  echo "usage: $0 Evil52/MCP_RUST HEAD_SHA [WAIT_SECONDS_0_TO_300 [--json]]" >&2
  exit 64
fi

repository="$1"
tested_head_sha="$2"
deadline=$((SECONDS + wait_seconds))
while true; do
  checks="$(
    gh api --paginate -H 'Accept: application/vnd.github+json' \
      "repos/$repository/commits/$tested_head_sha/check-runs?filter=latest&per_page=100" \
      | jq -ces '[.[].check_runs[] | {name, head_sha, status, conclusion, app: {slug: .app.slug}}]'
  )"
  state="$(
    jq -er --arg sha "$tested_head_sha" '
      map(select(.name == "CodeQL" and .app.slug == "github-advanced-security"))
      | if length == 0 then "missing"
        elif length != 1 then "ambiguous"
        elif .[0].head_sha != $sha then "wrong revision"
        elif .[0].status != "completed" then "pending"
        elif .[0].conclusion == "success" then "passed"
        elif .[0].conclusion == "neutral" then "neutral"
        else "failed" end
    ' <<<"$checks"
  )"
  case "$state" in
    passed)
      if [[ "${4-}" == "--json" ]]; then
        printf '%s\n' "$checks"
      fi
      echo "CodeQL passed for $tested_head_sha" >&2
      exit 0
      ;;
    missing|pending|neutral)
      # Actions and Rust upload separately. An incomplete set can be neutral.
      remaining=$((deadline - SECONDS))
      if (( remaining > 0 )); then
        sleep "$(( remaining < 5 ? remaining : 5 ))"
        continue
      fi
      ;;
  esac
  echo "CodeQL verdict for $tested_head_sha is $state" >&2
  exit 1
done
