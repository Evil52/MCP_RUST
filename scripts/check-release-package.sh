#!/usr/bin/env bash

set -euo pipefail

if [[ -z "${GHCR_PUBLISH_TOKEN:-}" ]]; then
  echo "GHCR_PUBLISH_TOKEN with write:packages is required (repository secret GHCR_PUBLISH_TOKEN or NEW)" >&2
  exit 1
fi

response="$(mktemp)"
trap 'rm -f -- "$response"' EXIT
status="$(curl --silent --show-error \
  --header "Authorization: Bearer $GHCR_PUBLISH_TOKEN" \
  --header 'Accept: application/vnd.github+json' \
  --output "$response" --write-out '%{http_code}' \
  https://api.github.com/users/Evil52/packages/container/mcp-rust-runtime)"

if [[ "$status" != 200 ]]; then
  echo "GitHub package metadata returned HTTP $status. Check GHCR_PUBLISH_TOKEN and package access." >&2
  exit 1
fi

if ! jq -e '.visibility == "public"' "$response" >/dev/null; then
  echo "GitHub package metadata did not confirm public visibility" >&2
  exit 1
fi
