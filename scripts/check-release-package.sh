#!/usr/bin/env bash

set -euo pipefail

# Require the job token explicitly. Never fall back to a runner's gh login.
if [[ -z "${GH_TOKEN:-}" ]]; then
  echo "GH_TOKEN must be set to the workflow GITHUB_TOKEN" >&2
  exit 1
fi

if ! gh api users/Evil52/packages/container/mcp-rust-runtime |
  jq -se 'length == 1 and .[0].visibility == "public"' >/dev/null; then
  echo "Could not confirm public GHCR visibility. Check package visibility and Actions access for Evil52/MCP_RUST." >&2
  exit 1
fi
