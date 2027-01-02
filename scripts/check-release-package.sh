#!/usr/bin/env bash

set -euo pipefail

expected_visibility="public"
if (( $# > 0 )); then
  if (( $# == 2 )) && [[ "$1" == --visibility && ( "$2" == public || "$2" == private ) ]]; then
    expected_visibility="$2"
  else
    echo "usage: $0 [--visibility public|private]" >&2
    exit 64
  fi
fi

# Require the job token explicitly. Never fall back to a runner's gh login.
if [[ -z "${GH_TOKEN:-}" ]]; then
  echo "GH_TOKEN must be set to the workflow GITHUB_TOKEN" >&2
  exit 1
fi

if ! gh api users/Evil52/packages/container/mcp-rust-runtime |
  jq -se --arg expected "$expected_visibility" 'length == 1 and .[0].visibility == $expected' >/dev/null; then
  echo "Could not confirm $expected_visibility GHCR visibility. Check package visibility and Actions access for Evil52/MCP_RUST." >&2
  exit 1
fi
