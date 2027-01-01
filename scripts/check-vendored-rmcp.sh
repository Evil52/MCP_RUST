#!/usr/bin/env bash
set -euo pipefail

pinned="$(sed -n 's/^rmcp = { version = "=\([0-9][0-9.]*\)".*/\1/p' Cargo.toml)"
vendored="$(sed -n 's/^version = "\([0-9][0-9.]*\)".*/\1/p' vendor/rmcp/Cargo.toml | head -n 1)"
documented="$(grep -oE '[0-9]+\.[0-9]+\.[0-9]+' vendor/rmcp/UPSTREAM.md | head -n 1)"
documented_checksum="$(
  sed -n "s/^- crate checksum: \`\([0-9a-f]\{64\}\)\`.*/\1/p" \
    vendor/rmcp/UPSTREAM.md
)"
if [ -z "$pinned" ] || [ -z "$vendored" ] \
  || [ -z "$documented" ] || [ -z "$documented_checksum" ]; then
  echo "could not resolve the vendored rmcp version" >&2
  exit 1
fi
if [ "$pinned" != "$vendored" ] || [ "$pinned" != "$documented" ]; then
  echo "vendored rmcp version disagrees:" >&2
  echo "  Cargo.toml pin:            $pinned" >&2
  echo "  vendor/rmcp/Cargo.toml:    $vendored" >&2
  echo "  vendor/rmcp/UPSTREAM.md:   $documented" >&2
  exit 1
fi
published_checksum="$(
  curl --fail --silent --show-error --location \
    --header 'User-Agent: mcp-ozon-ci' \
    "https://crates.io/api/v1/crates/rmcp/$pinned" \
    | jq -r '.version.checksum // empty'
)"
if [ "$published_checksum" != "$documented_checksum" ]; then
  echo "vendored rmcp checksum disagrees with crates.io:" >&2
  echo "  crates.io:                 $published_checksum" >&2
  echo "  vendor/rmcp/UPSTREAM.md:   $documented_checksum" >&2
  exit 1
fi
latest="$(
  curl --fail --silent --show-error --location \
    --header 'User-Agent: mcp-ozon-ci' \
    https://crates.io/api/v1/crates/rmcp \
    | jq -r '.crate.max_stable_version'
)"
if [ "$latest" = "$pinned" ]; then
  echo "vendored rmcp $pinned matches the latest published release"
  exit 0
fi
echo "upstream rmcp is $latest; vendor/rmcp is pinned at $pinned." >&2
echo "Re-vendor it, reapply the local modifications listed in" >&2
echo "vendor/rmcp/UPSTREAM.md, and update the recorded version," >&2
echo "checksum and upstream commit." >&2
if [ "$ENFORCE_UPSTREAM" = "true" ]; then
  exit 1
fi
echo "::warning::vendored rmcp $pinned is behind upstream $latest"
