#!/usr/bin/env bash
set -euo pipefail

cd target/clients
clients=(
  mcp-ozon-linux-x86_64.tar.gz
  mcp-ozon-macos-arm64.tar.gz
  mcp-ozon-macos-x86_64.tar.gz
  mcp-ozon-setup-windows-x86_64.exe
  mcp-ozon-windows-x86_64.zip
)
shopt -s dotglob
entries=(*)
if (( ${#entries[@]} != ${#clients[@]} + 1 )); then
  echo "Expected exactly five client artifacts and SHA256SUMS.txt" >&2
  exit 1
fi
for file in "${clients[@]}" SHA256SUMS.txt; do
  if [[ ! -f "$file" || ! -s "$file" || -L "$file" ]]; then
    echo "Missing, empty or unsafe client artifact: $file" >&2
    exit 1
  fi
done
# Never interpret file paths supplied in the downloaded manifest.
sha256sum -- "${clients[@]}" | cmp - SHA256SUMS.txt
cp -- "${clients[@]}" SHA256SUMS.txt ../version-release/
cd ../version-release
sha256sum -- *.json mcp-customer.zip "${clients[@]}" SHA256SUMS.txt > SHA256SUMS
