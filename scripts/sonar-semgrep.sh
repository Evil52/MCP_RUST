#!/bin/sh
# The digest-pinned Semgrep CI image provides sh. Local runs use the same packs.
set -eu

cd "$(dirname "$0")/.."
report=target/sonar/semgrep.sarif
mkdir -p target/sonar
rm -f "$report" "$report.tmp"
trap 'rm -f "$report.tmp"' EXIT

echo "==> Semgrep SAST"
semgrep scan \
  --config p/rust \
  --config p/python \
  --config p/dockerfile \
  --config p/secrets \
  --metrics=off \
  --quiet \
  --sarif \
  --output "$report.tmp" \
  .
if [ ! -s "$report.tmp" ]; then
  echo "Semgrep produced no SARIF report" >&2
  exit 1
fi
mv "$report.tmp" "$report"
python3 -B scripts/check-sarif.py semgrep "$report"
