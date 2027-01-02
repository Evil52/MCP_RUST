#!/usr/bin/env bash

set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ci_workflow="$project_root/.github/workflows/ci.yml"
release_workflow="$project_root/.github/workflows/release.yml"
dockerfiles=(
  Dockerfile
  Dockerfile.control
  Dockerfile.position-collector
  Dockerfile.report-collector
  Dockerfile.report-worker
  Dockerfile.wb-automation-shadow
)
runtime_bins=(
  mcp-ozon
  mcp-ozon-control
  position-collector
  report-collector
  report-worker
  wb-automation
)

builder_stage() {
  sed '/^FROM alpine:/,$d' "$1"
}

baseline="$(builder_stage "$project_root/${dockerfiles[0]}")"
if [[ "$(grep -c 'cargo build --locked --release --bins' <<<"$baseline")" -ne 1 ]]; then
  echo "the shared Rust builder must compile every binary exactly once" >&2
  exit 1
fi

if ! grep -Fqx 'COPY crates ./crates' <<<"$baseline"; then
  echo "the shared Rust builder must include workspace crates" >&2
  exit 1
fi

for runtime_bin in "${runtime_bins[@]}"; do
  if ! grep -Fq "/build/target/release/$runtime_bin" <<<"$baseline"; then
    echo "the shared Rust builder does not retain $runtime_bin" >&2
    exit 1
  fi
done

for index in "${!dockerfiles[@]}"; do
  dockerfile="$project_root/${dockerfiles[$index]}"
  runtime_bin="${runtime_bins[$index]}"
  if [[ "$(builder_stage "$dockerfile")" != "$baseline" ]]; then
    echo "${dockerfiles[$index]} has drifted from the shared Rust builder stage" >&2
    exit 1
  fi
  if ! grep -Fqx \
    "COPY --from=builder /build/runtime-bin/$runtime_bin /usr/local/bin/$runtime_bin" \
    "$dockerfile"; then
    echo "${dockerfiles[$index]} does not copy the expected $runtime_bin artifact" >&2
    exit 1
  fi
done

prime_job="$(sed -n \
  '/^  prime-rust-release-cache:/,/^  publish-platform-images:/p' \
  "$release_workflow")"
platform_job="$(sed -n \
  '/^  publish-platform-images:/,/^  verify-images:/p' \
  "$release_workflow")"
verification_job="$(sed -n \
  '/^  verify-images:/,/^  release-evidence:/p' \
  "$release_workflow")"

for required_line in \
  '    runs-on: ubuntu-24.04' \
  '          platforms: linux/amd64' \
  '            type=gha,scope=release-rust-binaries-amd64' \
  '          cache-to: type=gha,mode=max,scope=release-rust-binaries-amd64,timeout=20m'; do
  if ! grep -Fqx "$required_line" <<<"$prime_job"; then
    echo "the shared Rust cache job is missing: $required_line" >&2
    exit 1
  fi
done

# The client matrix includes Apple Silicon archives. Keep architecture
# variables in all other jobs subject to the native image policy.
server_jobs="$(sed '/^  client-binaries:$/,/^  [a-z0-9_-]*:$/d' "$release_workflow")"
if grep -Eq 'linux/(arm|aarch64)|ubuntu-24\.04-arm|docker/setup-qemu-action@' "$release_workflow" \
  || grep -Eq 'arm64|aarch64' <<<"$server_jobs"; then
  echo "the release workflow must build only native linux/amd64 images" >&2
  exit 1
fi

# shellcheck disable=SC2016 # Literal GitHub expressions are the contract under test.
for required_line in \
  '    runs-on: ubuntu-24.04' \
  '          platforms: linux/amd64' \
  '            type=gha,scope=release-${{ matrix.image.id }}-amd64' \
  '            type=gha,scope=release-rust-binaries-amd64'; do
  if ! grep -Fqx "$required_line" <<<"$platform_job"; then
    echo "native platform publication is missing: $required_line" >&2
    exit 1
  fi
done

for image_id in \
  server \
  control \
  position-db \
  position-collector \
  report-collector \
  report-worker \
  wb-automation \
  ozon-egress \
  control-ingress \
  control-auth-egress \
  control-ozon-write-egress \
  control-write-egress \
  mail-egress; do
  if ! grep -Fqx "          - id: $image_id" <<<"$platform_job"; then
    echo "the native platform matrix is missing $image_id" >&2
    exit 1
  fi
done

# shellcheck disable=SC2016 # Literal shell snippets are the contract under test.
for required_text in \
  'name: mcp-ozon-platform-${{ matrix.id }}-amd64-${{ github.sha }}' \
  'docker buildx imagetools inspect --raw "$reference"' \
  '(.manifests | length == 1)' \
  '.manifests[0].platform.architecture == "amd64"' \
  'subject-digest: ${{ steps.candidate.outputs.image_digest }}' \
  'platforms: ["linux/amd64"]'; do
  if ! grep -Fq -- "$required_text" <<<"$verification_job"; then
    echo "amd64 image verification is missing: $required_text" >&2
    exit 1
  fi
done

# `control` is a prefix of four other image IDs. Select its exact artifact.
# shellcheck disable=SC2016 # Literal GitHub expression is the rejected contract.
if grep -Fq \
  'pattern: mcp-ozon-platform-${{ matrix.id }}-*-${{ github.sha }}' \
  <<<"$verification_job"; then
  echo "platform fragments must be downloaded by exact architecture names" >&2
  exit 1
fi

if grep -Eq '^[[:space:]]+push:' "$ci_workflow"; then
  echo "PR CI and CodeQL must not repeat on a push to the protected branch" >&2
  exit 1
fi
if grep -Eq '^  (prime-rust-release-cache|publish-images|release-evidence):' \
  "$ci_workflow"; then
  echo "release jobs must live only in release.yml" >&2
  exit 1
fi
for required_text in \
  'name: Release CD' \
  '  push:' \
  '  verify-tested-tree:' \
  '  publish-platform-images:' \
  '  verify-images:' \
  '  release-evidence:'; do
  if ! grep -Fqx "$required_text" "$release_workflow"; then
    echo "release workflow is missing: $required_text" >&2
    exit 1
  fi
done

# Native needs keeps the gate idle until every PR job has finished. Fail
# if a new job is left out, even when the remaining jobs are all green.
jobs="$(sed -n '/^jobs:/,$p' "$ci_workflow" | sed -nE 's/^  ([a-z0-9_-]+):$/\1/p' | grep -vx readiness | sort)"
dependencies="$(sed -n '/^  readiness:/,$p' "$ci_workflow" | sed -nE 's/^      - ([a-z0-9_-]+)$/\1/p' | sort)"
if [[ -z "$jobs" || "$jobs" != "$dependencies" ]]; then
  echo "Production Readiness Gate must cover all CI jobs" >&2
  diff <(echo "$jobs") <(echo "$dependencies") >&2 || true
  exit 1
fi

# Successful analysis jobs alone do not establish the Code Scanning verdict.
readiness_job="$(sed -n '/^  readiness:/,$p' "$ci_workflow")"
grep -Fq 'github.event.pull_request.head.sha' <<<"$readiness_job"
grep -Fq "./scripts/verify-codeql-check.sh \"\$GITHUB_REPOSITORY\" \"\$PR_HEAD_SHA\"" <<<"$readiness_job"

# Both the locally built server and the exact, pulled release candidate must
# boot in SaaS mode. A native binary test has a different environment.
container_job="$(sed -n '/^  container:/,/^  [a-z0-9_-]*:$/p' "$ci_workflow")"
grep -Fq 'scripts/test-saas-image.py mcp-ozon:ci' <<<"$container_job"
grep -Fq "scripts/test-saas-image.py \"\$reference\"" <<<"$verification_job"

echo "shared Rust image builder contract passed"
