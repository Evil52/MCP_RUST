#!/usr/bin/env bash

set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Keep verification artifacts separate from shared worktree build caches.
export CARGO_TARGET_DIR="$project_root/target/verification/cargo"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
export CARGO_LLVM_COV_TARGET_DIR="$project_root/target/verification/coverage"
export CARGO_LLVM_COV_BUILD_DIR="$CARGO_LLVM_COV_TARGET_DIR"
cd "$project_root"

readonly required_rust_version="1.100.1"
actual_rust_version="$(rustc --version | awk '{ print $2 }')"
if [[ "$actual_rust_version" != "$required_rust_version" ]]; then
  echo "Rust $required_rust_version is required; active rustc is $actual_rust_version" >&2
  exit 1
fi

echo "==> Formatting"
cargo fmt --all -- --check

echo "==> Rust structure budget"
python3 -B scripts/check-rust-structure.py
python3 -B -m unittest discover -s tests -p test_rust_structure.py
python3 -B -m unittest discover -s tests -p test_local_artifact.py
python3 -B -m unittest discover -s tests -p test_verification_targets.py
python3 -B -m unittest discover -s tests -p test_sonar_test_report.py
python3 -B -m unittest discover -s tests -p test_sonar_external_issues.py
python3 -B -m unittest discover -s tests -p test_sonar_lcov_normalize.py

echo "==> Tests"
cargo test --locked --workspace --all-targets --all-features -- --test-threads=1

echo "==> Clippy"
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
# Distinguish shared handles from data copies in production targets.
cargo clippy --locked --workspace --lib --bins --all-features -- -D clippy::clone_on_ref_ptr

echo "==> Documentation"
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --all-features

echo "==> RustSec audit"
cargo audit --deny warnings

echo "==> Dependency policy"
cargo deny check

echo "==> ShellCheck"
if ! command -v shellcheck >/dev/null 2>&1; then
  echo "shellcheck is required: brew install shellcheck" >&2
  exit 1
fi
git ls-files -z -- '*.sh' | xargs -0 shellcheck -x
./scripts/test-runtime-health-contract.sh
bash ./scripts/test-operations-portability.sh
bash ./scripts/test-local-runtime-recovery.sh
python3 -B -m unittest discover -s tests -p test_reporting_health_contract.py
python3 -B -m unittest discover -s tests -p test_operations_notifications.py
command -v age >/dev/null
command -v age-keygen >/dev/null
python3 -B -m unittest discover -s tests -p test_recovery_bundle.py
./scripts/test-release-image-lock.sh
./scripts/test-shared-rust-image-builder.sh

echo "==> Core and workspace coverage and runtime binary probes"
./scripts/sonar-reports.sh --rust-ci

echo "Local CI passed."
