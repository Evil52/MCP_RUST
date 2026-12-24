#!/usr/bin/env bash

set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Keep verification artifacts separate from shared worktree build caches.
export CARGO_TARGET_DIR="$project_root/target/verification/cargo"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
export CARGO_LLVM_COV_TARGET_DIR="$project_root/target/verification/coverage"
export CARGO_LLVM_COV_BUILD_DIR="$CARGO_LLVM_COV_TARGET_DIR"
report_dir="$project_root/target/sonar"
tools_dir="$project_root/target/verification/sonar-tools"
test_report="$report_dir/test-executions.xml"
test_output="$report_dir/test-output.txt"
clippy_report="$report_dir/clippy.json"
coverage_report="$report_dir/lcov.info"
python_coverage_report="$report_dir/python-coverage.xml"
python_coverage_data="$report_dir/python-coverage"
shellcheck_report="$report_dir/shellcheck-issues.json"
zizmor_report="$report_dir/zizmor.sarif"
semgrep_report="$report_dir/semgrep.sarif"
test_report_tmp="$test_report.tmp"
clippy_report_tmp="$clippy_report.tmp"
coverage_report_tmp="$coverage_report.tmp"
shellcheck_output_tmp="$report_dir/shellcheck.json1.tmp"
zizmor_report_tmp="$zizmor_report.tmp"
semgrep_report_tmp="$semgrep_report.tmp"

cleanup() {
  rm -f \
    "$test_report_tmp" \
    "$clippy_report_tmp" \
    "$coverage_report_tmp" \
    "$shellcheck_output_tmp" \
    "$zizmor_report_tmp" \
    "$semgrep_report_tmp"
}
trap cleanup EXIT

cd "$project_root"
mkdir -p "$report_dir"
# CI produces disjoint artifacts in parallel. Local analysis still builds all reports.
mode="${1:---all}"
case "$mode" in
  --all|--rust-ci|--quality-ci|--analysis-ci) ;;
  *) echo "Unknown report group: $mode" >&2; exit 64 ;;
esac
if [[ "$mode" == "--all" || "$mode" == "--quality-ci" ]]; then
  rm -f "$clippy_report"
  echo "==> Formatting"
  cargo fmt --all -- --check
  echo "==> Clippy"
  cargo clippy --locked --workspace --all-targets --all-features --message-format=json -- -D warnings \
    > "$clippy_report_tmp" || {
    cat "$clippy_report_tmp" >&2
    exit 1
  }
  mv "$clippy_report_tmp" "$clippy_report"
  # Distinguish shared handles from data copies in production targets.
  cargo clippy --locked --workspace --lib --bins --all-features -- -D clippy::clone_on_ref_ptr
  if [[ "$mode" == "--quality-ci" ]]; then exit 0; fi
fi
if [[ "$mode" == "--all" || "$mode" == "--rust-ci" ]]; then
  rm -f "$test_report" "$coverage_report"
  echo "==> Coverage"
  if ! cargo llvm-cov --version >/dev/null 2>&1; then
    echo "cargo-llvm-cov is missing. Install it with: cargo install cargo-llvm-cov --locked" >&2
    exit 1
  fi
  # Every PostgreSQL contract runs against the isolated fixture database.
  # The environment also works for binary probes without forwarding harness flags.
  # Runtime entrypoints are measured, not filtered out. The default filename
  # filter is disabled because it drops `tests/../src/bin/...` instantiations of
  # binary modules that integration tests include with #[path]; the normalizer
  # merges them back into their source files and drops non-project records.
  RUST_TEST_THREADS=1 ./scripts/with-position-test-db.sh cargo llvm-cov \
    --locked --workspace --all-targets --all-features \
    --no-default-ignore-filename-regex \
    --lcov \
    --output-path "$coverage_report_tmp" \
    -- --include-ignored --test-threads=1 | tee "$test_output"
  python3 -B "$project_root/scripts/sonar-test-report.py" "$test_output" "$test_report_tmp"
  mv "$test_report_tmp" "$test_report"
  python3 -B "$project_root/scripts/sonar-lcov-normalize.py" \
    "$coverage_report_tmp" "$project_root" "$coverage_report"

  # Derive the existing core thresholds from these exact profiles. No second cargo test.
  if [[ "$mode" == "--rust-ci" ]]; then
    # 0.8.7 accepts --all-features on the run above, not on report.
    cargo llvm-cov report --locked \
      --ignore-filename-regex 'src/(main|bin/(mcp-ozon-control|ozon-campaign-guard|position-collector|report-collector|report-worker|wb-automation))\.rs$' \
      --show-missing-lines --fail-under-functions 95.5 --fail-under-lines 95.8
    exit 0
  fi
fi

rm -rf "$python_coverage_report" "$python_coverage_data" "$shellcheck_report" \
  "$zizmor_report" "$semgrep_report"
echo "==> Sonar analysis tools"
if [[ ! -x "$tools_dir/bin/python" ]]; then
  python3 -m venv "$tools_dir"
fi
"$tools_dir/bin/python" -m pip install --quiet --disable-pip-version-check \
  --require-hashes --only-binary=:all: \
  --requirement "$project_root/scripts/sonar-tools-requirements.txt"

echo "==> Python coverage"
# Branch coverage for scripts/, including scripts the tests start as
# subprocesses. Absolute source keeps subprocesses with another cwd measured,
# and the tools venv leads PATH so a `python3` subprocess can load coverage.
python_coverage_rc="$python_coverage_data/coveragerc"
mkdir -p "$python_coverage_data"
cat > "$python_coverage_rc" <<EOF
[run]
branch = true
parallel = true
patch = subprocess
relative_files = true
source = $project_root/scripts
data_file = $python_coverage_data/.coverage
EOF
PATH="$tools_dir/bin:$PATH" COVERAGE_RCFILE="$python_coverage_rc" \
  "$tools_dir/bin/python" -B -m coverage run -m unittest discover -s tests -p 'test_*.py'
COVERAGE_RCFILE="$python_coverage_rc" "$tools_dir/bin/python" -m coverage combine --quiet
COVERAGE_RCFILE="$python_coverage_rc" "$tools_dir/bin/python" -m coverage xml --quiet \
  -o "$python_coverage_report"
# The scanner has a different checkout path. Keep file names relative to the
# repository and discard coverage.py's additional host-only source directory.
"$tools_dir/bin/python" - "$python_coverage_report" <<'PY'
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

report = ET.parse(sys.argv[1])
files = report.findall(".//class")
if not files or not all(item.get("filename", "").startswith("scripts/")
                        and Path(item.get("filename")).is_file() for item in files):
    sys.exit("Python coverage paths do not match the scripts in this checkout.")
sources = report.find("sources")
sources.clear()
ET.SubElement(sources, "source").text = "."
report.write(sys.argv[1], encoding="utf-8", xml_declaration=True)
PY
COVERAGE_RCFILE="$python_coverage_rc" "$tools_dir/bin/python" -m coverage report

echo "==> ShellCheck"
if ! command -v shellcheck >/dev/null 2>&1; then
  echo "shellcheck is required: brew install shellcheck" >&2
  exit 1
fi
shell_scripts=()
while IFS= read -r -d '' shell_script; do
  shell_scripts+=("$shell_script")
done < <(git ls-files -z -- '*.sh')
# Findings are imported into Sonar (exit 1); only tool failures (>1) abort.
shellcheck_status=0
shellcheck -x --format=json1 "${shell_scripts[@]}" \
  > "$shellcheck_output_tmp" || shellcheck_status=$?
if ((shellcheck_status > 1)) || [[ "$mode" == "--analysis-ci" && "$shellcheck_status" != 0 ]]; then
  cat "$shellcheck_output_tmp" >&2
  echo "ShellCheck failed with exit status $shellcheck_status" >&2
  exit 1
fi
python3 -B "$project_root/scripts/sonar-external-issues.py" \
  "$shellcheck_output_tmp" "$project_root" "$shellcheck_report"

echo "==> GitHub Actions audit"
# SARIF output never uses zizmor's finding exit codes; offline keeps the
# report reproducible without a GitHub token.
git ls-files -z -- '.github/workflows/*.yml' '.github/workflows/*.yaml' '.github/actions/*/action.yml' \
  '.github/dependabot.yml' '.github/dependabot.yaml' \
  | xargs -0 "$tools_dir/bin/zizmor" --offline --format=sarif > "$zizmor_report_tmp"
mv "$zizmor_report_tmp" "$zizmor_report"

echo "==> Semgrep SAST"
semgrep_bin="$(command -v semgrep || true)"
if [[ -z "$semgrep_bin" && -x "$project_root/target/verification/semgrep-venv/bin/semgrep" ]]; then
  semgrep_bin="$project_root/target/verification/semgrep-venv/bin/semgrep"
fi
if [[ -z "$semgrep_bin" ]]; then
  echo "semgrep is required: brew install semgrep (or install into target/verification/semgrep-venv)" >&2
  exit 1
fi
"$semgrep_bin" scan \
  --config p/rust \
  --config p/python \
  --config p/dockerfile \
  --config p/secrets \
  --metrics=off \
  --quiet \
  --sarif \
  --output "$semgrep_report_tmp" \
  .
mv "$semgrep_report_tmp" "$semgrep_report"

echo "Sonar reports are ready (executed and skipped test results preserved)."
