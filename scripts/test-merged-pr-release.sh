#!/usr/bin/env bash

set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/mcp-tested-pr.XXXXXX")"
trap 'rm -rf "$work_dir"' EXIT

mkdir -p "$work_dir/repo/scripts" "$work_dir/bin" "$work_dir/fixtures"
cp "$project_root/scripts/verify-merged-pr-release.sh" \
  "$project_root/scripts/verify-codeql-check.sh" "$work_dir/repo/scripts/"
printf 'release source\n' >"$work_dir/repo/source.txt"
git -C "$work_dir/repo" init --quiet
git -C "$work_dir/repo" config user.name test
git -C "$work_dir/repo" config user.email test@example.invalid
git -C "$work_dir/repo" add scripts source.txt
git -C "$work_dir/repo" commit --quiet -m fixture

release_sha="$(git -C "$work_dir/repo" rev-parse HEAD)"
source_tree="$(git -C "$work_dir/repo" rev-parse 'HEAD^{tree}')"
tested_head_sha="$(printf 'b%.0s' {1..40})"

jq -n \
  --arg head_sha "$tested_head_sha" '
  [
    {
      number: 59,
      state: "closed",
      merged_at: "2026-09-03T09:40:52Z",
      base: {ref: "master"},
      head: {sha: $head_sha, repo: {full_name: "Evil52/MCP_RUST"}}
    }
  ]
' >"$work_dir/fixtures/pulls.json"
jq -n --arg tree "$source_tree" '{tree: {sha: $tree}}' \
  >"$work_dir/fixtures/head-commit.json"

required_checks=(
  "Quality"
  "Rust 1.100.1"
  "Core library source lines"
  "Dependency security"
  "Hardened container"
  "Semgrep Rust"
  "Sonar Quality Gate"
  "Analyze (actions)"
  "Analyze (rust)"
  "Dependency review"
  "Marketplace serialization fuzz smoke"
  "Python and static analysis"
  "Production Readiness Gate"
  "CodeQL"
)
required_checks_json="$(printf '%s\n' "${required_checks[@]}" | jq -R . | jq -s .)"
jq -n --argjson names "$required_checks_json" --arg sha "$tested_head_sha" '
  {
    check_runs: [
      $names[]
      | {
          name: .,
          head_sha: $sha,
          status: "completed",
          conclusion: "success",
          app: {slug: (if . == "CodeQL" then "github-advanced-security" else "github-actions" end)}
        }
    ]
  }
' >"$work_dir/fixtures/checks.json"

cat >"$work_dir/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
endpoint="${*: -1}"
case "$endpoint" in
  */pulls?per_page=100)
    cat "$MOCK_PULLS_JSON"
    ;;
  */check-runs?filter=latest\&per_page=100)
    if [[ -n "${MOCK_SLOW_CHECKS-}" ]]; then
      : >"$MOCK_SLOW_CHECKS.started"
      sleep 2
      : >"$MOCK_SLOW_CHECKS.finished"
    fi
    if [[ -n "${MOCK_FIRST_CHECKS-}" && -e "$MOCK_FIRST_CHECKS" ]]; then
      cat "$MOCK_FIRST_CHECKS"
      mv "$MOCK_FIRST_CHECKS" "$MOCK_FIRST_CHECKS.used"
    else
      cat "$MOCK_CHECKS_JSON"
    fi
    ;;
  */git/commits/*)
    cat "$MOCK_HEAD_COMMIT_JSON"
    ;;
  *)
    echo "unexpected gh api endpoint: $endpoint" >&2
    exit 1
    ;;
esac
EOF
chmod 700 "$work_dir/bin/gh"

# A successful result past the deadline must not reach release evidence.
if PATH="$work_dir/bin:$PATH" MOCK_SLOW_CHECKS="$work_dir/slow" \
  MOCK_CHECKS_JSON="$work_dir/fixtures/checks.json" \
  "$work_dir/repo/scripts/verify-codeql-check.sh" Evil52/MCP_RUST "$tested_head_sha" 1 --json \
    >"$work_dir/late.json"; then
  echo "CodeQL verification accepted a late success" >&2
  exit 1
fi
[[ -e "$work_dir/slow.started" && ! -e "$work_dir/slow.finished" && ! -s "$work_dir/late.json" ]] || exit 1

run_verifier() {
  PATH="$work_dir/bin:$PATH" \
    MOCK_PULLS_JSON="$work_dir/fixtures/pulls.json" \
    MOCK_CHECKS_JSON="$work_dir/fixtures/checks.json" \
    MOCK_HEAD_COMMIT_JSON="$work_dir/fixtures/head-commit.json" \
    "$work_dir/repo/scripts/verify-merged-pr-release.sh" \
      "$release_sha" Evil52/MCP_RUST master "$1"
}

cp "$work_dir/fixtures/checks.json" "$work_dir/fixtures/complete.json"
expect_rejection() {
  local reason="$1" change="$2"
  jq "$change" "$work_dir/fixtures/complete.json" >"$work_dir/fixtures/checks.json"
  if run_verifier "$work_dir/rejected.json" >/dev/null 2>&1 || [[ -e "$work_dir/rejected.json" ]]; then
    echo "merged PR verification accepted $reason" >&2
    exit 1
  fi
}

# All 13 Actions jobs can pass while the independent CodeQL verdict fails.
expect_rejection "failed CodeQL" '(.check_runs[] | select(.name == "CodeQL")).conclusion = "failure"'
expect_rejection "neutral CodeQL" '(.check_runs[] | select(.name == "CodeQL")).conclusion = "neutral"'
expect_rejection "incomplete CodeQL" '(.check_runs[] | select(.name == "CodeQL")).status = "in_progress"'
expect_rejection "a CodeQL namesake" '(.check_runs[] | select(.name == "CodeQL")).app.slug = "github-actions"'
expect_rejection "stale CodeQL" '(.check_runs[] | select(.name == "CodeQL")).head_sha = ("a" * 40)'
expect_rejection "conflicting CodeQL verdicts" '.check_runs += [(.check_runs[] | select(.name == "CodeQL") | .conclusion = "failure")]'
expect_rejection "stale Quality" '(.check_runs[] | select(.name == "Quality")).head_sha = ("a" * 40)'
expect_rejection "failed Quality after success" '.check_runs += [(.check_runs[] | select(.name == "Quality") | .conclusion = "failure")]'

# The PR job may initially see an incomplete neutral result, followed by
# the independent CodeQL verdict on a later page after Rust finishes.
jq '(.check_runs[] | select(.name == "CodeQL")).conclusion = "neutral"' \
  "$work_dir/fixtures/complete.json" >"$work_dir/fixtures/first.json"
jq '{check_runs:.check_runs[:-1]}, {check_runs:.check_runs[-1:]}' \
  "$work_dir/fixtures/complete.json" >"$work_dir/fixtures/checks.json"
cp "$work_dir/fixtures/first.json" "$work_dir/fixtures/once.json"
if PATH="$work_dir/bin:$PATH" \
  MOCK_FIRST_CHECKS="$work_dir/fixtures/once.json" \
  MOCK_CHECKS_JSON="$work_dir/fixtures/checks.json" \
  "$work_dir/repo/scripts/verify-codeql-check.sh" Evil52/MCP_RUST "$tested_head_sha" 0; then
  echo "CodeQL verification retried a neutral snapshot without a wait" >&2
  exit 1
fi
test -e "$work_dir/fixtures/once.json.used"
PATH="$work_dir/bin:$PATH" \
  MOCK_FIRST_CHECKS="$work_dir/fixtures/first.json" \
  MOCK_CHECKS_JSON="$work_dir/fixtures/checks.json" \
  "$work_dir/repo/scripts/verify-codeql-check.sh" Evil52/MCP_RUST "$tested_head_sha" 2
test -e "$work_dir/fixtures/first.json.used"
run_verifier "$work_dir/tested-pr.json" >/dev/null
jq -e \
  --arg release_sha "$release_sha" \
  --arg source_tree "$source_tree" \
  --arg tested_head_sha "$tested_head_sha" '
    .schema_version == 1
    and .release_sha == $release_sha
    and .source_tree == $source_tree
    and .pull_request_number == 59
    and .tested_head_sha == $tested_head_sha
    and (.required_checks | length == 14)
    and (.required_checks | contains(["Semgrep Rust", "Sonar Quality Gate", "CodeQL"]))
  ' "$work_dir/tested-pr.json" >/dev/null

for missing in "${required_checks[@]}"; do
  jq --arg missing "$missing" 'del(.check_runs[] | select(.name == $missing))' \
    "$work_dir/fixtures/complete.json" >"$work_dir/fixtures/checks.json"
  if run_verifier "$work_dir/missing-check.json" >/dev/null 2>&1; then
    echo "merged PR verification accepted missing check $missing" >&2
    exit 1
  fi
done

jq -n --arg tree "$(printf 'c%.0s' {1..40})" '{tree: {sha: $tree}}' \
  >"$work_dir/fixtures/head-commit.json"
cp "$work_dir/fixtures/complete.json" "$work_dir/fixtures/checks.json"
if run_verifier "$work_dir/wrong-tree.json" >/dev/null 2>&1; then
  echo "merged PR verification accepted a different source tree" >&2
  exit 1
fi

# Private repositories skip GHAS-only checks (CodeQL, Analyze, Dependency review)
# while strictly enforcing all 10 remaining GitHub Actions checks.
private_checks=(
  "Quality"
  "Rust 1.100.1"
  "Core library source lines"
  "Dependency security"
  "Hardened container"
  "Semgrep Rust"
  "Sonar Quality Gate"
  "Marketplace serialization fuzz smoke"
  "Python and static analysis"
  "Production Readiness Gate"
)
private_checks_json="$(printf '%s\n' "${private_checks[@]}" | jq -R . | jq -s .)"
jq -n --argjson names "$private_checks_json" --arg sha "$tested_head_sha" '
  {
    check_runs: [
      $names[]
      | {
          name: .,
          head_sha: $sha,
          status: "completed",
          conclusion: "success",
          app: {slug: "github-actions"}
        }
    ]
  }
' >"$work_dir/fixtures/private-complete.json"
jq -n --arg tree "$source_tree" '{tree: {sha: $tree}}' \
  >"$work_dir/fixtures/head-commit.json"
cp "$work_dir/fixtures/private-complete.json" "$work_dir/fixtures/checks.json"

run_private_verifier() {
  PATH="$work_dir/bin:$PATH" \
    MOCK_PULLS_JSON="$work_dir/fixtures/pulls.json" \
    MOCK_CHECKS_JSON="$work_dir/fixtures/checks.json" \
    MOCK_HEAD_COMMIT_JSON="$work_dir/fixtures/head-commit.json" \
    "$work_dir/repo/scripts/verify-merged-pr-release.sh" \
      --visibility private "$release_sha" Evil52/MCP_RUST master "$1"
}

run_private_verifier "$work_dir/tested-pr-private.json" >/dev/null
jq -e \
  --arg release_sha "$release_sha" \
  --arg source_tree "$source_tree" \
  --arg tested_head_sha "$tested_head_sha" '
    .schema_version == 1
    and .release_sha == $release_sha
    and .source_tree == $source_tree
    and .pull_request_number == 59
    and .tested_head_sha == $tested_head_sha
    and (.required_checks | length == 10)
    and (.required_checks | contains(["Semgrep Rust", "Sonar Quality Gate", "Production Readiness Gate"]))
    and ((.required_checks | index("CodeQL")) == null)
  ' "$work_dir/tested-pr-private.json" >/dev/null

for missing in "${private_checks[@]}"; do
  jq --arg missing "$missing" 'del(.check_runs[] | select(.name == $missing))' \
    "$work_dir/fixtures/private-complete.json" >"$work_dir/fixtures/checks.json"
  if run_private_verifier "$work_dir/private-missing.json" >/dev/null 2>&1; then
    echo "private merged PR verification accepted missing check $missing" >&2
    exit 1
  fi
done

jq '(.check_runs[] | select(.name == "Semgrep Rust")).conclusion = "failure"' \
  "$work_dir/fixtures/private-complete.json" >"$work_dir/fixtures/checks.json"
if run_private_verifier "$work_dir/private-failed.json" >/dev/null 2>&1; then
  echo "private merged PR verification accepted failed Semgrep Rust" >&2
  exit 1
fi

echo "merged pull request release contract passed"
