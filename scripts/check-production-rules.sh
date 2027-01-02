#!/usr/bin/env bash
# Read effective rules, not a local snapshot or a single named ruleset.
set -euo pipefail

if (( $# > 1 )) || [[ $# -eq 1 && "$1" != --production-environment ]]; then
  echo "usage: $0 [--production-environment]" >&2
  exit 64
fi
read_pages() {
  gh api --paginate "repos/Evil52/MCP_RUST/$1"
}

environments="$(read_pages 'environments?per_page=100' | jq -ces '[.[].environments[]]')"
status=0
if ! jq -e 'any(.[]; .name == "production" and .can_admins_bypass == false)' \
    <<<"$environments" >/dev/null; then
  echo "production must explicitly disable administrator bypass" >&2
  status=1
fi

if ! jq -e '
  any(.[] | select(.name == "production") | .protection_rules[]?;
      .type == "wait_timer" and
      (.wait_timer | type == "number" and . == floor and . >= 1 and . <= 43200))
' <<<"$environments" >/dev/null; then
  echo "production must require a wait timer of 1 to 43200 whole minutes" >&2
  status=1
fi

# Release CD needs only Actions read access. Full governance audits also
# require visibility into collaborators, rulesets and branch policies.
if [[ "${1:-}" == --production-environment ]]; then
  exit "$status"
fi

repo_private="$(gh api --paginate repos/Evil52/MCP_RUST | jq -r 'if (.private | type) == "boolean" then .private else error("unexpected repository visibility") end')"
rules="$(read_pages rules/branches/master | jq -ces 'add')"
writers="$(read_pages 'collaborators?per_page=100' | jq -es '
  [.[][] | select(.type == "User" and .permissions.push == true)] | length
')"
if (( writers == 0 )); then
  echo "could not confirm a human collaborator with write access" >&2
  exit 1
fi

# These are the GitHub App IDs of github-actions and github-advanced-security.
# Rules from every active ruleset on master apply cumulatively.
# Private repositories without GitHub Advanced Security enforce Semgrep Rust and
# Sonar Quality Gate directly on master instead of CodeQL and Dependency review.
problems="$(jq -r --argjson writers "$writers" --argjson repo_private "$repo_private" '
  [.[] | select(.type == "required_status_checks") | .parameters.required_status_checks[]] as $checks |
  (if $repo_private then
    ["Quality", "Core library source lines", "Dependency security", "Hardened container",
     "Semgrep Rust", "Sonar Quality Gate"]
   else
    ["Quality", "Core library source lines", "Dependency security", "Hardened container",
     "Analyze (rust)", "Analyze (actions)", "Dependency review"]
   end) as $required |
  [
    ((["required_linear_history", "deletion", "non_fast_forward"] - map(.type))[]
      | "master must enforce the \(.) rule"),
    if any(.[]; .type == "pull_request" and .parameters.required_review_thread_resolution == true)
      then empty else "master must require a PR with resolved conversations" end,
    if $writers < 2 or any(.[]; .type == "pull_request" and .parameters.required_approving_review_count >= 1)
      then empty else "master must require an independent review" end,
    if any(.[]; .type == "required_status_checks" and .parameters.strict_required_status_checks_policy == true)
      then empty else "master must require an up-to-date branch" end,
    (($required - ($checks | map(.context)))[] | "master must require \(.)"),
    if any($checks[]; .context == "Production Readiness Gate" and .integration_id == 15368) then empty
      else "master must require Production Readiness Gate from GitHub Actions" end,
    if $repo_private or any($checks[]; .context == "CodeQL" and .integration_id == 57789) then empty
      else "master must require CodeQL from GitHub Code Scanning" end
  ] | .[]
' <<<"$rules")"

if [[ -n "$problems" ]]; then
  printf '%s\n' "$problems" >&2
  status=1
fi
for target in staging production; do
  if ! jq -e --arg target "$target" 'any(.[]; .name == $target
      and .deployment_branch_policy.custom_branch_policies == true
      and .deployment_branch_policy.protected_branches == false)' <<<"$environments" >/dev/null; then
    echo "$target environment with an explicit branch policy is required" >&2
    status=1
    continue
  fi
  policies="$(read_pages "environments/$target/deployment-branch-policies?per_page=100" | jq -ces '[.[].branch_policies[]]')"
  if ! jq -e 'length == 1 and .[0].name == "master" and .[0].type == "branch"' <<<"$policies" >/dev/null; then
    echo "$target may only deploy from the master branch" >&2
    status=1
  fi
done

if (( writers > 1 )) && ! jq -e '
  any(.[] | select(.name == "production") | .protection_rules[]?;
      .type == "required_reviewers" and .prevent_self_review == true and (.reviewers | length) > 0)
' <<<"$environments" >/dev/null; then
  echo "production must require an independent deployment review" >&2
  status=1
fi

if (( status == 0 )); then
  printf 'Effective master and deployment rules passed (%s human writers)\n' "$writers"
fi
exit "$status"
