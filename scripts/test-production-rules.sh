#!/usr/bin/env bash
# Exercise the read-only audit without an authenticated GitHub session.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/mcp-rules-test.XXXXXX")"
trap 'rm -rf "$work"' EXIT
cat >"$work/gh" <<'MOCK'
#!/usr/bin/env bash
set -euo pipefail
[[ "$1" == api && "$2" == --paginate && $# == 3 ]] || exit 64
case "$3" in
  repos/Evil52/MCP_RUST) jq '{private: (.private // false)}' "$FIXTURE" ;;
  repos/Evil52/MCP_RUST/rules/branches/master) jq '.rules' "$FIXTURE" ;;
  repos/Evil52/MCP_RUST/collaborators?per_page=100) jq '.writers[]' "$FIXTURE" ;;
  repos/Evil52/MCP_RUST/environments?per_page=100) jq '{environments}' "$FIXTURE" ;;
  repos/Evil52/MCP_RUST/environments/staging/deployment-branch-policies?per_page=100)
    jq '{branch_policies:.staging_policies}' "$FIXTURE" ;;
  repos/Evil52/MCP_RUST/environments/production/deployment-branch-policies?per_page=100)
    jq '{branch_policies}' "$FIXTURE" ;;
  *) exit 64 ;;
esac
MOCK
chmod 700 "$work/gh"

cat >"$work/reference" <<'JSON'
{
  "rules": [
    {"type":"pull_request","parameters":{"required_approving_review_count":1,"required_review_thread_resolution":true}},
    {"type":"required_status_checks","parameters":{
      "strict_required_status_checks_policy":true,
      "required_status_checks":[
        {"context":"Production Readiness Gate","integration_id":15368},
        {"context":"CodeQL","integration_id":57789},
        {"context":"Quality"},
        {"context":"Core library source lines"},
        {"context":"Dependency security"},
        {"context":"Hardened container"},
        {"context":"Analyze (rust)"},
        {"context":"Analyze (actions)"},
        {"context":"Dependency review"}
      ]
    }},
    {"type":"required_linear_history"},
    {"type":"deletion"},
    {"type":"non_fast_forward"}
  ],
  "writers":[
    [{"type":"User","permissions":{"push":true}}],
    [{"type":"User","permissions":{"push":true}}]
  ],
  "environments":[
    {"name":"staging","deployment_branch_policy":{"custom_branch_policies":true,"protected_branches":false}},
    {"name":"production","can_admins_bypass":false,
     "deployment_branch_policy":{"custom_branch_policies":true,"protected_branches":false},
     "protection_rules":[{"type":"required_reviewers","reviewers":[{"type":"User"}],"prevent_self_review":true},
                         {"type":"wait_timer","wait_timer":1}]}
  ],
  "staging_policies":[{"type":"branch","name":"master"}],
  "branch_policies":[{"type":"branch","name":"master"}]
}
JSON

check() {
  local expected="$1" edit="$2"
  shift 2
  jq "$edit" "$work/reference" >"$work/case"
  local result=accepted status=0
  PATH="$work:$PATH" FIXTURE="$work/case" "$root/scripts/check-production-rules.sh" "$@" \
    >"$work/log" 2>&1 || status=$?
  if (( status == 1 )); then
    result=rejected
  elif (( status != 0 )); then
    cat "$work/log" >&2
    exit "$status"
  fi
  if [[ "$result" != "$expected" ]]; then
    cat "$work/log" >&2
    echo "expected $expected, got $result for fixture: $edit" >&2
    exit 1
  fi
}
check accepted '.'
check accepted '.rules=[] | .writers=[]' --production-environment
check rejected '.environments[1].can_admins_bypass=true' --production-environment
check rejected 'del(.environments[1].protection_rules[1])' --production-environment
check rejected 'del(.environments[1])' --production-environment
check accepted '.rules += [.rules[1]] | del(.rules[1].parameters.required_status_checks[2:]) | del(.rules[-1].parameters.required_status_checks[:2])'
check rejected 'del(.rules[0])'
check rejected '.rules[0].parameters.required_review_thread_resolution=false'
for rule in required_linear_history deletion non_fast_forward; do
  check rejected "del(.rules[] | select(.type == \"$rule\"))"
done
check rejected '.rules[0].parameters.required_approving_review_count=0'
single_writer='.rules[0].parameters.required_approving_review_count=0 | .writers[1][0].type="Bot" | del(.environments[1].protection_rules[0])'
check accepted "$single_writer"
check rejected "$single_writer | .environments[1].can_admins_bypass=true"
check rejected "$single_writer | .environments[1].protection_rules=[]"
check rejected 'del(.environments[1].can_admins_bypass)'
check rejected '.environments[1].can_admins_bypass="false"'
check rejected 'del(.environments[1].protection_rules[1])'
check rejected 'del(.environments[1].protection_rules[0])'
check accepted '.environments[1].protection_rules[1].wait_timer=43200'
for value in 0 -1 1.5 43201 '"1"' null; do
  check rejected ".environments[1].protection_rules[1].wait_timer=$value"
done
check rejected '.rules[1].parameters.strict_required_status_checks_policy=false'
for index in {0..8}; do
  check rejected "del(.rules[1].parameters.required_status_checks[$index])"
done
check rejected '.rules[1].parameters.required_status_checks[0].integration_id=57789'
check rejected '.rules[1].parameters.required_status_checks[1].integration_id=15368'
check rejected 'del(.rules[1].parameters.required_status_checks[1].integration_id)'
check rejected 'del(.rules[1].parameters.required_status_checks[1]) | .rules += [{"type":"code_scanning","parameters":{"code_scanning_tools":[{"tool":"CodeQL","alerts_threshold":"all","security_alerts_threshold":"all"}]}}]'
check rejected 'del(.rules[1].parameters.required_status_checks[1]) | .rules += [{"type":"code_scanning","parameters":{"code_scanning_tools":[{"tool":"CodeQL","alerts_threshold":"none","security_alerts_threshold":"critical"}]}}]'
check rejected '.environments=[]'
check rejected 'del(.environments[0])'
check rejected '.staging_policies[0].name="other"'
check rejected '.environments[1].protection_rules=[]'
check rejected '.environments[1].protection_rules[0].prevent_self_review=false'
check rejected '.environments[1].deployment_branch_policy=null'
check rejected '.branch_policies[0].name="*"'
check rejected '.branch_policies[0].type="tag"'
check rejected '.branch_policies+=[{"type":"branch","name":"other"}]'

# Private repositories without GitHub Advanced Security replace CodeQL and
# Dependency review with mandatory Semgrep Rust and Sonar Quality Gate checks.
private_base='.private=true | .rules[1].parameters.required_status_checks=[
  {"context":"Production Readiness Gate","integration_id":15368},
  {"context":"Quality"},
  {"context":"Core library source lines"},
  {"context":"Dependency security"},
  {"context":"Hardened container"},
  {"context":"Semgrep Rust"},
  {"context":"Sonar Quality Gate"}
]'
check accepted "$private_base"
for index in {0..6}; do
  check rejected "$private_base | del(.rules[1].parameters.required_status_checks[$index])"
done
check rejected "$private_base | .rules[1].parameters.required_status_checks[0].integration_id=57789"
check rejected "$private_base | .environments[1].can_admins_bypass=true"
echo "GitHub production rules fixtures passed"
