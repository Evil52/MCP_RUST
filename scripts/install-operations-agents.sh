#!/bin/bash
# Install the three protective LaunchAgents this deployment needs: a scheduled
# encrypted backup, a scheduled restore verification and a health probe.
#
# Both are proven before they are scheduled. The installer takes one real
# backup, restores it into a disposable PostgreSQL container, and runs one
# health check. An agent that has never completed successfully is not
# installed, because the failure mode this closes is precisely a protective
# job that everyone assumes is running.

set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
runtime_dir="${MCP_RUNTIME_DIR:-$HOME/.local/share/mcp-ozon-runtime}"
recipients_file="${MCP_BACKUP_AGE_RECIPIENTS_FILE:-$runtime_dir/backup-age-recipients.txt}"
identity_file="${MCP_BACKUP_AGE_IDENTITY_FILE:-$runtime_dir/backup-age-identity.txt}"
backup_dir="${MCP_BACKUP_DIR:-$HOME/MCP_OZON-backups}"
guard_volume="${MCP_BACKUP_GUARD_STATE_VOLUME:-}"
notify_command="${MCP_HEALTH_NOTIFY_COMMAND:-}"
heartbeat_command="${MCP_HEALTH_HEARTBEAT_COMMAND:-}"
hook_timeout="${MCP_HEALTH_HOOK_TIMEOUT_SECONDS:-10}"
health_check_tunnel="${MCP_HEALTH_CHECK_TUNNEL:-true}"
health_tunnel_url_file="${MCP_HEALTH_TUNNEL_URL_FILE:-$HOME/Library/Application Support/tunnel-client/health/ozon-local.url}"
health_tunnel_poll_stale_seconds="${MCP_HEALTH_TUNNEL_POLL_STALE_SECONDS:-90}"
offsite_command="${MCP_BACKUP_OFFSITE_COMMAND:-}"
allow_local_only="${MCP_BACKUP_ALLOW_LOCAL_ONLY:-false}"
health_required_services="${MCP_HEALTH_REQUIRED_SERVICES-position-db,ozon-egress}"
health_required_launch_agents="${MCP_HEALTH_REQUIRED_LAUNCH_AGENTS-com.ofk.mcp-ozon-runtime,com.ofk.mcp-ozon-backup,com.ofk.mcp-ozon-health,com.ofk.mcp-ozon-restore-verify}"
health_reporting_policy="${MCP_HEALTH_REPORTING_POLICY:-}"
health_reporting_registry="${MCP_HEALTH_REPORTING_REGISTRY:-}"
health_retired_wb_campaigns="${MCP_HEALTH_WB_RETIRED_CAMPAIGNS:-}"
position_env_source="${MCP_OPS_POSITION_ENV_SOURCE:-$project_root/.position.env}"
position_env_target="$runtime_dir/position.env"
db_image="$(awk '/^FROM postgres:/ { print $2; exit }' "$project_root/position-monitor/Dockerfile")"
libexec_dir="$HOME/.local/libexec/mcp-ozon"
agent_dir="$HOME/Library/LaunchAgents"
log_dir="$HOME/Library/Logs/MCP_OZON"
domain="gui/$(id -u)"

backup_source="$project_root/scripts/backup-position-stack.sh"
verify_source="$project_root/scripts/verify-position-backup.sh"
quota_source="$project_root/position-monitor/quota-contract.sql"
health_source="$project_root/scripts/check-runtime-health.sh"
backup_template="$project_root/ops/macos/com.ofk.mcp-ozon-backup.plist.in"
health_template="$project_root/ops/macos/com.ofk.mcp-ozon-health.plist.in"
restore_template="$project_root/ops/macos/com.ofk.mcp-ozon-restore-verify.plist.in"

umask 077

# Empty retains automatic discovery. An explicit Docker named volume must also
# be safe to substitute into the XML plist and the sed replacement expression.
if [[ -n "$guard_volume" && ! "$guard_volume" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]]; then
  echo "MCP_BACKUP_GUARD_STATE_VOLUME must be a Docker named volume or empty for discovery" >&2
  exit 1
fi

if [[ "$(uname -s)" != "Darwin" ]]; then
  echo "operations LaunchAgent installer supports only macOS" >&2
  exit 1
fi

for path in \
  "$backup_source" "$verify_source" "$health_source" "$quota_source" \
  "$backup_template" "$health_template" "$restore_template" "$position_env_source" \
  "$project_root/scripts/reporting-health-contract.py" "$project_root/scripts/reporting-health.sql" \
  "$project_root/scripts/operations_notify.py" "$project_root/scripts/operations_heartbeat.py"; do
  if [[ ! -f "$path" || -L "$path" ]]; then
    echo "required installer input is unavailable or unsafe: $path" >&2
    exit 1
  fi
done

case "$allow_local_only" in
  true | false) ;;
  *)
    echo "MCP_BACKUP_ALLOW_LOCAL_ONLY must be true or false" >&2
    exit 1
    ;;
esac
case "$health_check_tunnel" in
  true | false) ;;
  *) echo "MCP_HEALTH_CHECK_TUNNEL must be true or false" >&2; exit 1 ;;
esac
if [[ ! "$hook_timeout" =~ ^[1-9][0-9]*$ ]] || ((hook_timeout > 30)); then
  echo "MCP_HEALTH_HOOK_TIMEOUT_SECONDS must be an integer from 1 to 30" >&2
  exit 1
fi
if [[ ! "$health_tunnel_poll_stale_seconds" =~ ^[1-9][0-9]*$ ]] \
  || ((health_tunnel_poll_stale_seconds > 600)); then
  echo "MCP_HEALTH_TUNNEL_POLL_STALE_SECONDS must be an integer from 1 to 600" >&2
  exit 1
fi
for csv_contract in "$health_required_services" "$health_required_launch_agents"; do
  if [[ ! "$csv_contract" =~ ^[A-Za-z0-9_.-]+(,[A-Za-z0-9_.-]+)*$ ]]; then
    echo "MCP_HEALTH_REQUIRED_SERVICES and MCP_HEALTH_REQUIRED_LAUNCH_AGENTS must be non-empty comma-separated identifiers" >&2
    exit 1
  fi
done
if [[ ! "$db_image" =~ ^postgres:[0-9]+-alpine([0-9]+\.[0-9]+)?@sha256:[0-9a-f]{64}$ ]]; then
  echo "the operations installer requires a pinned PostgreSQL image" >&2
  exit 1
fi
if [[ -n "$health_retired_wb_campaigns" ]] && {
  [[ ! "$health_retired_wb_campaigns" =~ ^[A-Za-z0-9_-]{1,128}:[1-9][0-9]{0,17}(,[A-Za-z0-9_-]{1,128}:[1-9][0-9]{0,17})*$ ]] \
    || ((${#health_retired_wb_campaigns} > 8192));
}; then
  echo "MCP_HEALTH_WB_RETIRED_CAMPAIGNS must contain bounded account:campaign identifiers" >&2
  exit 1
fi
reporting_scope='[]'
if [[ -n "$health_reporting_policy" || -n "$health_reporting_registry" ]]; then
  for path in "$health_reporting_policy" "$health_reporting_registry"; do
    if [[ ! -f "$path" || -L "$path" ]]; then
      echo "both reporting policy and registry must be regular files" >&2
      exit 1
    fi
  done
  reporting_scope="$(python3 "$project_root/scripts/reporting-health-contract.py" \
    "$health_reporting_policy" "$health_reporting_registry")"
fi
if [[ ",$health_required_services," == *,report-collector,* && "$reporting_scope" == '[]' ]]; then
  echo "a required report-collector needs an enabled reporting health policy and registry" >&2
  exit 1
fi
if [[ -z "$offsite_command" && "$allow_local_only" != true ]]; then
  echo "MCP_BACKUP_OFFSITE_COMMAND is required for scheduled production backups" >&2
  echo "set MCP_BACKUP_ALLOW_LOCAL_ONLY=true only to record an explicit accepted risk" >&2
  exit 1
fi

if [[ "$(/usr/bin/stat -f '%Lp' "$position_env_source")" != "600" ]]; then
  echo "database env must have mode 600: $position_env_source" >&2
  exit 1
fi

for path in "$recipients_file" "$identity_file"; do
  if [[ ! -f "$path" || -L "$path" ]]; then
    echo "backup age key file is missing: $path" >&2
    echo "create both first with: ./scripts/bootstrap-backup-age-key.sh" >&2
    exit 1
  fi
  if [[ "$(/usr/bin/stat -f '%Lp' "$path")" != "600" ]]; then
    echo "backup age key file must have mode 600: $path" >&2
    exit 1
  fi
done

for command in age age-keygen openssl; do
  if ! command -v "$command" >/dev/null 2>&1; then
    echo "$command is required for the authenticated backup round trip" >&2
    exit 1
  fi
done

for hook in "$notify_command" "$heartbeat_command" "$offsite_command"; do
  if [[ -n "$hook" && ! -x "$hook" ]]; then
    echo "notify, heartbeat and offsite hooks must each be one executable file: $hook" >&2
    exit 1
  fi
done

if [[ -z "$notify_command" ]]; then
  echo "warning: MCP_HEALTH_NOTIFY_COMMAND is unset." >&2
  echo "warning: findings will only reach $log_dir/health.log." >&2
fi

docker_bin="${DOCKER_BIN:-$(command -v docker || true)}"
if [[ -z "$docker_bin" || ! -x "$docker_bin" ]]; then
  echo "docker CLI is unavailable" >&2
  exit 1
fi
if ! "$docker_bin" info >/dev/null 2>&1; then
  echo "Docker Engine is unavailable" >&2
  exit 1
fi

mkdir -p "$runtime_dir" "$libexec_dir" "$agent_dir" "$log_dir" "$backup_dir"
chmod 700 "$runtime_dir" "$libexec_dir" "$backup_dir"
install -m 700 "$backup_source" "$libexec_dir/backup-position-stack.sh"
install -m 700 "$verify_source" "$libexec_dir/verify-position-backup.sh"
install -m 600 "$quota_source" "$libexec_dir/quota-contract.sql"
install -m 700 "$health_source" "$libexec_dir/check-runtime-health.sh"
if [[ -L "$position_env_target" ]]; then
  echo "persistent database env must not be a symlink" >&2
  exit 1
fi
if [[ ! "$position_env_source" -ef "$position_env_target" ]]; then
  install -m 600 "$position_env_source" "$position_env_target"
fi
chmod 600 "$position_env_target"
install -m 700 "$project_root/scripts/reporting-health-contract.py" "$libexec_dir/reporting-health-contract.py"
install -m 600 "$project_root/scripts/reporting-health.sql" "$libexec_dir/reporting-health.sql"
install -m 700 "$project_root/scripts/operations_notify.py" "$libexec_dir/operations_notify.py"
install -m 700 "$project_root/scripts/operations_heartbeat.py" "$libexec_dir/operations_heartbeat.py"
if [[ -n "$health_reporting_policy" ]]; then
  mkdir -p "$runtime_dir/ops"
  chmod 700 "$runtime_dir/ops"
  for metadata_kind in policy registry; do
    case "$metadata_kind" in
      policy) metadata_source="$health_reporting_policy" ;;
      registry) metadata_source="$health_reporting_registry" ;;
    esac
    metadata_target="$runtime_dir/ops/reporting-$metadata_kind.json"
    if [[ -L "$metadata_target" ]]; then
      echo "persistent reporting metadata must not be a symlink" >&2
      exit 1
    fi
    if [[ ! "$metadata_source" -ef "$metadata_target" ]]; then
      install -m 600 "$metadata_source" "$metadata_target"
    fi
    chmod 600 "$metadata_target"
  done
  health_reporting_policy="$runtime_dir/ops/reporting-policy.json"
  health_reporting_registry="$runtime_dir/ops/reporting-registry.json"
fi

render() {
  sed \
    -e "s|__RUNNER__|$1|g" \
    -e "s|__HOME__|$HOME|g" \
    -e "s|__LOG_DIR__|$log_dir|g" \
    -e "s|__RUNTIME_DIR__|$runtime_dir|g" \
    -e "s|__POSTGRES_IMAGE__|$db_image|g" \
    -e "s|__POSITION_ENV__|$position_env_target|g" \
    -e "s|__BACKUP_DIR__|$backup_dir|g" \
    -e "s|__GUARD_STATE_VOLUME__|$guard_volume|g" \
    -e "s|__AGE_RECIPIENTS_FILE__|$recipients_file|g" \
    -e "s|__AGE_IDENTITY_FILE__|$identity_file|g" \
    -e "s|__NOTIFY_COMMAND__|$notify_command|g" \
    -e "s|__HEARTBEAT_COMMAND__|$heartbeat_command|g" \
    -e "s|__HOOK_TIMEOUT__|$hook_timeout|g" \
    -e "s|__HEALTH_CHECK_TUNNEL__|$health_check_tunnel|g" \
    -e "s|__HEALTH_TUNNEL_URL_FILE__|$health_tunnel_url_file|g" \
    -e "s|__HEALTH_TUNNEL_POLL_STALE_SECONDS__|$health_tunnel_poll_stale_seconds|g" \
    -e "s|__OFFSITE_COMMAND__|$offsite_command|g" \
    -e "s|__ALLOW_LOCAL_ONLY__|$allow_local_only|g" \
    -e "s|__HEALTH_REQUIRED_SERVICES__|$health_required_services|g" \
    -e "s|__HEALTH_REQUIRED_LAUNCH_AGENTS__|$health_required_launch_agents|g" \
    -e "s|__HEALTH_REPORTING_POLICY__|$health_reporting_policy|g" \
    -e "s|__HEALTH_REPORTING_REGISTRY__|$health_reporting_registry|g" \
    -e "s|__HEALTH_RETIRED_WB_CAMPAIGNS__|$health_retired_wb_campaigns|g" \
    "$2"
}

temporary_backup_plist="$(mktemp "${TMPDIR:-/tmp}/mcp-ozon-backup.XXXXXX")"
temporary_health_plist="$(mktemp "${TMPDIR:-/tmp}/mcp-ozon-health.XXXXXX")"
temporary_restore_plist="$(mktemp "${TMPDIR:-/tmp}/mcp-ozon-restore.XXXXXX")"
# shellcheck disable=SC2317,SC2329 # Called indirectly by the EXIT trap.
cleanup() {
  rm -f "$temporary_backup_plist" "$temporary_health_plist" "$temporary_restore_plist"
}
trap cleanup EXIT

render "$libexec_dir/backup-position-stack.sh" "$backup_template" \
  >"$temporary_backup_plist"
render "$libexec_dir/check-runtime-health.sh" "$health_template" \
  >"$temporary_health_plist"
render "$libexec_dir/verify-position-backup.sh" "$restore_template" \
  >"$temporary_restore_plist"
plutil -lint "$temporary_backup_plist" "$temporary_health_plist" \
  "$temporary_restore_plist" >/dev/null

# Prove one full round trip before scheduling anything. A backup that has never
# been restored is not yet a backup.
echo "==> taking one backup"
MCP_OPS_POSTGRES_IMAGE="$db_image" \
MCP_BACKUP_POSITION_ENV="$position_env_target" \
MCP_BACKUP_AGE_RECIPIENTS_FILE="$recipients_file" \
MCP_BACKUP_DIR="$backup_dir" \
MCP_BACKUP_GUARD_STATE_VOLUME="$guard_volume" \
MCP_BACKUP_OFFSITE_COMMAND="$offsite_command" \
MCP_BACKUP_ALLOW_LOCAL_ONLY="$allow_local_only" \
  "$libexec_dir/backup-position-stack.sh"

echo "==> restoring it into a disposable database"
MCP_BACKUP_AGE_IDENTITY_FILE="$identity_file" \
MCP_BACKUP_DIR="$backup_dir" \
  "$libexec_dir/verify-position-backup.sh"

echo "==> running one health check"
health_status=0
MCP_OPS_POSTGRES_IMAGE="$db_image" \
MCP_HEALTH_POSITION_ENV="$position_env_target" \
MCP_BACKUP_DIR="$backup_dir" \
MCP_BACKUP_ALLOW_LOCAL_ONLY="$allow_local_only" \
MCP_HEALTH_REQUIRED_SERVICES="$health_required_services" \
MCP_HEALTH_REQUIRED_LAUNCH_AGENTS="$health_required_launch_agents" \
MCP_HEALTH_REPORTING_POLICY="$health_reporting_policy" \
MCP_HEALTH_REPORTING_REGISTRY="$health_reporting_registry" \
MCP_HEALTH_WB_RETIRED_CAMPAIGNS="$health_retired_wb_campaigns" \
MCP_HEALTH_CHECK_TUNNEL="$health_check_tunnel" \
MCP_HEALTH_TUNNEL_URL_FILE="$health_tunnel_url_file" \
MCP_HEALTH_TUNNEL_POLL_STALE_SECONDS="$health_tunnel_poll_stale_seconds" \
MCP_HEALTH_HOOK_TIMEOUT_SECONDS="$hook_timeout" \
MCP_HEALTH_SKIP_LAUNCH_AGENT_CHECK=true \
  "$libexec_dir/check-runtime-health.sh" || health_status=$?
if ((health_status > 1)); then
  echo "health check could not run; refusing to schedule it" >&2
  exit 1
fi

for label in \
  com.ofk.mcp-ozon-backup \
  com.ofk.mcp-ozon-health \
  com.ofk.mcp-ozon-restore-verify; do
  launchctl bootout "$domain/$label" >/dev/null 2>&1 || true
done
install -m 600 "$temporary_backup_plist" "$agent_dir/com.ofk.mcp-ozon-backup.plist"
install -m 600 "$temporary_health_plist" "$agent_dir/com.ofk.mcp-ozon-health.plist"
install -m 600 "$temporary_restore_plist" \
  "$agent_dir/com.ofk.mcp-ozon-restore-verify.plist"
launchctl bootstrap "$domain" "$agent_dir/com.ofk.mcp-ozon-backup.plist"
launchctl bootstrap "$domain" "$agent_dir/com.ofk.mcp-ozon-health.plist"
launchctl bootstrap "$domain" \
  "$agent_dir/com.ofk.mcp-ozon-restore-verify.plist"

echo
echo "Installed backup (daily 03:30), restore verification (Sunday 04:30),"
echo "and health monitoring (every 15 minutes)."
echo "Backups: $backup_dir"
echo "Logs:    $log_dir/backup.log, $log_dir/health.log"
if [[ "$health_status" -eq 1 ]]; then
  echo
  echo "The health check reported findings above; they are real and unresolved."
fi
