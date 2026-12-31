#!/usr/bin/env bash
# Exercise the installed host entry point without any network, daemon or SSH.
set -euo pipefail

project_root="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/mcp-host.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
export OLD_SHA NEW_SHA OLD_IMAGE NEW_IMAGE
OLD_SHA="$(printf 'a%.0s' {1..40})"
NEW_SHA="$(printf 'b%.0s' {1..40})"
OLD_IMAGE="ghcr.io/evil52/mcp-rust-runtime@sha256:$(printf '1%.0s' {1..64})"
NEW_IMAGE="ghcr.io/evil52/mcp-rust-runtime@sha256:$(printf '2%.0s' {1..64})"

mkdir -p "$work/bin"
cat >"$work/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ "$1 $2" == 'run download' ]]; then
  [[ "$3" == 22 && "$7" == "mcp-ozon-release-$NEW_SHA" && "$8" == --dir ]]
  echo '{"run_id":22}' >"$9/release.json"
  echo 22 >"$9/release-images.json"
  exit 0
fi
[[ "$1" == api ]]
case "$2" in
  */11) sha="$OLD_SHA" ;;
  */22) sha="$NEW_SHA" ;;
  *) exit 98 ;;
esac
jq -cn --arg sha "$sha" '{head_sha:$sha,head_branch:"master",
  path:".github/workflows/release.yml",status:"completed",conclusion:"success"}'
EOF
cat >"$work/bin/git" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ "$2" == fetch || "$2" == merge-base ]]
EOF
cat >"$work/verify" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ "$1" == server ]]
run="$(jq -er .run_id "$MCP_RELEASE_EVIDENCE")"
case "$run" in
  11) sha="$OLD_SHA"; image="$OLD_IMAGE" ;;
  22) sha="$NEW_SHA"; image="$NEW_IMAGE" ;;
  *) exit 97 ;;
esac
[[ "$0" == "$MCP_DEPLOY_ROOT/releases/$sha/scripts/verify-release-images.sh" ]]
[[ "$(cat "$MCP_RELEASE_IMAGE_LOCK")" == "$run" ]]
echo "verified $run" >>"$TRACE"
jq -cn --arg sha "$sha" --arg image "$image" '{git_sha:$sha,images:{server:$image}}'
EOF
cat >"$work/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -eu
case "$MCP_SERVER_IMAGE" in
  "$OLD_IMAGE") run=11; sha="$OLD_SHA" ;;
  "$NEW_IMAGE") run=22; sha="$NEW_SHA" ;;
  *) exit 96 ;;
esac
[[ "$1" == compose && " $* " == *" --project-name fixture "* ]]
[[ " $* " == *" --file $MCP_DEPLOY_ROOT/releases/$sha/compose.production.yaml "* ]]
case " $* " in
  *" ps "*)
    if [[ "$SCENARIO" == untracked ]]; then echo "existing"; fi ;;
  *" config "*)
    # The unprivileged edge has a different UID and sees only this bind mount.
    config="$MCP_DEPLOY_ROOT/releases/$sha/deploy/Caddyfile"
    if [[ -z "$(find "$config" -type f -perm 0644 -print)" ]]; then
      echo "Caddy cannot read release $run as UID 10002" >&2
      exit 92
    fi ;;
  *" up "*)
    [[ " $* " == *" --no-build "* && " $* " == *" --wait "* ]]
    echo "up $run" >>"$TRACE"
    echo "$run" >"$MCP_DEPLOY_ROOT/live"
    if [[ "$SCENARIO" == compose && "$run" == 22 ]]; then exit 3; fi ;;
  *" stop "*)
    echo "stop $run" >>"$TRACE"
    if [[ "$SCENARIO" == stop_failed ]]; then exit 6; fi
    echo stopped >"$MCP_DEPLOY_ROOT/live" ;;
  *) exit 95 ;;
esac
EOF
cat >"$work/bin/curl" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ "${*: -1}" == https://mcp.example.org/.well-known/oauth-protected-resource ]]
run="$(cat "$MCP_DEPLOY_ROOT/live")"
echo "public $run" >>"$TRACE"
if [[ "$SCENARIO" == broken || "$SCENARIO" == stop_failed || "$SCENARIO" == initial ]]; then
  exit 7
elif [[ "$run" == 22 && "$SCENARIO" == metadata ]]; then
  echo '{"resource":"https://other.example.org/mcp"}'
elif [[ "$run" == 22 && "$SCENARIO" == ambiguous ]]; then
  echo '{"resource":"https://other.example.org/mcp"}'
  echo '{"resource":"https://mcp.example.org/mcp"}'
else
  echo '{"resource":"https://mcp.example.org/mcp"}'
fi
EOF
cat >"$work/bin/mv" <<'EOF'
#!/usr/bin/env bash
if [[ "$SCENARIO" == marker_failed ]]; then exit 9; fi
exec /bin/mv "$@"
EOF
cat >"$work/bin/flock" <<'EOF'
#!/usr/bin/env bash
[[ "$*" == "-w 30 9" ]]
EOF
chmod 700 "$work/bin/"*

test_host() {
  local scenario="$1" expected="$2" root="$work/$1" rc=0 run sha
  mkdir -p "$root/source.git"
  : >"$root/host.env"
  : >"$root/trace"
  for run in 11 22; do
    if [[ "$run" == 11 ]]; then sha="$OLD_SHA"; else sha="$NEW_SHA"; fi
    mkdir -p "$root/releases/$sha/scripts" "$root/releases/$sha/deploy"
    (umask 077; printf '# fixture\n' >"$root/releases/$sha/deploy/Caddyfile")
    cp "$work/verify" "$root/releases/$sha/scripts/verify-release-images.sh"
    if [[ "$scenario" == bootstrap ]]; then continue; fi
    mkdir -p "$root/archive/$run"
    printf '{"run_id":%s}\n' "$run" >"$root/archive/$run/release.json"
    echo "$run" >"$root/archive/$run/release-images.json"
  done
  case "$scenario" in
    initial|stop_failed|untracked|bootstrap) ;;
    malformed) echo "not-a-release" >"$root/current" ;;
    *) echo "$OLD_SHA 11" >"$root/current" ;;
  esac
  if [[ "$scenario" == invalid ]]; then echo invalid >"$root/archive/11/release-images.json"; fi
  if [[ "$scenario" == bad_target ]]; then echo invalid >"$root/archive/22/release-images.json"; fi
  if [[ "$scenario" == linked_config ]]; then
    chmod 0600 "$root/host.env"
    ln -sf "$root/host.env" "$root/releases/$OLD_SHA/deploy/Caddyfile"
  fi
  env -i PATH="$work/bin:$PATH" MCP_DEPLOY_ROOT="$root" MCP_PUBLIC_HOST=mcp.example.org \
    MCP_DEPLOY_PROJECT=fixture MCP_DEPLOY_SETTINGS="$root/host.env" TRACE="$root/trace" \
    OLD_SHA="$OLD_SHA" NEW_SHA="$NEW_SHA" OLD_IMAGE="$OLD_IMAGE" NEW_IMAGE="$NEW_IMAGE" \
    SCENARIO="$scenario" SSH_ORIGINAL_COMMAND="deploy-mcp $NEW_SHA 22" \
    bash "$project_root/scripts/deploy-mcp-host.sh" >"$root/log" 2>&1 || rc=$?
  printf 'testing %s (exit %s)\n' "$scenario" "$rc"
  if [[ "$expected" != "$rc" ]]; then cat "$root/log" >&2; return 1; fi
  case "$scenario" in
    linked_config)
      [[ ! -e "$root/live" && -n "$(find "$root/host.env" -type f -perm 0600 -print)" ]] ;;
    success|bootstrap)
      [[ "$(cat "$root/current")" == "$NEW_SHA 22" ]]
      [[ "$(cat "$root/archive/22/release-images.json")" == 22 ]]
      [[ "$(tail -2 "$root/trace")" == $'up 22\npublic 22' ]] ;;
    initial)
      [[ ! -e "$root/current" && "$(cat "$root/live")" == stopped ]]
      [[ "$(tail -1 "$root/trace")" == "stop 22" ]]
      if grep -q 'rollback failed' "$root/log"; then return 1; fi
      grep -q 'no previous release' "$root/log" ;;
    stop_failed)
      [[ ! -e "$root/current" ]]
      [[ "$(tail -1 "$root/trace")" == "stop 22" ]]
      grep -q 'rollback failed' "$root/log" ;;
    malformed|invalid|untracked|bad_target)
      [[ ! -e "$root/live" ]] ;;
    *)
      [[ "$(cat "$root/current")" == "$OLD_SHA 11" ]]
      [[ "$(head -2 "$root/trace" | sort)" == $'verified 11\nverified 22' ]]
      [[ "$(sed -n '3p' "$root/trace")" == 'up 22' ]]
      [[ "$(tail -2 "$root/trace")" == $'up 11\npublic 11' ]]
      if [[ "$scenario" == broken ]]; then
        grep -q 'rollback failed' "$root/log"
      else
        grep -q 'rollback verified' "$root/log"
      fi ;;
  esac
}

test_host success 0
test_host metadata 1
test_host compose 1
test_host marker_failed 1
test_host broken 2
test_host initial 1
test_host stop_failed 2
test_host bootstrap 0
test_host untracked 1
test_host invalid 1
test_host bad_target 1
test_host malformed 1
test_host ambiguous 1
test_host linked_config 1
echo 'Host deployment and rollback contract passed.'
