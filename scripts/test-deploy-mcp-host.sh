#!/usr/bin/env bash
# Exercise the installed host entry point without any network, daemon or SSH.
# Bash 3.2 does not apply errexit to a failed [[ ... ]] assertion.
set -euo pipefail

project_root="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/mcp-host.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
export OLD_SHA NEW_SHA OLD_IMAGE NEW_IMAGE
OLD_SHA="$(printf 'a%.0s' {1..40})"
NEW_SHA="$(printf 'b%.0s' {1..40})"
OLD_IMAGE="ghcr.io/evil52/mcp-rust-runtime@sha256:$(printf '1%.0s' {1..64})"
NEW_IMAGE="ghcr.io/evil52/mcp-rust-runtime@sha256:$(printf '2%.0s' {1..64})"
OLD_EDGE="caddy:2-alpine@sha256:$(printf '3%.0s' {1..64})"
NEW_EDGE="caddy:2-alpine@sha256:$(printf '4%.0s' {1..64})"

mkdir -p "$work/bin"
cp "$project_root/scripts/deploy-mcp-host.sh" "$work/bin/"
cat >"$work/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ ! -e "$MCP_DEPLOY_ROOT/live" ]] || exit 91
if [[ "$1 $2" == 'run download' ]]; then
  [[ "$3" == 22 && "$7" == "mcp-ozon-release-$NEW_SHA" && "$8" == --dir ]] || exit 1
  echo '{"run_id":22}' >"$9/release.json"
  echo 22 >"$9/release-images.json"
  exit 0
fi
[[ "$1" == api ]] || exit 1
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
[[ ! -e "$MCP_DEPLOY_ROOT/live" ]] || exit 91
[[ "$2" == fetch || "$2" == merge-base ]] || exit 1
EOF
cat >"$work/bin/verify-release-images.sh" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ ! -e "$MCP_DEPLOY_ROOT/live" ]] || exit 91
[[ "$1" == --checkout && "$3" == server ]] || exit 1
run="$(jq -er .run_id "$MCP_RELEASE_EVIDENCE")"
case "$run" in
  11) sha="$OLD_SHA"; image="$OLD_IMAGE" ;;
  22) sha="$NEW_SHA"; image="$NEW_IMAGE" ;;
  *) exit 97 ;;
esac
[[ "$2" == "$MCP_DEPLOY_ROOT/releases/$sha" ]] || exit 1
if [[ "$SCENARIO" == "unsigned_$run" ]]; then
  echo "unverified signature $run" >>"$TRACE"
  exit 1
fi
[[ "$(cat "$MCP_RELEASE_IMAGE_LOCK")" == "$run" ]] || exit 1
echo "verified $run" >>"$TRACE"
jq -cn --arg sha "$sha" --arg image "$image" '{git_sha:$sha,images:{server:$image}}'
EOF
cat >"$work/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ "$1" == image || "$1" == pull ]]; then
  case "${*: -1}" in
    "$OLD_EDGE") run=11 ;;
    "$NEW_EDGE") run=22 ;;
    *) exit 96 ;;
  esac
  if [[ "$1 $2" == 'image inspect' ]]; then
    [[ -e "$MCP_DEPLOY_ROOT/edge-$run" ]] || exit 1
  else
    [[ ! -e "$MCP_DEPLOY_ROOT/live" ]] || exit 91
    echo "pull $run" >>"$TRACE"
    case "$SCENARIO" in
      pull_edges) : >"$MCP_DEPLOY_ROOT/edge-$run" ;;
      pull_without_cache) ;;
      *) exit 1 ;;
    esac
  fi
  exit 0
fi
case "$MCP_SERVER_IMAGE" in
  "$OLD_IMAGE") run=11; sha="$OLD_SHA"; edge="$OLD_EDGE" ;;
  "$NEW_IMAGE") run=22; sha="$NEW_SHA"; edge="$NEW_EDGE" ;;
  *) exit 96 ;;
esac
[[ "$1" == compose && " $* " == *" --project-name fixture "* ]] || exit 1
[[ " $* " == *" --file $MCP_DEPLOY_ROOT/releases/$sha/compose.production.yaml "* ]] || exit 1
case " $* " in
  *" ps "*)
    if [[ "$SCENARIO" == untracked ]]; then echo "existing"; fi ;;
  *" config "*)
    # The unprivileged edge has a different UID and sees only this bind mount.
    config="$MCP_DEPLOY_ROOT/releases/$sha/deploy/Caddyfile"
    if [[ -z "$(find "$config" -type f -perm 0644 -print)" ]]; then
      echo "Caddy cannot read release $run as UID 10002" >&2
      exit 92
    fi
    if [[ " $* " == *" --format json "* ]]; then
      if [[ "$SCENARIO" == wrong_server && "$run" == 11 ]]; then MCP_SERVER_IMAGE="$NEW_IMAGE"; fi
      jq -cn --arg server "$MCP_SERVER_IMAGE" --arg edge "$edge" \
        '{services:{server:{image:$server},edge:{image:$edge}}}'
    fi ;;
  *" up "*)
    [[ " $* " == *" --no-build "* && " $* " == *" --wait "* ]] || exit 1
    if [[ " $* " != *" --pull never "* ]]; then
      echo "up $run may access the registry" >&2
      exit 1
    fi
    echo "up $run" >>"$TRACE"
    echo "$run" >"$MCP_DEPLOY_ROOT/live"
    if [[ "$SCENARIO" == compose && "$run" == 22 ]]; then exit 3; fi ;;
  *" exec "*)
    [[ " $* " == *" exec -T edge wget "* && "${*: -1}" == http://server:8787/readyz ]] || exit 95
    [[ "$(cat "$MCP_DEPLOY_ROOT/live")" == "$run" ]] || exit 95
    echo "readyz $run" >>"$TRACE"
    if [[ "$SCENARIO" == unready_both || ( "$run" == 22 && "$SCENARIO" == unready ) ]]; then
      echo "wget: server returned error: HTTP/1.1 503 Service Unavailable" >&2
      exit 1
    fi
    echo ready ;;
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
[[ "${*: -1}" == https://mcp.example.org/.well-known/oauth-protected-resource ]] || exit 1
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
[[ "$*" == "-w 30 9" ]] || exit 1
EOF
chmod 700 "$work/bin/"*

test_host() {
  local scenario="$1" expected="$2" root="$work/$1" rc=0 run sha
  mkdir -p "$root/source.git"
  : >"$root/host.env"
  : >"$root/trace"
  for run in 11 22; do
    if [[ "$run" == 11 ]]; then sha="$OLD_SHA"; else sha="$NEW_SHA"; fi
    case "$scenario:$run" in
      missing_old_edge:11|missing_new_edge:22|pull_without_cache:22|pull_edges:*) ;;
      *) : >"$root/edge-$run" ;;
    esac
    mkdir -p "$root/releases/$sha/scripts" "$root/releases/$sha/deploy"
    (umask 077; printf '# fixture\n' >"$root/releases/$sha/deploy/Caddyfile")
    # An archived checkout may predate the signature requirement.
    printf 'echo "historical verifier invoked" >&2\nexit 94\n' >"$root/releases/$sha/scripts/verify-release-images.sh"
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
    OLD_EDGE="$OLD_EDGE" NEW_EDGE="$NEW_EDGE" \
    SCENARIO="$scenario" SSH_ORIGINAL_COMMAND="deploy-mcp $NEW_SHA 22" \
    bash "$work/bin/deploy-mcp-host.sh" >"$root/log" 2>&1 || rc=$?
  printf 'testing %s (exit %s)\n' "$scenario" "$rc"
  if [[ "$expected" != "$rc" ]]; then cat "$root/log" >&2; return 1; fi
  case "$scenario" in
    unsigned_*)
      [[ "$(cat "$root/current")" == "$OLD_SHA 11" && ! -e "$root/live" ]] || return 1
      grep -qx "unverified signature ${scenario#unsigned_}" "$root/trace" ;;
    unpinned_edge|wrong_server)
      [[ "$(cat "$root/current")" == "$OLD_SHA 11" && ! -e "$root/live" ]] || return 1
      grep -q 'digest' "$root/log" ;;
    missing_old_edge|missing_new_edge|pull_without_cache)
      [[ "$(cat "$root/current")" == "$OLD_SHA 11" && ! -e "$root/live" ]] || return 1
      if [[ "$scenario" == missing_old_edge ]]; then
        grep -qx 'pull 11' "$root/trace"
      else
        grep -qx 'pull 22' "$root/trace"
      fi
      if grep -q '^up ' "$root/trace"; then return 1; fi ;;
    linked_config)
      [[ ! -e "$root/live" && -n "$(find "$root/host.env" -type f -perm 0600 -print)" ]] || return 1 ;;
    success|bootstrap|pull_edges)
      [[ "$(cat "$root/current")" == "$NEW_SHA 22" ]] || return 1
      [[ "$(cat "$root/archive/22/release-images.json")" == 22 ]] || return 1
      if [[ "$scenario" == pull_edges ]]; then
        [[ "$(grep '^pull ' "$root/trace" | sort)" == $'pull 11\npull 22' ]] || return 1
      fi
      [[ "$(tail -3 "$root/trace")" == $'up 22\npublic 22\nreadyz 22' ]] || return 1 ;;
    initial)
      [[ ! -e "$root/current" && "$(cat "$root/live")" == stopped ]] || return 1
      [[ "$(tail -1 "$root/trace")" == "stop 22" ]] || return 1
      if grep -q 'rollback failed' "$root/log"; then return 1; fi
      grep -q 'no previous release' "$root/log" ;;
    stop_failed)
      [[ ! -e "$root/current" ]] || return 1
      [[ "$(tail -1 "$root/trace")" == "stop 22" ]] || return 1
      grep -q 'rollback failed' "$root/log" ;;
    malformed|invalid|untracked|bad_target)
      [[ ! -e "$root/live" ]] || return 1 ;;
    *)
      [[ "$(cat "$root/current")" == "$OLD_SHA 11" ]] || return 1
      [[ "$(head -2 "$root/trace" | sort)" == $'verified 11\nverified 22' ]] || return 1
      [[ "$(sed -n '3p' "$root/trace")" == 'up 22' ]] || return 1
      if [[ "$scenario" == broken ]]; then
        [[ "$(tail -2 "$root/trace")" == $'up 11\npublic 11' ]] || return 1
      else
        [[ "$(tail -3 "$root/trace")" == $'up 11\npublic 11\nreadyz 11' ]] || return 1
      fi
      if [[ "$scenario" == unready* ]]; then
        [[ "$(sed -n '4,5p' "$root/trace")" == $'public 22\nreadyz 22' ]] || return 1
        grep -q '503 Service Unavailable' "$root/log"
      fi
      if [[ "$scenario" == broken || "$scenario" == unready_both ]]; then
        grep -q 'rollback failed' "$root/log"
      else
        grep -q 'rollback verified' "$root/log"
      fi ;;
  esac
}

test_host unsigned_11 1
test_host unsigned_22 1
test_host unready 1
test_host unready_both 2
test_host success 0
test_host wrong_server 1
test_host pull_edges 0
OLD_EDGE="caddy:2-alpine" test_host unpinned_edge 1
test_host pull_without_cache 1
test_host missing_old_edge 1
test_host missing_new_edge 1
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
