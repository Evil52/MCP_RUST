#!/usr/bin/env bash

set -euo pipefail

# Install outside the release checkout and bind the SSH key to this command.
# Operators can pass an older verified SHA and run ID directly for rollback.
command_text="${SSH_ORIGINAL_COMMAND:-deploy-mcp ${1:-} ${2:-}}"
if [[ ! "$command_text" =~ ^deploy-mcp\ ([0-9a-f]{40})\ ([1-9][0-9]*)$ ]]; then
  echo 'Expected deploy-mcp followed by a full Git SHA and Release CD run ID.' >&2
  exit 64
fi
sha="${BASH_REMATCH[1]}"
run_id="${BASH_REMATCH[2]}"
repo=Evil52/MCP_RUST
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

settings="${MCP_DEPLOY_SETTINGS:-/etc/mcp-deploy/host.env}"
set -a
# shellcheck source=/dev/null
source "$settings"
set +a
: "${MCP_DEPLOY_ROOT:?set the persistent release directory}"
: "${MCP_DEPLOY_PROJECT:?set the dedicated Compose project name}"
: "${MCP_PUBLIC_HOST:?set the public MCP hostname}"
if [[ ! "$MCP_PUBLIC_HOST" =~ ^[a-zA-Z0-9.-]+$ ]]; then
  echo 'Expected a plain DNS hostname.' >&2
  exit 64
fi

umask 077
mkdir -p "$MCP_DEPLOY_ROOT/releases"
exec 9>"$MCP_DEPLOY_ROOT/deployment.lock"
flock -w 30 9

current="$MCP_DEPLOY_ROOT/current"
previous_sha=''
previous_run=''
if [[ -e "$current" || -L "$current" ]]; then
  if [[ ! -f "$current" || -L "$current" ]]; then
    echo 'Expected a regular deployment marker.' >&2
    exit 1
  fi
  marker="$(cat "$current")"
  if [[ ! "$marker" =~ ^([0-9a-f]{40})\ ([1-9][0-9]*)$ ]]; then
    echo 'Refusing to replace a deployment with an invalid current marker.' >&2
    exit 1
  fi
  previous_sha="${BASH_REMATCH[1]}"
  previous_run="${BASH_REMATCH[2]}"
fi

mirror="$MCP_DEPLOY_ROOT/source.git"
if [[ ! -d "$mirror" ]]; then
  git init --bare "$mirror"
fi
git --git-dir="$mirror" fetch --no-tags "https://github.com/$repo.git" refs/heads/master:refs/heads/master

compose_release() {
  local checkout="$MCP_DEPLOY_ROOT/releases/$1" image="$2"
  shift 2
  MCP_SERVER_IMAGE="$image" docker compose --env-file /dev/null \
    --project-name "$MCP_DEPLOY_PROJECT" --project-directory "$checkout" \
    --file "$checkout/compose.production.yaml" "$@"
}

# Both the candidate and the recovery image must pass the same checks before
# the first change to the running project. Keep the resolved digests in memory.
prepare_release() {
  local revision="$1" run="$2" checkout archive evidence record downloaded=false
  gh api "repos/$repo/actions/runs/$run" | jq -e --arg sha "$revision" '
    .head_sha == $sha and .head_branch == "master"
    and .path == ".github/workflows/release.yml"
    and .status == "completed" and .conclusion == "success"
  ' >/dev/null
  git --git-dir="$mirror" merge-base --is-ancestor "$revision" refs/heads/master
  checkout="$MCP_DEPLOY_ROOT/releases/$revision"
  if [[ ! -d "$checkout" ]]; then
    git --git-dir="$mirror" worktree add --detach "$checkout" "$revision"
  fi
  evidence="$(mktemp -d "$work/evidence.XXXXXXXX")"
  archive="$MCP_DEPLOY_ROOT/archive/$run"
  if [[ -f "$archive/release.json" && -f "$archive/release-images.json" ]]; then
    cp -- "$archive/release.json" "$archive/release-images.json" "$evidence/"
  else
    gh run download "$run" --repo "$repo" --name "mcp-ozon-release-$revision" --dir "$evidence"
    downloaded=true
  fi
  test "$(jq -er .run_id "$evidence/release.json")" = "$run"
  # Use the same host-installed verification policy for both checkouts,
  # including archived releases that only checked provenance at installation.
  record="$(MCP_RELEASE_EVIDENCE="$evidence/release.json" \
    MCP_RELEASE_IMAGE_LOCK="$evidence/release-images.json" \
    bash "$script_dir/verify-release-images.sh" --checkout "$checkout" server)"
  verified_image="$(jq -er --arg sha "$revision" 'select(.git_sha == $sha) | .images.server' <<<"$record")"
  # Git honours umask 077. The edge runs as UID 10002 and only sees this
  # public, tracked file as a read-only mount, not the private release tree.
  local edge_config="$checkout/deploy/Caddyfile"
  if [[ -L "$checkout" || -L "$checkout/deploy" || -L "$edge_config" || ! -f "$edge_config" ]]; then
    echo 'Expected a regular release Caddyfile.' >&2
    exit 1
  fi
  chmod 0644 "$edge_config"
  # verify-release-images has pulled and inspected the server. Check that
  # Compose uses it and prepare the edge from this specific Git checkout.
  local edge_image
  if ! edge_image="$(compose_release "$revision" "$verified_image" config --format json \
    | jq -er --arg server "$verified_image" 'select(.services.server.image == $server) | .services.edge.image')"; then
    echo "Expected the verified server digest and an edge image in Compose for $revision." >&2
    exit 1
  fi
  if [[ ! "$edge_image" =~ ^[a-z0-9][a-zA-Z0-9._:/-]*@sha256:[0-9a-f]{64}$ ]]; then
    echo "Expected an edge image pinned by digest for $revision." >&2
    exit 1
  fi
  if ! docker image inspect "$edge_image" >/dev/null 2>&1; then
    docker pull "$edge_image" >&2
    docker image inspect "$edge_image" >/dev/null
  fi
  if [[ "$downloaded" == true ]]; then
    mkdir -p "$archive"
    install -m 0600 "$evidence/release.json" "$evidence/release-images.json" "$archive/"
  fi
}

activate_release() {
  local readiness
  compose_release "$1" "$2" up --detach --no-build --pull never --wait --wait-timeout 120 || return 1
  curl --fail --silent --show-error --max-time 10 --retry 5 --retry-all-errors \
    "https://$MCP_PUBLIC_HOST/.well-known/oauth-protected-resource" \
    | jq -se --arg resource "https://$MCP_PUBLIC_HOST/mcp" \
      'length == 1 and .[0].resource == $resource' >/dev/null || return 1
  # The public route deliberately excludes diagnostics. Probe the running
  # server from the edge network after the public TLS and metadata checks.
  readiness="$(compose_release "$1" "$2" exec -T edge wget -T 5 -O - http://server:8787/readyz)" || return 1
  if [[ "$readiness" != ready ]]; then
    echo "Unexpected readiness response for $1." >&2
    return 1
  fi
}

recover_release() {
  if [[ -z "$previous_sha" ]]; then
    echo 'First deployment failed, no previous release. Stopping the new project.' >&2
    # A bare return in an EXIT trap can inherit the original failure on Bash 5.2.
    compose_release "$sha" "$candidate_image" stop || return 1
    return 0
  fi
  echo "Deployment failed, restoring $previous_sha from run $previous_run." >&2
  activate_release "$previous_sha" "$previous_image" || return 1
  echo "Server rollback verified for $previous_sha." >&2
}

finish_deployment() {
  local status="$1"
  if [[ -f "$work/current" ]]; then
    if recover_release; then
      status=1
    else
      echo "Server rollback failed. Verify the running project manually." >&2
      status=2
    fi
  fi
  rm -rf -- "$work"
  exit "$status"
}

work="$(mktemp -d "$MCP_DEPLOY_ROOT/.deployment.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
prepare_release "$sha" "$run_id"
candidate_image="$verified_image"
if [[ -n "$previous_sha" ]]; then
  prepare_release "$previous_sha" "$previous_run"
  previous_image="$verified_image"
else
  existing="$(compose_release "$sha" "$candidate_image" ps --all --quiet)"
  if [[ -n "$existing" ]]; then
    echo 'Project exists without a current marker. Reconcile the host before deploying.' >&2
    exit 1
  fi
fi

# The marker rename is the commit point. Until then every failure, including
# interruption or a failed rename, must recover under the same exclusive lock.
printf '%s %s\n' "$sha" "$run_id" > "$work/current"
trap 'exit 1' HUP INT TERM
trap 'finish_deployment "$?"' EXIT
activate_release "$sha" "$candidate_image"
mv -f "$work/current" "$current"
