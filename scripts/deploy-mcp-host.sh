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

gh api "repos/$repo/actions/runs/$run_id" | jq -e --arg sha "$sha" '
  .head_sha == $sha and .head_branch == "master"
  and .path == ".github/workflows/release.yml"
  and .status == "completed" and .conclusion == "success"
' >/dev/null

mirror="$MCP_DEPLOY_ROOT/source.git"
if [[ ! -d "$mirror" ]]; then
  git init --bare "$mirror"
fi
git --git-dir="$mirror" fetch --no-tags "https://github.com/$repo.git" refs/heads/master:refs/heads/master
git --git-dir="$mirror" merge-base --is-ancestor "$sha" refs/heads/master
checkout="$MCP_DEPLOY_ROOT/releases/$sha"
if [[ ! -d "$checkout" ]]; then
  git --git-dir="$mirror" worktree add --detach "$checkout" "$sha"
fi

evidence="$(mktemp -d "$MCP_DEPLOY_ROOT/.evidence.XXXXXXXX")"
trap 'rm -rf -- "$evidence"' EXIT
archive="$MCP_DEPLOY_ROOT/archive/$run_id"
if [[ -f "$archive/release.json" && -f "$archive/release-images.json" ]]; then
  cp -- "$archive/release.json" "$archive/release-images.json" "$evidence/"
else
  gh run download "$run_id" --repo "$repo" --name "mcp-ozon-release-$sha" --dir "$evidence"
fi
export MCP_RELEASE_EVIDENCE="$evidence/release.json"
export MCP_RELEASE_IMAGE_LOCK="$evidence/release-images.json"
test "$(jq -er .run_id "$MCP_RELEASE_EVIDENCE")" = "$run_id"
record="$(bash "$checkout/scripts/verify-release-images.sh" server)"
MCP_SERVER_IMAGE="$(jq -er .images.server <<<"$record")"
export MCP_SERVER_IMAGE
mkdir -p "$archive"
install -m 0600 "$MCP_RELEASE_EVIDENCE" "$MCP_RELEASE_IMAGE_LOCK" "$archive/"

compose=(docker compose --env-file /dev/null --project-name "$MCP_DEPLOY_PROJECT"
  --project-directory "$checkout" --file "$checkout/compose.production.yaml")
"${compose[@]}" up --detach --no-build --wait --wait-timeout 120

# The origin readiness check comes from the Docker image. Validate the public
# certificate and protected resource route before recording the new revision.
resource="https://$MCP_PUBLIC_HOST/mcp"
curl --fail --silent --show-error --max-time 10 --retry 5 --retry-all-errors \
  "https://$MCP_PUBLIC_HOST/.well-known/oauth-protected-resource" \
  | jq -e --arg resource "$resource" '.resource == $resource' >/dev/null
printf '%s %s\n' "$sha" "$run_id" > "$MCP_DEPLOY_ROOT/current.tmp"
mv -f "$MCP_DEPLOY_ROOT/current.tmp" "$MCP_DEPLOY_ROOT/current"
