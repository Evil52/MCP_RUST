#!/usr/bin/env bash

set -euo pipefail

: "${DEPLOY_SSH_KEY:?configure the deployment environment SSH key}"
: "${DEPLOY_KNOWN_HOSTS:?configure the verified deployment host key}"
if [[ ! "${GITHUB_SHA:-}" =~ ^[0-9a-f]{40}$ \
   || ! "${DEPLOY_RELEASE_RUN_ID:-}" =~ ^[1-9][0-9]*$ \
   || ! "${DEPLOY_HOST:-}" =~ ^[A-Za-z0-9][A-Za-z0-9.-]*$ \
   || ! "${DEPLOY_USER:-}" =~ ^[a-z_][a-z0-9_-]*$ ]]; then
  echo 'Invalid deployment revision, workflow run or SSH destination.' >&2
  exit 1
fi

umask 077
ssh_dir="$(mktemp -d)"
trap 'rm -rf -- "$ssh_dir"' EXIT
printf '%s\n' "$DEPLOY_SSH_KEY" > "$ssh_dir/identity"
printf '%s\n' "$DEPLOY_KNOWN_HOSTS" > "$ssh_dir/known_hosts"
unset DEPLOY_SSH_KEY
ssh -T -F /dev/null -i "$ssh_dir/identity" \
  -o BatchMode=yes -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes \
  -o UserKnownHostsFile="$ssh_dir/known_hosts" -o GlobalKnownHostsFile=/dev/null \
  -o ConnectTimeout=10 -o ServerAliveInterval=20 -o ServerAliveCountMax=3 \
  "$DEPLOY_USER@$DEPLOY_HOST" "deploy-mcp $GITHUB_SHA $DEPLOY_RELEASE_RUN_ID"
