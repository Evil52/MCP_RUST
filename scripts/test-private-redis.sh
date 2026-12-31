#!/usr/bin/env bash

set -euo pipefail

scratch="$(mktemp -d)"
export MCP_REDIS_ACL_HOST="$scratch/redis.acl"
compose=(docker compose --env-file /dev/null -p "mcp-redis-ci-$$" -f compose.redis.yaml)
cleanup() {
  "${compose[@]}" down >/dev/null 2>&1 || true
  rm -rf -- "$scratch"
}
trap cleanup EXIT

# These credentials exist only for the life of this isolated instance.
password="$(openssl rand -hex 32)"
password_hash="$(printf '%s' "$password" | sha256sum | cut -d' ' -f1)"
printf 'user default off resetpass -@all\nuser cache on #%s ~mcp:cache:* -@all +ping +get +set +ttl\n' \
  "$password_hash" > "$MCP_REDIS_ACL_HOST"
# The directory is private on the host. The unprivileged container reads the
# specific bind-mounted file, which contains only the ephemeral hash.
chmod 0444 "$MCP_REDIS_ACL_HOST"
"${compose[@]}" config --format json \
  | jq -e '(.services.redis.ports // [] | length == 0)
    and .networks.redis_private.internal == true' >/dev/null
"${compose[@]}" up --detach --wait --wait-timeout 60

export REDISCLI_AUTH="$password"
redis() {
  "${compose[@]}" exec -T -e REDISCLI_AUTH redis redis-cli --raw --user cache "$@"
}
test "$(redis ping)" = PONG
test "$(redis set mcp:cache:fixture value EX 10)" = OK
test "$(redis get mcp:cache:fixture)" = value
ttl="$(redis ttl mcp:cache:fixture)"
[[ "$ttl" =~ ^[0-9]+$ && "$ttl" -le 10 ]]
redis get another:namespace | grep '^NOPERM' >/dev/null
redis config get maxmemory | grep '^NOPERM' >/dev/null
test "$(redis set mcp:cache:expiring value EX 1)" = OK
sleep 2
test -z "$(redis get mcp:cache:expiring)"

# Volatile cache entries disappear across restarts. The ACL must survive.
test "$(redis set mcp:cache:before-restart value EX 300)" = OK
"${compose[@]}" restart redis
for _ in {1..15}; do
  if [[ "$(redis ping 2>/dev/null)" == PONG ]]; then break; fi
  sleep 1
done
test "$(redis ping)" = PONG
test -z "$(redis get mcp:cache:before-restart)"
redis get another:namespace | grep '^NOPERM' >/dev/null
test "$(redis set mcp:cache:restored value EX 30)" = OK
