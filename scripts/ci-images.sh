#!/usr/bin/env bash
set -euo pipefail

# Run the same inventory through each independent CI step. The schema
# test already builds the position database and keeps that exact image.
mode=${1:-}
image() {
  local tag="$1"
  case "$mode" in
    build)
      if [[ "$tag" == mcp-ozon-position-db:ci ]]; then
        return 0
      fi
      docker build --pull \
        --build-arg "MCP_RELEASE_GIT_SHA=${RELEASE_SHA:?}" \
        --tag "$tag" --file "$2" .
      ;;
    revision)
      local actual
      actual="$(docker image inspect \
        --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' \
        "$tag")"
      test "$actual" = "${RELEASE_SHA:?}"
      ;;
    scan)
      trivy image \
        --scanners vuln,secret \
        --severity HIGH,CRITICAL \
        --exit-code 1 \
        "$tag"
      ;;
  esac
}

smoke_runtime() {
  local image="$1"
  local binary="$2"
  local path="/usr/local/bin/$binary"
  local output
  output="$(docker run --rm \
    --network none \
    --read-only \
    --cap-drop ALL \
    --security-opt no-new-privileges=true \
    --entrypoint /bin/sh "$image" -ec '
      bundle=/etc/ssl/certs/ca-certificates.crt
      test -r "$bundle"
      test -s "$bundle"
      grep -q "^-----BEGIN CERTIFICATE-----$" "$bundle"
      exec "$1" --version
    ' sh "$path")"
  test "$output" = "$binary $package_version"
}

case "$mode" in
  build|revision|scan)
    image mcp-ozon:ci Dockerfile
    image mcp-ozon-control:ci Dockerfile.control
    image mcp-ozon-position-db:ci
    image mcp-ozon-position-collector:ci Dockerfile.position-collector
    image mcp-ozon-report-collector:ci Dockerfile.report-collector
    image mcp-ozon-report-worker:ci Dockerfile.report-worker
    image mcp-ozon-wb-automation:ci Dockerfile.wb-automation-shadow
    image mcp-ozon-egress:ci Dockerfile.ozon-egress
    image mcp-ozon-control-ingress:ci Dockerfile.control-ingress
    image mcp-ozon-control-auth-egress:ci Dockerfile.control-auth-egress
    image mcp-ozon-control-ozon-write-egress:ci Dockerfile.control-ozon-write-egress
    image mcp-ozon-control-write-egress:ci Dockerfile.control-write-egress
    image mcp-ozon-mail-egress:ci Dockerfile.mail-egress
    ;;
  binaries)
    package_version="$(sed -n 's/^version = "\([^"]*\)"$/\1/p' Cargo.toml | head -n 1)"
    test -n "$package_version"
    smoke_runtime mcp-ozon:ci mcp-ozon
    smoke_runtime mcp-ozon-control:ci mcp-ozon-control
    smoke_runtime mcp-ozon-control:ci ozon-campaign-guard
    smoke_runtime mcp-ozon-position-collector:ci position-collector
    smoke_runtime mcp-ozon-report-collector:ci report-collector
    smoke_runtime mcp-ozon-report-worker:ci report-worker
    smoke_runtime mcp-ozon-wb-automation:ci wb-automation
    ;;
  static)
    test "$(docker image inspect --format '{{.Config.User}}' mcp-ozon:ci)" = "mcp"
    docker run --rm --entrypoint /bin/sh mcp-ozon:ci -ec '
      test -f /etc/alpine-release
      command -v wget >/dev/null
      if command -v curl >/dev/null; then
        echo "curl must not be present in the runtime image" >&2
        exit 1
      fi
      if ldd /usr/local/bin/mcp-ozon 2>&1 | grep -q "=>"; then
        echo "the runtime binary must not have dynamic dependencies" >&2
        ldd /usr/local/bin/mcp-ozon >&2 2>&1
        exit 1
      fi
    '
    test "$(docker image inspect --format '{{.Config.User}}' mcp-ozon-position-collector:ci)" = "collector"
    docker run --rm --entrypoint /bin/sh mcp-ozon-position-collector:ci -ec '
      test -f /etc/alpine-release
      if ldd /usr/local/bin/position-collector 2>&1 | grep -q "=>"; then
        echo "the collector runtime binary must not have dynamic dependencies" >&2
        ldd /usr/local/bin/position-collector >&2 2>&1
        exit 1
      fi
    '
    ;;
  *)
    echo "usage: $0 build|revision|binaries|static|scan" >&2
    exit 64
    ;;
esac
