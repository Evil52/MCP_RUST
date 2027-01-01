FROM rust:1.100.1-alpine3.23@sha256:3157e5819a3f58357087727fe303b55d8a135258d965fc99ad6060f33dd870c3 AS builder

RUN apk add --no-cache clang cmake

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY vendor ./vendor
COPY src ./src
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/build/target,sharing=locked \
    cargo build --locked --release --bins \
    && mkdir -p /build/runtime-bin \
    && cp \
        /build/target/release/mcp-ozon \
        /build/target/release/mcp-ozon-control \
        /build/target/release/position-collector \
        /build/target/release/report-collector \
        /build/target/release/report-worker \
        /build/target/release/wb-automation \
        /build/target/release/ozon-campaign-guard \
        /build/runtime-bin/

FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS runtime

ARG MCP_RELEASE_GIT_SHA=unverified
LABEL org.opencontainers.image.revision="${MCP_RELEASE_GIT_SHA}"

RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates \
    && addgroup -S -g 10001 mcp \
    && adduser -S -D -H -u 10001 -G mcp mcp \
    && mkdir -p /run/mcp-tenant /var/lib/mcp-state \
    && chown mcp:mcp /run/mcp-tenant /var/lib/mcp-state \
    && chmod 0700 /run/mcp-tenant /var/lib/mcp-state

COPY --from=builder /build/runtime-bin/mcp-ozon /usr/local/bin/mcp-ozon
COPY config/access.example.json /etc/mcp-ozon/access.json

# The on-premise defaults already select HTTP, Ozon's origin and config/access.json.
# Preserve existing bind mounts without injecting on-premise settings into SaaS.
RUN ln -s /etc/mcp-ozon /config
ENV MCP_BIND=0.0.0.0:8787 \
    RUST_LOG=mcp_ozon=info,rmcp=info

EXPOSE 8787
# mimalloc returns freed pages to the OS at once instead of after its
# default one-second purge delay; see src/lib.rs.
ENV MIMALLOC_PURGE_DELAY=0
USER mcp

STOPSIGNAL SIGTERM
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=5 \
    CMD wget -q -T 2 -O /dev/null "http://127.0.0.1:${MCP_HEALTH_PORT:-8787}/readyz"
ENTRYPOINT ["/usr/local/bin/mcp-ozon"]
