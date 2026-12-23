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

FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS runtime

ARG MCP_RELEASE_GIT_SHA=unverified
LABEL org.opencontainers.image.revision="${MCP_RELEASE_GIT_SHA}"

RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates \
    && addgroup -S -g 10001 mcp \
    && adduser -S -D -H -u 10001 -G mcp mcp

COPY --from=builder /build/runtime-bin/mcp-ozon /usr/local/bin/mcp-ozon
COPY config/access.example.json /etc/mcp-ozon/access.json

ENV MCP_TRANSPORT=http \
    MCP_BIND=0.0.0.0:8787 \
    OZON_API_BASE_URL=https://api-seller.ozon.ru \
    OZON_REQUEST_TIMEOUT_SECONDS=30 \
    RUST_LOG=mcp_ozon=info,rmcp=info
ENV MCP_ACCESS_CONFIG=/etc/mcp-ozon/access.json

EXPOSE 8787
# mimalloc returns freed pages to the OS at once instead of after its
# default one-second purge delay; see src/lib.rs.
ENV MIMALLOC_PURGE_DELAY=0
USER mcp

STOPSIGNAL SIGTERM
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=5 \
    CMD ["wget", "-q", "-T", "2", "-O", "/dev/null", "http://127.0.0.1:8787/readyz"]
ENTRYPOINT ["/usr/local/bin/mcp-ozon"]
