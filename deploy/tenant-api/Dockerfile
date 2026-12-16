ARG STREAM_IMAGE=admission

FROM docker.io/library/rust:1-alpine@sha256:18f976945a72e7862f00f6aa3b3c96e4abb0db4316dbb098498b0eb1b936c915 AS builder
RUN apk add --no-cache build-base clang-dev cmake linux-headers lz4-dev zstd-dev
ARG CARGO_BUILD_JOBS
ARG WALSHADOW_GIT_SHA=unknown
ENV WALSHADOW_GIT_SHA=$WALSHADOW_GIT_SHA
ENV RUSTFLAGS="-C target-feature=-crt-static" CFLAGS="-Dunreachable()=__builtin_unreachable()" CARGO_TARGET_DIR=/build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY bench ./bench
COPY benches ./benches
COPY src ./src
COPY vendor/mimalloc ./vendor/mimalloc
COPY deploy/tenant-api/Cargo.toml deploy/tenant-api/Cargo.lock ./deploy/tenant-api/
COPY deploy/tenant-api/src ./deploy/tenant-api/src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build \
    cargo build --locked --release --manifest-path deploy/tenant-api/Cargo.toml \
    && strip --strip-debug -o /usr/local/bin/walshadow-tenant-api /build/release/walshadow-tenant-api

FROM builder AS admission
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build \
    cargo build --locked --release --bin walshadow-stream --bin walshadow-preflight \
    && strip --strip-debug -o /usr/local/bin/walshadow-stream /build/release/walshadow-stream \
    && strip --strip-debug -o /usr/local/bin/walshadow-preflight /build/release/walshadow-preflight

FROM ${STREAM_IMAGE} AS stream
FROM docker.io/library/alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates libstdc++ 'zlib>=1.4-r0'
COPY --from=builder /usr/local/bin/walshadow-tenant-api /usr/local/bin/
COPY --from=stream /usr/local/bin/walshadow-stream /usr/local/bin/walshadow-preflight /usr/local/bin/
COPY vendor/mimalloc/LICENSE /usr/local/share/licenses/walshadow/mimalloc/LICENSE
USER 65532:65532
RUN walshadow-stream validate --help && walshadow-preflight --help
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/walshadow-tenant-api"]
