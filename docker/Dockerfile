# walshadow image
# Multi-stage on alpine/musl:
#   1. rust:1-alpine        -> static-ish walshadow-stream binary. alpine 3.23
#      ships gcc 15, so clickhouse-c-rs builds under -std=c23.
#   2. postgres:N-alpine     -> walshadow PG module, compiled against the
#      exact runtime PG (same image) so PG_MODULE_MAGIC matches. The stream
#      binary itself links no PG, so it builds separately.
#   3. postgres:N-alpine runtime carries both, so daemon-owned shadow PG
#      resolves `shared_preload_libraries = 'walshadow'` from its own $libdir.
#
# PG_MAJOR must equal the source cluster's major: the shadow is a physical
# clone, and a basebackup cannot span majors. Build for another source with
# `--build-arg PG_MAJOR=17`. Each supported major is a digest-pinned `pg-N`
# stage below.

ARG PG_MAJOR=18

FROM postgres:16-alpine@sha256:f2f98726820d0342055351c6e9d36e705f5bfffb3dd53ff556325114b08afb6d AS pg-16
FROM postgres:17-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73 AS pg-17
FROM postgres:18-alpine@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71 AS pg-18
FROM postgres:19-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f AS pg-19

FROM rust:1-alpine@sha256:18f976945a72e7862f00f6aa3b3c96e4abb0db4316dbb098498b0eb1b936c915 AS rust-builder
# build-base: gcc 15 + musl-dev + make. lz4/zstd headers for clickhouse-c-rs;
# the codecs themselves link statically from lz4-sys/zstd-sys. Dynamic musl
# link (crt-static off). linux-headers: librocksdb-sys includes <linux/fs.h>.
RUN apk add --no-cache \
        build-base \
        clang-dev \
        cmake \
        linux-headers \
        lz4-dev \
        zstd-dev
ENV RUSTFLAGS="-C target-feature=-crt-static"
# musl-dev ships its own <stddef.h> ahead of gcc's and omits C23
# unreachable(), which clickhouse-c uses under C23. cc-rs appends CFLAGS
# after its own -std, so the polyfill reaches every C unit it compiles.
ENV CFLAGS="-Dunreachable()=__builtin_unreachable()"
# Commit shown by `walshadow-stream --version`; no .git in the build context
ARG WALSHADOW_GIT_SHA=unknown
ENV WALSHADOW_GIT_SHA=$WALSHADOW_GIT_SHA
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY bench ./bench
COPY benches ./benches
COPY src ./src
COPY vendor/mimalloc ./vendor/mimalloc
# Cache mounts persist cargo's registry/git and the target dir across builds,
# so a source change recompiles only the changed crates, not all deps. The
# target dir lives in the cache mount (not the image layer), so the binary is
# copied out to a normal path in the same RUN for the runtime stage to pick up.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --bin walshadow-stream \
    && cp /src/target/release/walshadow-stream /usr/local/bin/walshadow-stream
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --locked --release --bin walshadow-preflight --bin walshadow-reload \
    && cp /src/target/release/walshadow-preflight /src/target/release/walshadow-reload /usr/local/bin/

FROM pg-${PG_MAJOR} AS ext-builder
RUN apk add --no-cache build-base
WORKDIR /src
COPY pgext ./pgext
# with_llvm=no: skip the JIT bitcode step (image's PGXS hardcodes clang-19,
# absent here); the .so itself is complete and JIT-independent.
# COPT: same musl C23 gap as rust-builder, reached here because gcc 15
# defaults to gnu23 and PGXS passes no -std.
RUN make -C pgext clean \
    && make -C pgext with_llvm=no PG_CONFIG=/usr/local/bin/pg_config \
        COPT="-D'unreachable()=__builtin_unreachable()'"


FROM pg-${PG_MAJOR} AS runtime
ARG PG_MAJOR
# ca-certificates: TLS to clickhouse.
# postgis: so the daemon-owned shadow PG can render the schema's geography
# column via typoutput. Alpine's package installs under its own
# /usr/lib/postgresql<major>, not this image's $libdir, and only for Alpine's
# default major, so link it in where the majors match.
# libstdc++: rocksdb's C++ runtime (k16 fork).
RUN apk add --no-cache ca-certificates libstdc++ postgis \
    && src=/usr/lib/postgresql${PG_MAJOR} \
    && if [ -e "$src/postgis-3.so" ]; then \
           ln -s "$src"/postgis*-3.so "$(pg_config --pkglibdir)/"; \
       else \
           echo "postgis: Alpine has no build for PG ${PG_MAJOR}" >&2; \
       fi

COPY --from=rust-builder /usr/local/bin/walshadow-stream /usr/local/bin/walshadow-stream
COPY --from=rust-builder /usr/local/bin/walshadow-preflight /usr/local/bin/walshadow-preflight
COPY --from=rust-builder /usr/local/bin/walshadow-reload /usr/local/bin/walshadow-reload
COPY vendor/mimalloc/LICENSE /usr/local/share/licenses/walshadow/mimalloc/LICENSE
COPY --from=ext-builder /src/pgext/walshadow.so \
        /usr/local/lib/postgresql/walshadow.so

COPY docker/entrypoint.sh /usr/local/bin/walshadow-entrypoint
RUN chmod +x /usr/local/bin/walshadow-entrypoint \
    && install -d -o postgres -g postgres \
        /var/lib/walshadow \
        /var/lib/walshadow/shadow-data \
        /var/lib/walshadow/out \
        /var/lib/walshadow/spill \
        /var/run/postgresql \
        /var/run/walshadow \
        /etc/walshadow \
        /etc/walshadow/ch-config.d

USER postgres
ENTRYPOINT ["/usr/local/bin/walshadow-entrypoint"]
