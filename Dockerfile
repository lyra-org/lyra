FROM debian:trixie-slim AS toolchain

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    build-essential \
    git \
    ca-certificates \
    rsync \
    && rm -rf /var/lib/apt/lists/*

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain none
ENV PATH="/root/.cargo/bin:${PATH}"

WORKDIR /build

COPY rust-toolchain.toml ./
RUN rustup toolchain install

# Kept with each stage's build directory, since its locks do not reach the other stage.
ENV CARGO_HOME=/build/target/cargo-home

# Only what Cargo reads, so changes to other files reuse the finished build.
FROM scratch AS source

COPY --parents Cargo.toml Cargo.lock rust-toolchain.toml clippy.toml repository.json harmony-* lyra-* /

FROM toolchain AS clippy

# /build is kept between builds, so Cargo rebuilds only what changed. Cargo goes by modification
# times, so rsync compares contents and gives only the changed files a new one. Clippy runs none of
# the dependencies' code but their build scripts and macros, so it compiles them unoptimised.
RUN --mount=type=bind,from=source,target=/source \
    --mount=type=cache,id=lyra-clippy,target=/build,sharing=locked \
    rsync --recursive --links --checksum --delete --exclude=/target /source/ ./ \
    && cargo clippy --locked --config 'profile.dev.package."*".opt-level=0' --workspace --all-targets -- -D warnings \
    && cargo clippy --locked --config 'profile.dev.package."*".opt-level=0' -p lyra-server -- -D warnings

FROM toolchain AS builder

# Replaces the release profile's `lto` when set.
ARG CARGO_PROFILE_RELEASE_LTO
RUN --mount=type=bind,from=source,target=/source \
    --mount=type=cache,id=lyra-release,target=/build,sharing=locked \
    rsync --recursive --links --checksum --delete --exclude=/target /source/ ./ \
    && cargo build --release --locked -p lyra \
    && cp target/release/lyra /usr/local/bin/lyra

FROM node:24-bookworm-slim AS web

RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /web

ARG LYRA_WEB_GIT_HASH
RUN printf '%s\n' "$LYRA_WEB_GIT_HASH" | grep -Eq '^[0-9a-f]{40}$' \
    && git init . \
    && git remote add origin https://github.com/lyra-org/lyra-web.git \
    && git fetch --depth 1 origin "$LYRA_WEB_GIT_HASH" \
    && git checkout --detach FETCH_HEAD \
    && test "$(git rev-parse HEAD)" = "$LYRA_WEB_GIT_HASH"

RUN npm install --global "$(node -p 'require("./package.json").packageManager')" \
    && pnpm install --frozen-lockfile \
    && pnpm run check \
    && pnpm run build

FROM debian:trixie-slim AS image

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 1000 lyra \
    && useradd -u 1000 -g 1000 -M -s /usr/sbin/nologin lyra

WORKDIR /

COPY --from=builder /usr/local/bin/lyra /usr/local/bin/lyra
COPY --from=web /web/dist/ /usr/share/lyra/web/

ARG LYRA_GIT_HASH=unknown
ARG LYRA_WEB_GIT_HASH
LABEL org.opencontainers.image.revision=${LYRA_GIT_HASH} \
    pub.lyra.web.revision=${LYRA_WEB_GIT_HASH}

RUN mkdir -p /data /plugins \
    && chown lyra:lyra /data /plugins

USER lyra

ENV LYRA_GIT_HASH=${LYRA_GIT_HASH} \
    LYRA_DATA_DIR=/data \
    LYRA_PLUGINS_DIR=/plugins \
    LYRA_STATIC_DIR=/usr/share/lyra/web

VOLUME ["/data", "/plugins"]

EXPOSE 4746

ENTRYPOINT ["lyra"]
CMD ["serve"]

# The same image, built only if Clippy passes; CI publishes this one.
FROM image AS checked

RUN --mount=type=bind,from=clippy,target=/mnt true

FROM image
