# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.96.0

FROM rust:${RUST_VERSION}-slim-bookworm AS build-base

ARG TARGETARCH
WORKDIR /workspace

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates

FROM build-base AS server-build

RUN --mount=type=cache,id=whispers-${TARGETARCH}-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=whispers-${TARGETARCH}-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=whispers-${TARGETARCH}-cargo-target,target=/workspace/target,sharing=locked \
    cargo build --locked --release --package whispers-server --bin whispers-server && \
    cp /workspace/target/release/whispers-server /usr/local/bin/whispers-server

FROM build-base AS fixture-build

RUN --mount=type=cache,id=whispers-${TARGETARCH}-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=whispers-${TARGETARCH}-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=whispers-${TARGETARCH}-cargo-target,target=/workspace/target,sharing=locked \
    cargo build --locked --release --package whispers-server --bin whispers-fixture && \
    cp /workspace/target/release/whispers-fixture /usr/local/bin/whispers-fixture

FROM debian:bookworm-slim AS runtime-base

ARG REVISION=unknown
LABEL org.opencontainers.image.title="whispers" \
      org.opencontainers.image.description="Native gRPC speech router" \
      org.opencontainers.image.source="https://git.holdenitdown.net/rfhold/whispers" \
      org.opencontainers.image.revision="${REVISION}"

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

USER 65532:65532
EXPOSE 50051

FROM runtime-base AS fixture

COPY --from=server-build /usr/local/bin/whispers-server /usr/local/bin/whispers-server
COPY --from=fixture-build /usr/local/bin/whispers-fixture /usr/local/bin/whispers-fixture
ENTRYPOINT ["/usr/local/bin/whispers-fixture"]

FROM runtime-base AS runtime

COPY --from=server-build /usr/local/bin/whispers-server /usr/local/bin/whispers-server
ENTRYPOINT ["/usr/local/bin/whispers-server"]
CMD ["--config", "/etc/whispers/config.yaml"]
