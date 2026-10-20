# syntax=docker/dockerfile:1@sha256:4edf897a3ffa55b89f906fc8cc78afdb3f1834cc9c7083565e611a8a7d5fe99e
FROM rust:1.96-slim-bookworm@sha256:e18a79fc84dfcfc3ab5ba72290398a644c135c97eaa881447fddc354ee4701a3 AS rust-build
WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
RUN cargo build --release --locked -j 2 --package kyutai-tts-server --bin kyutai-tts-server

FROM ghcr.io/astral-sh/uv:0.9.2@sha256:6dbd7c42a9088083fa79e41431a579196a189bcee3ae68ba904ac2bf77765867 AS uv
FROM python:3.11.14-slim-bookworm@sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d AS python-build
COPY --from=rust-build /usr/local/rustup /usr/local/rustup
COPY --from=rust-build /usr/local/cargo/bin /usr/local/cargo/bin
ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo PATH=/usr/local/cargo/bin:$PATH CARGO_BUILD_JOBS=2
RUN apt-get update && apt-get install -y --no-install-recommends git cmake g++ make pkg-config && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY services/kyutai-tts/pyproject.toml services/kyutai-tts/uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --no-cache
RUN .venv/bin/python -c "import moshi, sphn, torch; from moshi.models.tts import TTSModel; from moshi.models.lm import LMGen; assert '/site-packages/moshi/' in moshi.__file__; assert torch.version.cuda is None"

FROM python:3.11.14-slim-bookworm@sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 NO_TORCH_COMPILE=1
COPY --from=python-build /app/.venv /app/.venv
COPY --from=rust-build /build/target/release/kyutai-tts-server /usr/local/bin/kyutai-tts-server
COPY services/kyutai-tts/python/*.py ./python/
COPY services/kyutai-tts/licenses ./licenses/
COPY proto/LICENSE.googleapis proto/LICENSE.protobuf ./licenses/
COPY config/kyutai-tts-cpu.toml ./config/kyutai-tts-cpu.toml
USER 65532:65532
EXPOSE 50051
HEALTHCHECK --interval=30s --timeout=5s --start-period=600s CMD ["kyutai-tts-server", "health", "--endpoint", "http://127.0.0.1:50051"]
ENTRYPOINT ["kyutai-tts-server"]
CMD ["--config", "/app/config/kyutai-tts-cpu.toml"]
