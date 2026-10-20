FROM rust:1.96-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make pkg-config && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY services/kyutai-stt/ services/kyutai-stt/
RUN cargo build --release --locked --package kyutai-stt-server --bin kyutai-stt-server -j 2

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/target/release/kyutai-stt-server /usr/local/bin/kyutai-stt-server
COPY config/kyutai-stt-cpu.toml /etc/kyutai-stt/config.toml
COPY proto/LICENSE.googleapis proto/LICENSE.protobuf /usr/share/licenses/kyutai-stt/
COPY services/kyutai-stt/licenses/LICENSE.moshi /usr/share/licenses/kyutai-stt/LICENSE.moshi
COPY services/kyutai-stt/model/LICENSE-APACHE /usr/share/licenses/kyutai-stt/LICENSE.model-config
USER 65532:65532
EXPOSE 50051
ENTRYPOINT ["kyutai-stt-server"]
CMD ["--config", "/etc/kyutai-stt/config.toml"]
