# Contributing

Read [README.md](README.md) for the four-RPC contract and local configuration.
Use the [manual deployment guide](docs/deployment.md) for operator-controlled publication, artifact preparation, and the three Pulumi projects.
Keep the router independent of model inference implementations.
All six Rust crates share this workspace; both model services reuse `whispers-proto` without duplicate protocol sources.
The shared `whispers-observability` crate owns the [telemetry contract](docs/telemetry.md).
The shared `whispers-transport` crate owns bounded H2 framing, terminal status, flow credit, cancellation, and connection shutdown.
Service runtime bindings retain admission, deadlines, routing, and telemetry policy.
STT owns its native model on one dedicated thread inside the separate model service, not inside the router.
Keep speech payloads, transcripts, credentials, and model artifacts out of logs and repository files.

## Toolchains

- Rust `1.96.0`, edition 2024; `rust-toolchain.toml` pins the toolchain.
- Docker Engine with Docker Compose `2.24` or later for container tests.
- Buf `1.73.0` with v2 configuration and local generator plugins for protocol changes only.
- CMake, a C++ compiler, Make, and pkg-config for native STT dependencies.
- Python `3.11` and uv `0.9.2` for the TTS environment; use the separate frozen CPU and CUDA locks.
- Git for Python dependency fetches; ARM64 TTS builders also need Rust `1.96.0` and native build tools for `sphn`.
- Bun `1.3.12` for the independent Pulumi TypeScript projects.

## Build and run

From the repository root:

```bash
cargo build --locked --release --package whispers-server --bin whispers-server
cargo run --locked --package whispers-server --bin whispers-server -- --config config/local.yaml
```

The example configuration uses Compose service names for backends.
For a native run with real backends, set reachable endpoints in a separate configuration file.

Build only the production router image:

```bash
docker build --target runtime --tag whispers:local .
```

The `runtime` target excludes the fixture executable.
The `fixture` target adds `whispers-fixture` and the router's health probe executable.
Ordinary Cargo and Docker builds compile committed generated Rust; they require neither Buf nor protoc.

Build each CPU model image from the same repository root:

```bash
cargo build --locked --package kyutai-stt-server --bin kyutai-stt-server -j2
cargo build --locked --package kyutai-tts-server --bin kyutai-tts-server -j2
docker build -f docker/kyutai-stt/Dockerfile -t kyutai-stt:latest .
docker build -f docker/kyutai-tts/Dockerfile -t kyutai-tts:latest .
```

The Rust library names are `kyutai_stt_server` and `kyutai_tts_server`.
Both executables accept `--config PATH` and `health --endpoint URL`; neither has a `serve` subcommand.
STT also accepts `prepare-model --model-dir PATH`.
TTS preparation uses [prepare.py](services/kyutai-tts/python/prepare.py), not the server executable.
Read the [STT](services/kyutai-stt/README.md) and [TTS](services/kyutai-tts/README.md) guides before explicit preparation or inference.
Images contain no model weights; ordinary service startup verifies local artifacts and never downloads them.
Cargo and uv fetch Moshi from the same full upstream Git revision during builds.
The Dockerfiles include dependency-only import assertions; these checks download no models.

## Optional diarization package

The [CPU diarization guide](README.md#optional-cpu-speaker-diarization) describes the separate image and required operator budgets.
Use Linux x86-64, CPython 3.11, and the worker's separate frozen CPU lock.
Do not reuse the TTS Python environment or imply ARM64 CPU support.
The [worker guide](services/pyannote-diarization/README.md) owns preparation, dependency pins, licenses, and mock-only checks.
No model preparation or inference belongs in ordinary builds or tests.

Check the overlay without startup, downloads, or directory creation:

```bash
DIARIZATION_MODEL_DIR=/srv/whispers-models/community-1 \
DIARIZATION_SCRATCH_DIR=/srv/whispers-scratch \
DIARIZATION_STT_CPUS=2 DIARIZATION_STT_MEMORY=32g \
docker compose -f compose.cpu.yaml -f compose.diarization-cpu.yaml config --quiet
```

These synthetic values test interpolation only; they establish no capacity requirement or operational recommendation.
The overlay changes only STT; the original four Compose configuration checks below remain necessary.

After separate approval for dependency downloads, build from the repository root:

```bash
docker build --platform linux/amd64 -f docker/kyutai-stt/Dockerfile.diarization-cpu -t kyutai-stt:diarization-cpu .
```

Both optional Dockerfiles run native import and version checks in their final runtime stages.
Those checks load no model weights and allocate no GPU tensors.
A successful build does not establish target GPU readiness, real inference, four-hour capacity, or deployed readiness.
Target inference requires explicit model preparation and separate approval.

The [ARM64 CUDA candidate](README.md#optional-arm64-cuda-diarization-candidate) uses its separate frozen source definition.
Its native build and imports remain unverified on Linux ARM64.
The [worker source-build guide](services/pyannote-diarization/README.md#arm64-torchcodec-source-build) owns dependency pins and the two-stage sync procedure.
Before any build, review TorchCodec source and the image's FFmpeg license/configuration obligations.
Only after that review, explicitly supply `I_CONFIRM_THIS_IS_NOT_A_LICENSE_VIOLATION=1` through the operator environment.
The Dockerfile accepts no default affirmation.

With all required variables set, check the CUDA overlay without startup:

```bash
docker compose -f compose.cuda.yaml -f compose.diarization-cuda.yaml config --quiet
```

After separate approval for dependency downloads and native compilation, build from the repository root:

```bash
docker build --platform linux/arm64 \
  --build-arg I_CONFIRM_THIS_IS_NOT_A_LICENSE_VIOLATION \
  -f docker/kyutai-stt/Dockerfile.diarization-cuda -t kyutai-stt:diarization-cuda .
```

The build argument forwards the operator's explicit environment value; the command supplies no automatic affirmation.
The recipe uses CUDA development tooling, CPython 3.11.14 headers, and matching Ubuntu FFmpeg development/runtime libraries.
No build stage downloads model weights or performs inference.
The [STT contract](services/kyutai-stt/README.md#opt-in-cpu-diarization) defines limits, response semantics, cancellation, and failure behavior.

## Generate protocol code

The vendored sources under `proto/` define wire contracts.
See [protocol provenance](proto/README.md) for exact upstream commits and generated API scope.
Preserve their upstream provenance and license files.
Do not edit generated Rust directly.

Install the pinned local generator plugins:

```bash
cargo install protoc-gen-prost --version 0.5.0 --locked
cargo install protoc-gen-tonic --version 0.5.0 --locked
bash scripts/generate-proto.sh
```

The script runs `buf generate`, then creates the reflection descriptor with:

```bash
buf build --as-file-descriptor-set --exclude-source-info \
  -o crates/whispers-proto/src/google_descriptor_set.bin
```

Commit the generated Rust and descriptor alongside any protocol change.
Review upstream changes separately from local router behavior.

## Validate

Run these checks from the repository root:

```bash
buf lint
cargo fmt --all -- --check
cargo check --workspace --all-targets --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
docker compose config --quiet
docker compose --profile test --profile smoke config --quiet
docker compose -f compose.cpu.yaml config --quiet
docker compose -f compose.cuda.yaml config --quiet
docker compose -f compose.cpu.yaml -f compose.telemetry.yaml config --quiet
docker compose -f compose.cuda.yaml -f compose.telemetry.yaml config --quiet
bash -n scripts/test-compose.sh
git diff --check
```

Workspace tests automatically run the local grpcurl interoperability check in `crates/whispers-transport/tests/grpcurl.rs` when `grpcurl` exists on `PATH`.
If the binary is absent, the test prints an explicit skip; a workspace pass alone does not prove grpcurl interoperability.
The check uses a loopback-only deterministic H2 fixture, not model inference or an external service.
Raw-H2 tests separately verify terminal HEADERS/END_STREAM, real trailers, whole-call deadlines, and response DATA credit.
Native STT compilation requires no weights; owner-thread mocks prove lifecycle and handoff control flow, not real-device safety or performance.
Target CPU/GPU acceptance requires separate approval through the [deployment guide](docs/deployment.md#stt-release-candidate-acceptance).

For TTS Python checks without weights:

```bash
python3 -m compileall -q services/kyutai-tts/python services/kyutai-tts/tests
python3 -m unittest discover -s services/kyutai-tts/tests -p 'test_*.py'
```

Each independent Pulumi project uses the same local dependency, type-check, and mock-test commands:

```bash
for project in whispers kyutai-stt kyutai-tts; do
  (cd "infra/pulumi/$project" && bun install --frozen-lockfile && bun run build && bun run test)
done
```

These commands validate local code, not cluster readiness or deployment.
They do not authorize Pulumi preview, Pulumi up, image publication, Kubernetes queries, or preparation Jobs.

For all four RPCs through the packaged router and deterministic fixtures:

```bash
bash scripts/test-compose.sh
```

This test creates an isolated Compose project and cleans up its containers and network on exit.
It does not remove user volumes or stop other Compose projects.
It proves neither real inference nor production deployment behavior.

The [optional CPU stack](README.md#optional-real-cpu-backends) requires explicit model preparation, license review, and adequate Docker memory.
Its configuration check starts no services and downloads no models.
Do not add model preparation or real inference to ordinary builds or tests.
The CPU stack uses root build contexts and separate model Dockerfiles under `docker/`.

The [optional CUDA stack](README.md#optional-arm64-sbsa-cuda-backends) uses root contexts, separate `docker/kyutai-*/Dockerfile.cuda` files, and `:cuda` tags.
Read its [GPU host requirements](README.md#gpu-host-requirements) before explicit startup.
All CUDA stack services target `linux/arm64`; only backends reserve a GPU.
Both backend reservations select the same physical GPU `0` by default.
The default and CPU stacks remain independent of NVIDIA dependencies.
CUDA configuration checks start no services and download no models.
A local ARM64 image build does not verify GPU startup, inference, shared VRAM capacity, or throughput.
GPU checks require the actual Linux ARM64/SBSA host; macOS cannot execute this CUDA path.
Keep real-model and GPU checks outside ordinary fixture tests.

## Change boundaries

Keep configuration, probes, container commands, and documentation consistent with the binary interfaces.
Preserve cancellation, deadlines, bounded queues, and backend error propagation across stream changes.
Preserve message order, half-close, gRPC status, and trailers.
Keep the shared Google protobuf sources, generated Rust, and reflection descriptor exact across all services.
Keep model inference in separate processes and images, outside the router binary.
Retain `unsafe_code = forbid` for the router, protocol crate, and TTS adapter.
STT alone retains `unsafe_op_in_unsafe_fn = deny` for its narrowly scoped, checksum-verified immutable safetensors mmap.
Preserve pinned upstream inference dependencies, license notices, artifact revisions, and hashes under `services/`.
Use target-specific approval for pushes, publication, deployment, or live infrastructure changes.
Do not add `Co-authored-by` trailers to commits or pull requests.
