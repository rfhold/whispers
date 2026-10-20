# Whispers

Whispers routes native gRPC speech calls to separate speech-to-text (STT) and text-to-speech (TTS) model services.
This repository includes the router and both Kyutai model services; no model weights belong in the repository.
The router binary contains no inference engine, GPU runtime, or model weights.

The Rust router exposes four Google RPCs:

| Service | RPC | Model selector |
| --- | --- | --- |
| `google.cloud.speech.v2.Speech` | `Recognize` | `config.model` |
| `google.cloud.speech.v2.Speech` | `StreamingRecognize` | First request's `streaming_config.config.model` |
| `google.cloud.texttospeech.v1.TextToSpeech` | `SynthesizeSpeech` | `voice.model_name` |
| `google.cloud.texttospeech.v1.TextToSpeech` | `StreamingSynthesize` | First request's `streaming_config.voice.model_name` |

The protobuf contracts preserve upstream fields; each backend validates its supported audio formats, voices, and options.
See [protocol provenance](proto/README.md) for upstream revisions, licenses, and generated API details.
These four RPCs do not constitute full Google Cloud API compatibility.
Whispers does not implement Google authentication, long-running recognition, model discovery, or voice discovery.

## License

Original Whispers code uses [Apache-2.0](LICENSE).
Third-party sources, dependencies, model weights, and voice assets retain their own terms.
See [third-party notices](THIRD_PARTY_NOTICES.md) for attribution, license texts, and redistribution requirements.

## Quick start

Docker Engine and Docker Compose 2.24 or later provide the local container environment.

Start only the router:

```bash
docker compose up --build --wait
docker compose exec whispers whispers-server health --endpoint http://127.0.0.1:50051
```

The host endpoint is `127.0.0.1:50051`.
Router readiness does not depend on backend availability.
The default routes reference fixtures, which require the `test` profile:

```bash
docker compose --profile test up --build --wait
docker compose --profile test run --build --rm smoke
docker compose --profile test down
```

The smoke command checks all four RPCs with `test-stt` and `test-tts`.
Fixtures return deterministic test data, not transcripts or speech from real inference.
The separate `smoke` profile keeps the one-shot service out of `up --wait`.

For an isolated test project with automatic cleanup, run `bash scripts/test-compose.sh`.
The script uses a random host port and removes only its own containers and network.

## Optional real CPU backends

**License restriction: the selected Expresso Happy voice uses CC BY-NC 4.0, for non-commercial use only.**
The Kyutai STT and TTS models use CC BY 4.0.
Review the [STT provenance](services/kyutai-stt/PROVENANCE.md) and [TTS artifact licenses](services/kyutai-tts/README.md#artifacts-and-licenses) before use or redistribution.

[compose.cpu.yaml](compose.cpu.yaml) defines a separate three-service stack with actual speech inference in private backend processes.
All build contexts use this repository root; no sibling checkout supplies a build or runtime dependency.
The default Compose file and fixture tests remain unchanged.

**Do not start this stack on an 8 GB Docker VM.**
STT float32 weights alone need approximately 10.5 GB, before decoder, caches, conversion buffers, and runtime overhead.
The stack permits 24 GiB for STT, 16 GiB for TTS, and 512 MiB for the router.
These are configured caps, not measured requirements; size host memory from workload measurements with headroom.
Model load and warmup can take several minutes; the backend health grace periods are 300 and 600 seconds.

First, explicitly prepare artifacts through the [STT preparation instructions](services/kyutai-stt/README.md#build-and-prepare) and [TTS preparation instructions](services/kyutai-tts/README.md#build-and-prepare).
The ignored directories `models/kyutai-stt` and `models/kyutai-tts` must exist and permit UID 65532 to read their contents.
The stack mounts both directories read-only and refuses to create absent host paths.
Images contain no model or voice assets; builds and normal startup do not download them.
Preparation requires outbound network access for pinned downloads; the private Compose network serves only offline inference.
For container-based TTS preparation, override both `HF_HUB_OFFLINE=0` and `TRANSFORMERS_OFFLINE=0`.
Use writable artifact and cache mounts for preparation, not the read-only Compose mounts.

After artifact preparation and resource checks, run from this repository:

```bash
docker compose -f compose.cpu.yaml config --quiet
docker compose -f compose.cpu.yaml build
docker compose -f compose.cpu.yaml up --wait --wait-timeout 900
docker compose -f compose.cpu.yaml down
```

The stack publishes only `127.0.0.1:50051`; use `WHISPERS_HOST_PORT` if the default router already occupies that port.
The internal backend network permits no external egress, and neither backend publishes a host port.
The router owns no model mount or inference process.
Router readiness remains independent; `up --wait` also checks each backend's actual model readiness.

[config/cpu.yaml](config/cpu.yaml) selects these explicit routes:

| Backend | Selector | Supported audio |
| --- | --- | --- |
| STT | `config.model=kyutai-stt-2.6b-en` | Explicit `LINEAR16`, 24 kHz mono PCM16 little-endian, no WAV header; English only |
| TTS | `voice.model_name=kyutai-tts-1.6b-en-fr` | Unary `LINEAR16` (`1`) includes a WAV header; stream `PCM` (`7`) has no header |

TTS uses `voice.name=expresso-happy`, `voice.language_code=en-US` or `fr-FR`, and native 24 kHz mono PCM16.
Stream selectors belong in the first configuration request, as above.
Both backends admit one session; the router's higher concurrency limit does not add backend capacity.
See each backend's API contract for additional validation and lifecycle restrictions.
Ordinary tests use fixtures, not this stack; the CPU stack provides no latency or real-time guarantee.

## Optional ARM64 SBSA CUDA backends

**License restriction: the selected Expresso Happy voice uses CC BY-NC 4.0, for non-commercial use only.**
The Kyutai STT and TTS models use CC BY 4.0; the [artifact license links above](#optional-real-cpu-backends) also apply here.

[compose.cuda.yaml](compose.cuda.yaml) defines a separate router, STT, and TTS stack for Linux ARM64/SBSA.
The target is an Ampere Altra M128 with a discrete NVIDIA RTX A6000 48 GB, compute capability 8.6.
This is not Jetson/L4T, AMD64 emulation, or a macOS CUDA execution path.
RTX A6000 uses Ampere, not the RTX 6000 Ada architecture.
The default stack, CPU stack, `kyutai-stt:latest`, and `kyutai-tts:latest` retain their current behavior.
Use the CUDA file alone, not as an override for either other Compose file.

### GPU host requirements

Read the [STT CUDA requirements](services/kyutai-stt/README.md#cuda) and [TTS CUDA requirements](services/kyutai-tts/README.md#cuda) before startup.
The host requires:

- Linux ARM64/SBSA and an accessible RTX A6000.
- A native SBSA NVIDIA driver **570.124.06 or newer**, the CUDA 12.8 Update 1 baseline.
- [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html) configured for Docker GPU reservations.
- Docker Engine and Docker Compose 2.24 or later.
- Explicitly prepared artifacts, as described in the [CPU preparation procedure](#optional-real-cpu-backends).
- Enough host RAM and GPU VRAM for both float32 models, decoder state, caches, and runtime workspaces.

These prerequisites do not establish the target host's driver version or toolkit configuration.
Both backends share physical GPU `0` by default; two reservations do not imply two GPUs or exclusive capacity.
Set `STT_GPU_DEVICE_ID` and `TTS_GPU_DEVICE_ID` to select host device IDs or UUIDs independently.
Each backend sees its selected physical GPU as `cuda:0`.
Neither backend falls back to CPU if CUDA initialization fails.

The stack caps host RAM at 24 GiB for STT, 16 GiB for TTS, and 512 MiB for the router.
These are configured caps, not measured requirements or GPU VRAM limits.
CPU float32 RSS does not predict GPU VRAM use.
Combined startup and inference capacity on the shared 48 GB GPU remains unmeasured.
An image build establishes neither GPU readiness nor inference, VRAM use, latency, throughput, or audio quality.
Those checks require the actual Altra/A6000 host; this stack makes no capacity or real-time guarantee.

### Build and operate

The stack builds `kyutai-stt:cuda` and `kyutai-tts:cuda` through [STT](docker/kyutai-stt/Dockerfile.cuda) and [TTS](docker/kyutai-tts/Dockerfile.cuda) Dockerfiles, with root build contexts.
All three services use `linux/arm64`; the router retains its ordinary CPU-only runtime with no GPU reservation or weights.
STT targets `sm_86` kernels with Candle CUDA.
TTS uses Python 3.11.14, PyTorch `2.9.1+cu128`, and its separate frozen [CUDA lock](services/kyutai-tts/python/cuda/uv.lock).
Its ARM64 wheel includes `sm_80` kernels, which NVIDIA's [Ampere compatibility guide](https://docs.nvidia.com/cuda/ampere-compatibility-guide/index.html#application-compatibility-on-the-nvidia-ampere-gpu-architecture) permits on compute 8.6.
See the [TTS CUDA dependency details](services/kyutai-tts/README.md#cuda) for exact wheel and library pins.

After host checks, license review, and explicit artifact preparation, run from this repository:

```bash
docker compose -f compose.cuda.yaml config --quiet
docker compose -f compose.cuda.yaml build
docker compose -f compose.cuda.yaml up --wait --wait-timeout 900
docker compose -f compose.cuda.yaml down
```

Only the router publishes `127.0.0.1:${WHISPERS_HOST_PORT:-50051}`; neither backend publishes a host port.
The internal backend network permits no external egress.
Model mounts remain read-only and require prior host directories readable by UID 65532.
Images contain no model or voice assets; builds and normal startup never download those assets.
Each backend receives a bounded 256 MiB `/tmp` for CUDA cache and temporary files.
All three services set `TOKIO_WORKER_THREADS=2`; health probes inherit the same bound.
This avoids oversized async thread pools against PID caps on the 128-core M128; it does not limit model GPU kernels.
Backend health checks require actual model readiness, with 300-second STT and 600-second TTS startup grace periods.
Router readiness remains independent of backend readiness.

[config/cuda.yaml](config/cuda.yaml) preserves the CPU stack's explicit model routes, four native Google RPCs, and router limits.
The [selectors, audio formats, and voice settings above](#optional-real-cpu-backends) remain unchanged.
Each backend admits one active session; the router concurrency limit does not add GPU capacity.
Ordinary tests still use fixtures, not CUDA inference.

## Configuration and behavior

[config/local.yaml](config/local.yaml) defines the listener, route maps, and explicit local test limits.
Pass another file with `whispers-server --config PATH`.
Compose mounts its configuration read-only; restart the router after a configuration change.

| Configuration key | Local value | Purpose |
| --- | --- | --- |
| `bind` | `0.0.0.0:50051` | Container listener address |
| `routes.stt` / `routes.tts` | Fixture route maps | Exact model ID to backend gRPC endpoint |
| `limits.max_message_bytes` | `4194304` | Maximum individual gRPC message size |
| `limits.max_concurrent_calls` | `64` | Concurrent call bound |
| `limits.stream_buffer_capacity` | `8` | Bounded stream queue capacity |
| `limits.connect_timeout_ms` | `3000` | Backend connection timeout |
| `limits.default_timeout_ms` | `300000` | Default call timeout |
| `limits.shutdown_timeout_ms` | `10000` | Graceful shutdown timeout |

There is no default model.
Empty or malformed selectors return `INVALID_ARGUMENT`; unknown model IDs return `NOT_FOUND`.
Unavailable backends return `UNAVAILABLE`.
Stream clients send one configuration request before content requests.
The router forwards streams incrementally, with no full-stream buffer, retries, or failover.
It preserves message order, half-close, cancellation, deadlines, backend status, and trailers.

To connect a model service, replace the relevant route endpoint with its compatible gRPC endpoint.
Clients select the map key, not a caller-supplied backend URL.
The model service owns inference and backend-specific validation.

## Telemetry and local exposure

The router emits JSON logs without speech payloads, transcripts, credentials, or arbitrary metadata.
The default Compose file sets `WHISPERS_DEPLOYMENT_ENVIRONMENT=local` and `OTEL_SERVICE_NAME=whispers`.
For the default stack, optional `.env.telemetry` values configure OTLP HTTP/protobuf trace and metric export.
Use `OTEL_EXPORTER_OTLP_ENDPOINT` for a shared collector base URL.
Use `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` for signal-specific URLs.
Without OTLP endpoints, the router emits logs only.
Backend telemetry remains separate: STT uses limited lifecycle logs; TTS emits content-free JSON lifecycle logs and supports `traceparent` correlation.
Neither backend provides the router's OTLP exporter or a metrics endpoint.
Keep credentials outside the repository.

Standard gRPC health and reflection share the native gRPC listener.
Compose exposes only the router's loopback port; fixtures have no host ports.
Containers use UID/GID `65532`, a read-only root filesystem, no capabilities, and no privilege escalation.
The default stack's bridge network permits outbound backend and telemetry connections.
Whispers provides no authentication or TLS termination.
This local setup provides no production access-control or TLS guarantees.
The [router Pulumi project](infra/pulumi/whispers/) declares native gRPC through an HTTPRoute and the cluster's TLS gateway.
Gateway TLS does not add application authentication; backend connections use private plaintext gRPC.

## Repository map

| Path | Responsibility |
| --- | --- |
| `crates/whispers-proto/` | Committed Google protobuf types, gRPC clients/servers, and reflection descriptor |
| `crates/whispers-server/` | Router core, gRPC adapters, configuration, telemetry, and test fixture binary |
| [crates/kyutai-stt-server/](crates/kyutai-stt-server/) | Native STT adapter and isolated inference process |
| [crates/kyutai-tts-server/](crates/kyutai-tts-server/) | TTS adapter and isolated Python worker lifecycle |
| [services/kyutai-stt/](services/kyutai-stt/README.md) | STT model manifest, pinned Moshi dependency, provenance, and preparation |
| [services/kyutai-tts/](services/kyutai-tts/README.md) | TTS Python worker, artifact pins, dependency locks, licenses, and tests |
| [proto/](proto/README.md) | Vendored upstream contracts and provenance |
| `config/local.yaml` | Local routes and limits |
| `Dockerfile` | Separate router runtime and test fixture images |
| [docker/](docker/) | Separate CPU and CUDA model images with root build contexts |
| `compose.yaml` | Router-only default and optional fixture services |
| [compose.cpu.yaml](compose.cpu.yaml) | Optional real CPU backends through [config/cpu.yaml](config/cpu.yaml) |
| [compose.cuda.yaml](compose.cuda.yaml) | Optional ARM64 SBSA CUDA backends through [config/cuda.yaml](config/cuda.yaml) |
| `scripts/` | Reproducible protocol generation and isolated container test |
| [infra/pulumi/](infra/pulumi/) | Three independent projects: router, STT, and TTS |

See [CONTRIBUTING.md](CONTRIBUTING.md) for source builds, protocol generation, and validation.
See [manual deployment](docs/deployment.md) for immutable ARM64 images, Pulumi phases, NFS artifacts, and gateway TLS checks.
