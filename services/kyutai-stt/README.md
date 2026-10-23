# Kyutai STT service

The root workspace's `kyutai-stt-server` package serves Google Speech v2 `Recognize` and `StreamingRecognize` through native Candle/Moshi inference. Inference stays outside the router. Both services share the root `whispers-proto` wire contracts without regeneration. [PROVENANCE.md](PROVENANCE.md) records source revisions and licenses.

## Contract and limits

Requests must select `kyutai-stt-2.6b-en` and supply raw little-endian signed PCM16, mono, 24 kHz. Unary recognition accepts inline content only. Streaming starts with a configuration message, then audio messages of at most 15,360 bytes. Language codes may be empty, `en`, or `en-US`. Unsupported formats and options are rejected; other RPCs remain `UNIMPLEMENTED`. Interim results are cumulative hypotheses, not append-only fragments. Timestamps and confidence scores are absent.

The adapter uses upstream `moshi::asr::State::step_pcm`, native float32, 1,920-sample frames, and 66 silence frames for successful final drain. Defaults allow 60 seconds of audio, a 300-second whole-request deadline, and 64 KiB transcript output. Application response channels have capacity eight; the native backend admits at most two HTTP calls. One call holds the actual inference lease; at most one other call waits for that lease. This bounded handoff is not a second inference session. Its wait consumes the original deadline; cancellation, expiry, or shutdown prevents inference. Full HTTP admission returns `RESOURCE_EXHAUSTED` (code 8), including calls from direct clients or other router processes.

One dedicated thread owns the native model inside this separate STT service process. It verifies, loads, and warms the model once per process with two warmup frames before health reports `SERVING`. Typed, generation-scoped commands and individual reply channels separate sessions. Ordinary cancellation finishes any active synchronous frame, discards unwanted output, and awaits device synchronization, state reset, and a second synchronization. It skips the successful EOF silence drain and never reloads the model. The next session starts only after reset acknowledgement. Cancellation latency includes that active frame and safe device boundary; no subsecond bound applies.

Ordinary busy and reset states keep health `SERVING`. Native frame, reset, synchronization, owner-thread, or acknowledgement failure permanently fences the engine and triggers whole-service shutdown. Cleanup acknowledgement has a five-second bound; fatal shutdown uses the service's five-second shutdown bound. No internal restart or retry repairs a failed engine; Kubernetes owns replacement in deployment. The initial `startup_timeout_seconds` limit remains unchanged.

Header admission and HTTP/2 capacity remain bounded. Deadlines include request headers through final response DATA credit and terminal status. The shared [transport crate](../../crates/whispers-transport/) preserves terminal HEADERS with END_STREAM or genuine gRPC trailers. Plain streams use bounded buffers, not a complete-recording buffer; only explicit diarization uses the private disk spool below. Interim results remain incremental; final success follows safe engine cleanup acknowledgement.

The crate retains its narrowly scoped `unsafe_op_in_unsafe_fn = deny` policy for checksum-verified, immutable safetensors mmap. Other workspace crates retain `unsafe_code = forbid`.

## Telemetry

The shared [telemetry contract](../../docs/telemetry.md) covers optional OTLP traces, metrics, and correlated JSON logs.
This adapter uses `service.namespace=whispers`, `service.name=kyutai-stt`, and the configured deployment environment.
Only W3C version-00 `traceparent` propagates; authorization, baggage, and `tracestate` do not.
RPC, inference session, and cleanup spans exclude audio, transcripts, arbitrary metadata, and raw native or child errors.
Native startup accepts `MIMI_VERBOSE` only when absent, empty, or `0`.
Other values fail before model access to prevent speech-derived token logs.
These spans describe adapter and native-owner boundaries, not Candle model layers or GPU kernels.
Without exporter endpoints, JSON logs remain local; this backend exposes no metrics scrape endpoint.

## Build and prepare

Run commands from the repository root. Preparation is explicit and is not part of ordinary tests or service startup:

```sh
cargo build --locked -j2 --package kyutai-stt-server
target/debug/kyutai-stt-server prepare-model --model-dir models/kyutai-stt
docker build -f docker/kyutai-stt/Dockerfile -t kyutai-stt:latest .
```

Preparation downloads only pinned artifacts in [model/manifest.json](model/manifest.json), verifies sizes and SHA-256 hashes, and refuses corrupt files or existing partial downloads. No model assets belong in the repository or image. Allow roughly 5.62 GB for downloads and 10.5 GB for float32 weights in memory, plus runtime overhead. Serve artifacts read-only and readable by UID 65532. `compose.cpu.yaml` mounts `models/kyutai-stt` at `/models` without creating the host directory.

The executable interfaces are `kyutai-stt-server --config PATH`, `kyutai-stt-server health --endpoint URL`, and `kyutai-stt-server prepare-model --model-dir PATH`. CPU and CUDA images both use `/etc/kyutai-stt/config.toml`; source configuration lives in `config/kyutai-stt-{cpu,cuda}.toml`. Both listen on port 50051 and use `/models`. Serving does not download missing artifacts.

## Opt-in CPU diarization

The optional [CPU overlay](../../README.md#optional-cpu-speaker-diarization) adds a separate Community-1 child within the STT service.
The router still performs no inference.
The default CPU and CUDA images do not contain this child.
The [worker guide](../pyannote-diarization/README.md) defines the pinned artifacts, preparation procedure, native dependencies, offline contract, and capacity limits.
Its [attribution](../pyannote-diarization/ATTRIBUTION.md) preserves Community-1 component credits and model license requirements.

Only `StreamingRecognize` supports this opt-in path.
Set an empty `RecognitionFeatures.diarization_config` in the first request's recognition configuration.
Speaker-count constraints, public word offsets, and other unsupported features remain invalid.
Without the optional backend configuration, the adapter rejects diarization explicitly.
Plain requests retain the 60-second audio limit and the current plain response shape.
The variant extends the whole-request ceiling to 28,800 seconds; the ordinary configurations retain 300 seconds.

The [variant configuration](../../config/kyutai-stt-diarization-cpu.toml) sets:

| Key | Value |
| --- | --- |
| `request_timeout_seconds` | `28800` |
| `diarization.python` | `/opt/diarization/.venv/bin/python` |
| `diarization.worker_path` | `/opt/diarization/worker.py` |
| `diarization.model_dir` | `/diarization-models` |
| `diarization.scratch_dir` | `/recordings` |
| `diarization.device` | `cpu` |
| `diarization.max_audio_seconds` | `14400` |
| `diarization.finalization_timeout_seconds` | `14400` |

The parent writes raw 24 kHz PCM16 into a private disk directory beneath `/recordings`.
After audio half-close, it closes the input and starts one child with explicit local paths.
The child verifies the pinned immutable model tree and processes the complete audio once.
Only successful atomic NDJSON output supplies exclusive speaker segments.
The parent kills and reaps the child on cancellation or timeout before resource readmission.
It removes its private audio and output directory on success, failure, or cancellation.
The integration requires a child-specific `TMPDIR`, `TMP`, and `TEMP` override to that private directory before spawn.
Native library temporary files then share the session cleanup boundary.
A crash or power loss can leave stale owned directories; the root guide documents operator cautions and disk quota requirements.

Interim cumulative text remains provisional and contains no final speaker attribution.
The final cumulative response contains `WordInfo.speaker_label` values for approximate word attribution.
ASR emission boundaries approximate word position; they do not provide acoustic word alignment.
Unmatched words use an empty speaker label.
Speaker labels apply only within this recording and identify no real person.
The public response exposes no word times or confidence scores.
The final encoded response must fit **4 MiB**; overflow produces an explicit error, not truncated success.
The backend also bounds transcript text and event counts.
Disk exhaustion, invalid child output, child failure, and deadlines fail the request explicitly.
No audio or transcript enters telemetry.

The separate [Dockerfile](../../docker/kyutai-stt/Dockerfile.diarization-cpu) uses the frozen Linux x86-64 CPU lock and CPython 3.11.14.
Its runtime installs FFmpeg 5 shared libraries through Debian Bookworm's `ffmpeg` package.
It also installs `libstdc++6`, `libgomp1`, `libsndfile1`, and CA certificates.
Torch 2.8 CPU and TorchCodec 0.7 require this separate environment; do not share the TTS environment.
Builds fetch software dependencies but never model weights.
Native import and inference checks require the actual Linux target.
Four-hour RAM, runtime, real-model accuracy, and cancellation capacity remain unverified.
There is no constant-memory global-clustering claim.
Both optional Dockerfiles run native import and version assertions in their final runtime stages during an operator build.
These checks load no model weights and allocate no GPU tensors.
They establish neither target GPU readiness nor real inference capacity.

## ARM64 CUDA diarization candidate

The optional [CUDA overlay](../../compose.diarization-cuda.yaml) extends `compose.cuda.yaml` with `kyutai-stt:diarization-cuda`.
It uses [Dockerfile.diarization-cuda](../../docker/kyutai-stt/Dockerfile.diarization-cuda) and [kyutai-stt-diarization-cuda.toml](../../config/kyutai-stt-diarization-cuda.toml).
The configuration matches the CPU variant's paths and deadlines, but both inference devices select `cuda:0`.
The request contract, approximate labels, disk bounds, and cleanup requirements above remain unchanged.

Rust uses the current CUDA 12.8.1 Ubuntu 24.04 development image and compute capability 8.6.
A separate Python builder uses that same development image for Torch CMake toolkit discovery.
Pinned uv installs managed CPython 3.11.14 beneath `/opt/python`.
The builder checks `Python.h` and the interpreter's configured library before native compilation.
The [managed Python distribution format](https://gregoryszorc.com/docs/python-build-standalone/main/distributions.html#install-only-archive) retains the Python installation tree, including headers and libraries.
The runtime receives `/opt/python` and `/opt/diarization/.venv` at their original paths.
It uses the pinned CUDA 12.8.1 Ubuntu 24.04 runtime image and matching Ubuntu FFmpeg 6 shared-library ABI.

The [worker guide](../pyannote-diarization/README.md#arm64-torchcodec-source-build) owns the exact frozen source definition and build procedure.
The builder first installs Torch and the frozen build tools, but excludes TorchCodec.
It then exposes pybind11's CMake directory and compiles pinned TorchCodec 0.8.1 without build isolation for that package only.
The source pin is `c47b7dfe05aec660938437febc2055e6caedca5b`.
System prerequisites include Git, a C++ compiler, Make, `pkg-config`, CUDA development tooling, and all seven FFmpeg development packages.
Those packages cover `libavdevice`, `libavfilter`, `libavformat`, `libavcodec`, `libavutil`, `libswresample`, and `libswscale`.
The frozen environment supplies CMake 3.31.6, pybind11 2.13.6, setuptools 80.9.0, and wheel 0.45.1.

The Dockerfile requires an explicit `I_CONFIRM_THIS_IS_NOT_A_LICENSE_VIOLATION=1` build argument immediately before the source build.
No default affirms that guard.
The operator must review TorchCodec source and FFmpeg license/configuration obligations before affirmation.
The root [CUDA candidate guide](../../README.md#optional-arm64-cuda-diarization-candidate) describes all required Compose variables and host checks.
The native recipe follows upstream's generic Linux source build; upstream does not certify ARM64 compatibility here.
Native compilation, native imports, actual GPU execution, and four-hour capacity remain unverified.
CPU-only TorchCodec handles no GPU video decode; Torch/Pyannote still use CUDA without CPU fallback.
The base GPU reservation remains unchanged and proves no exclusive or sufficient shared VRAM capacity.

## CUDA

The optional `cuda` Cargo feature and `docker/kyutai-stt/Dockerfile.cuda` select explicit CUDA float32 with no CPU fallback. The CPU default remains unchanged. The CUDA image targets Linux ARM64 SBSA, not Jetson/L4T, with CUDA 12.8.1 and `sm_86` kernels for RTX A6000. It requires NVIDIA driver 570.124.06 or newer and NVIDIA Container Toolkit. Even CUDA health/preparation commands require the driver libraries. Compose exposes the selected `STT_GPU_DEVICE_ID` as service-visible `cuda:0`, sets two Tokio workers, and retains nonroot, read-only, private-network operation. Image construction does not prove hardware readiness, inference correctness, or shared VRAM capacity.

## Checks without weights

Use the root workspace format, check, Clippy, and test commands in [CONTRIBUTING.md](../../CONTRIBUTING.md#validate). Native compilation requires no weights. Startup, owner-thread, lifecycle, admission, deadline, wire, device-validation, and mock-child tests require no weights or model downloads. These checks prove local control-flow contracts, not actual device reset equivalence, memory stability, cancellation latency, or hard-hang recovery. Real inference and GPU validation require separate approval, prepared artifacts, suitable hardware, and the [release-candidate acceptance checks](../../docs/deployment.md#stt-release-candidate-acceptance).
