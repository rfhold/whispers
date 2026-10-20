# Kyutai STT service

The root workspace's `kyutai-stt-server` package serves Google Speech v2 `Recognize` and `StreamingRecognize` through native Candle/Moshi inference. Inference stays outside the router. Both services share the root `whispers-proto` wire contracts without regeneration. [PROVENANCE.md](PROVENANCE.md) records source revisions and licenses.

## Contract and limits

Requests must select `kyutai-stt-2.6b-en` and supply raw little-endian signed PCM16, mono, 24 kHz. Unary recognition accepts inline content only. Streaming starts with a configuration message, then audio messages of at most 15,360 bytes. Language codes may be empty, `en`, or `en-US`. Unsupported formats and options are rejected; other RPCs remain `UNIMPLEMENTED`. Interim results are cumulative hypotheses, not append-only fragments. Timestamps and confidence scores are absent.

The adapter uses upstream `moshi::asr::State::step_pcm`, native float32, 1,920-sample frames, and 66 silence frames for final drain. Defaults allow 60 seconds of audio, a 300-second whole-request deadline, eight application and eight HTTP slots, one inference session, and 64 KiB transcript output. Header admission and HTTP/2 capacity remain bounded. Deadlines include request headers and the complete response body; errors use gRPC status/trailers. Cancellation or worker failure kills and reaps the process before readmission. Transport shutdown is bounded to five seconds. Health becomes ready only after model verification, loading, and two warmup frames.

The crate retains its narrowly scoped `unsafe_op_in_unsafe_fn = deny` policy for checksum-verified, immutable safetensors mmap. Other workspace crates retain `unsafe_code = forbid`.

## Build and prepare

Run commands from the repository root. Preparation is explicit and is not part of ordinary tests or service startup:

```sh
cargo build --locked -j2 --package kyutai-stt-server
target/debug/kyutai-stt-server prepare-model --model-dir models/kyutai-stt
docker build -f docker/kyutai-stt/Dockerfile -t kyutai-stt:latest .
```

Preparation downloads only pinned artifacts in [model/manifest.json](model/manifest.json), verifies sizes and SHA-256 hashes, and refuses corrupt files or existing partial downloads. No model assets belong in the repository or image. Allow roughly 5.62 GB for downloads and 10.5 GB for float32 weights in memory, plus runtime overhead. Serve artifacts read-only and readable by UID 65532. `compose.cpu.yaml` mounts `models/kyutai-stt` at `/models` without creating the host directory.

The executable interfaces are `kyutai-stt-server --config PATH`, `kyutai-stt-server health --endpoint URL`, and `kyutai-stt-server prepare-model --model-dir PATH`. CPU and CUDA images both use `/etc/kyutai-stt/config.toml`; source configuration lives in `config/kyutai-stt-{cpu,cuda}.toml`. Both listen on port 50051 and use `/models`. Serving does not download missing artifacts.

## CUDA

The optional `cuda` Cargo feature and `docker/kyutai-stt/Dockerfile.cuda` select explicit CUDA float32 with no CPU fallback. The CPU default remains unchanged. The CUDA image targets Linux ARM64 SBSA, not Jetson/L4T, with CUDA 12.8.1 and `sm_86` kernels for RTX A6000. It requires NVIDIA driver 570.124.06 or newer and NVIDIA Container Toolkit. Even CUDA health/preparation commands require the driver libraries. Compose exposes the selected `STT_GPU_DEVICE_ID` as service-visible `cuda:0`, sets two Tokio workers, and retains nonroot, read-only, private-network operation. Image construction does not prove hardware readiness, inference correctness, or shared VRAM capacity.

## Checks without weights

Use the root workspace format, check, Clippy, and test commands in `CONTRIBUTING.md`. The imported startup, lifecycle, admission, deadline, wire, device-validation, and fake-process tests require no weights or downloads. Real inference and GPU validation require separately prepared artifacts and suitable hardware.
