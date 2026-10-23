# Kyutai TTS service

The root workspace's `kyutai-tts-server` package implements Google Text-to-Speech v1 `SynthesizeSpeech` and `StreamingSynthesize`. A persistent isolated Python worker runs pinned upstream Moshi inference, with one inference session. The root `whispers-proto` crate supplies the unchanged shared wire contract. `ListVoices` and other unsupported RPCs remain `UNIMPLEMENTED`.

## Contract and limits

Select `voice.model_name = kyutai-tts-1.6b-en-fr`, voice `expresso-happy` (or the configured default), and language `en-US` or `fr-FR`. Sample rate is omitted/zero or 24,000; speaking rate is omitted/zero or 1. Unary `LINEAR16` (encoding 1) produces WAV containing mono PCM16 at 24 kHz. Streaming `PCM` (encoding 7) produces headerless PCM16; omitted streaming audio configuration selects native PCM. There is no format conversion.

Streaming requires configuration first, then text. Partial words, spaces, and the final word survive message boundaries. Upstream lookahead, acoustic delay, and final draining are retained; enough text can produce audio before half-close. SSML, markup, prompts, pronunciations, custom voices, gender, pitch, gain, effects, advanced options, other encodings, and unknown identifiers are rejected.

Default limits are 5,000 text bytes, 120 audio seconds, 2,000 generation steps, four inference threads, 600 seconds to load, and a 300-second whole-session deadline. Header admission, capacity-aware HTTP/2, bounded 64 KiB IPC, two queued audio frames, and one worker frame per command prevent unbounded work. Deadlines include headers and complete response bodies, with gRPC status/trailers. Failure, cancellation, malformed IPC, or timeout during inference kills and reaps the worker; the service becomes not ready and requires restart. An idle request deadline does not invalidate a clean loaded model. Transport shutdown is bounded to five seconds.

Lifecycle logs use JSON without text, audio, arbitrary metadata, or upstream exception details.
The shared [telemetry contract](../../docs/telemetry.md) covers optional OTLP traces, metrics, and correlated logs.
This adapter uses `service.namespace=whispers`, `service.name=kyutai-tts`, and the configured deployment environment.
Only W3C version-00 `traceparent` propagates; authorization, baggage, and `tracestate` do not.
Adapter spans cover RPC, inference session, and cleanup boundaries, not Python model internals or GPU kernels.
This backend has no authentication, inbound TLS, or metrics scrape endpoint.

## Build and prepare

Run from the repository root. The CPU dependency environment uses Python 3.11 and the frozen `services/kyutai-tts/uv.lock` (Torch 2.8.0+cpu).
Native Linux ARM64 dependency installation requires Git, Rust 1.96.0, a C++ compiler, Make, and pkg-config for `sphn`.
The Docker builder supplies these tools; the runtime requires neither Git nor Rust.
Build and prepare explicitly:

```sh
docker build -f docker/kyutai-tts/Dockerfile -t kyutai-tts:latest .
uv sync --project services/kyutai-tts --frozen --no-dev --no-install-project
services/kyutai-tts/.venv/bin/python services/kyutai-tts/python/prepare.py --model-dir models/kyutai-tts
```

Preparation accepts `--cache-dir PATH` and `--local-files-only`. Its default cache is the writable model directory's `.cache`, not the user's home. It verifies pinned artifacts and refuses an existing manifest. When preparing through the container, override `HF_HUB_OFFLINE=0`, use a writable mount and cache, and invoke `/app/.venv/bin/python /app/python/prepare.py`. Serving always sets offline mode and verifies exact artifact hashes; it never downloads weights. Compose mounts `models/kyutai-tts` at `/models` read-only without creating the host path. Artifacts must be readable by UID 65532. The weight file is approximately 3.7 GB; float32 inference requires additional memory. A 16 GB Compose limit is not a capacity guarantee.

Executable interfaces are `kyutai-tts-server --config PATH` and `kyutai-tts-server health --endpoint URL`. Image configuration is `/app/config/kyutai-tts-cpu.toml` or `/app/config/kyutai-tts-cuda.toml`, sourced from root `config/`; the worker is `/app/python/worker.py`, Python is `/app/.venv/bin/python`, and artifacts are `/models`. Both images listen on port 50051. Local configuration is `config/kyutai-tts-local.toml`; choose the prepared Python environment explicitly there.

## Artifacts and licenses

Artifact names and hashes are authoritative in [python/artifacts.py](python/artifacts.py):

| Artifact | Source revision | License |
| --- | --- | --- |
| Model `kyutai/tts-1.6b-en_fr` | `f65439609986c392cb12df63938abcc550c3fb15` | CC BY 4.0 |
| Voice `kyutai/tts-voices` | `323332d33f997de8394f24a193e1a76df720e01a` | CC BY-NC 4.0 |

The voice is `expresso/ex03-ex01_happy_001_channel1_334s.wav.1e68beda@240.safetensors`. Its noncommercial restriction is separate from the model license. The historical 1.6B model identifier remains the API identifier; Kyutai describes approximately 1.8B parameters.

[PROVENANCE.md](PROVENANCE.md) records the pinned uv Git dependency, Moshi and Audiocraft MIT notices, and explicit optional-dependency exclusions.
The unmodified upstream package uses the genuine `sphn` dependency, with a locked Rust source build on Linux ARM64.
[../../proto/README.md](../../proto/README.md) records Google protocol sources and licenses. Images contain source/license metadata but no weights.

For artifact redistribution, preserve upstream attribution, source revisions, license references, and notices of modifications.
The [third-party notices](../../THIRD_PARTY_NOTICES.md#models-and-voice-assets) link the model and voice license terms.

## CUDA

`docker/kyutai-tts/Dockerfile.cuda` targets Linux ARM64 SBSA, not Jetson/L4T. It preserves Python 3.11.14, uv 0.9.2, the separate frozen `python/cuda/uv.lock`, Torch 2.9.1+cu128, CUDA runtime 12.8.90, cuBLAS 12.8.4.1, and cuDNN 9.10.2.21. The ARM64 Torch wheel SHA-256 is `cf4ad82430824a80a9f398e29369524ed26c152cf00c2c12002e5400b35e260d`; its `sm_80`, `sm_90`, `sm_100`, and `sm_120` kernels include `sm_80` cubins compatible with RTX A6000's 8.6 architecture.

Use driver 570.124.06 or newer and NVIDIA Container Toolkit. Compose selects `TTS_GPU_DEVICE_ID`, exposes that GPU as `cuda:0`, and sets two Tokio workers while retaining nonroot, read-only, private-network operation. Invalid or unavailable CUDA devices fail explicitly without CPU fallback. NVIDIA component terms apply separately; the pinned NVIDIA image carries `/NGC-DL-CONTAINER-LICENSE`. Image construction does not establish GPU execution or combined STT/TTS VRAM capacity.

## Checks without weights

```sh
python3 -m compileall -q services/kyutai-tts/python services/kyutai-tts/tests
python3 -m unittest discover -s services/kyutai-tts/tests -p 'test_*.py'
cargo test --workspace --locked -j2
```

Ordinary tests use fake workers and no model downloads. The ignored real CPU test requires `KYUTAI_TTS_REAL_PYTHON` and `KYUTAI_TTS_REAL_MODEL_DIR`; do not enable it without prepared artifacts and adequate resources.
