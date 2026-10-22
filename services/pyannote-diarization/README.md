# Offline Community-1 diarization child

This directory provides the Python child used by an STT backend for recording-global speaker labels. It is not a network service, a transcription engine, or a replacement for the STT model. It runs the stock `pyannote.audio` Community-1 pipeline once over a complete recording and exports only `exclusive_speaker_diarization`. Keep its Python environment separate from Kyutai TTS.

## Capacity and process ownership

The input limit is four hours, **not a four-hour capacity guarantee**. The worker decodes the complete input, allocates floating-point audio, resamples it, and invokes stock global clustering. Audio allocations grow with duration. Global centroid clustering can require quadratic RAM in the number of embeddings. CPU RAM, CUDA VRAM, runtime, and shared-host capacity must be measured before enabling real workloads. There is no bounded-RAM, streaming, chunk-local clustering, or automatic CPU-fallback claim.

The parent must create a private temporary directory (mode `0700`), finish and close the audio file, then spawn one worker for it. The parent owns admission limits, deadlines, cancellation, process termination, reaping, and removal of the entire temporary directory. SIGTERM uses the default process termination behavior; the child does not start subprocesses or install a cancellation handler. After timeout or cancellation the parent must kill/reap the child before releasing its resource slot. Child exit releases its model state and CUDA context. A killed child can leave its private staging file; parent cleanup is mandatory.

## Dependencies and platform boundaries

Both dependency definitions require CPython **3.11** and pin `pyannote-audio==4.0.4`, NumPy `2.2.6`, SciPy `1.16.3`, and Hugging Face Hub `0.35.3`.

| Definition | Target | Native pairing | Installation status |
| --- | --- | --- | --- |
| `cpu/pyproject.toml`, `cpu/uv.lock` | Linux x86-64 | Torch `2.8.0+cpu`, TorchAudio `2.8.0+cpu` selected from the explicit PyTorch CPU index; TorchCodec `0.7.0` | Frozen dependency graph; target import/inference still requires validation. |
| `cuda/pyproject.toml`, `cuda/uv.lock` | Linux ARM64 SBSA | Torch `2.9.1+cu128`, TorchAudio `2.9.1` from the explicit CUDA 12.8 index; TorchCodec `0.8.1` from a pinned upstream commit | Frozen source definition; **native ARM64 build/import remains unverified**. See the source-build recipe below. |

TorchAudio names its candidate ARM64 wheels `2.9.1`, without `+cu128`. The definition uses that public version and retains the CUDA index. Linux ARM64 CPU also lacks a TorchCodec `0.7.0` wheel; the CPU lock deliberately claims only x86-64. The CUDA definition uses unmodified upstream source instead of an unavailable TorchCodec wheel. Do not fabricate wheel URLs. Do not install an ABI-mismatched TorchCodec. A macOS environment does not prove Linux readiness.

[Pyannote 4.0.4's requirements](https://github.com/pyannote/pyannote-audio/blob/4.0.4/pyproject.toml) specify Torch/TorchAudio >=2.8 and TorchCodec >=0.7. The [TorchCodec 0.8.1 compatibility table](https://github.com/pytorch/torchcodec/blob/v0.8.1/README.md) pairs TorchCodec 0.7 with Torch 2.8 and 0.8 with Torch 2.9. Do not share the CPU and candidate CUDA environments.

Native imports require compatible **shared FFmpeg libraries**, not just an executable on `PATH`: TorchCodec 0.7 supports FFmpeg majors 4–7. Its 0.8 series additionally supports FFmpeg 8 on Linux/macOS. Supply matching `libavcodec`, `libavformat`, `libavutil`, and related FFmpeg libraries through the system loader; Debian/Ubuntu `ffmpeg` packages are one source. Linux wheel tags require a compatible glibc (PyTorch uses manylinux 2.28). The CUDA target additionally requires an ARM64 SBSA-compatible NVIDIA driver, CUDA 12.8 runtime compatibility, and an accessible explicitly selected GPU. Passing a waveform avoids audio decoding through TorchCodec, but does not remove Pyannote's native import dependencies. This worker uses SciPy for resampling and does not launch FFmpeg subprocesses.

From the repository root, on a supported Linux CPU host:

```sh
uv sync --project services/pyannote-diarization/cpu --frozen --no-dev
services/pyannote-diarization/cpu/.venv/bin/python -c 'import torch, torchaudio, torchcodec; from pyannote.audio import Pipeline; from scipy.signal import resample_poly'
```

The import command loads code/native libraries only, not model weights. It is a required target check before inference. Locks are reproduced with:

```sh
uv lock --project services/pyannote-diarization/cpu --python 3.11 --no-build
uv lock --project services/pyannote-diarization/cuda --python 3.11 --no-build
```

Both definitions resolve without a native build. The CUDA resolver uses source-verified static metadata for TorchCodec; it does not execute `setup.py` or import Torch. Resolution is not native ARM64 compatibility, CUDA execution, or four-hour validation. No model downloads or real inference are part of dependency resolution or the mock tests.

### ARM64 TorchCodec source build

TorchCodec `v0.8.1` resolves to upstream commit **`c47b7dfe05aec660938437febc2055e6caedca5b`**. The CUDA lock pins this full commit from `https://github.com/meta-pytorch/torchcodec.git`. The [upstream source-build instructions](https://github.com/meta-pytorch/torchcodec/blob/c47b7dfe05aec660938437febc2055e6caedca5b/CONTRIBUTING.md#building-torchcodec-from-source) describe a generic Linux CMake build. They do not explicitly certify Linux ARM64. The release's Linux CPU/CUDA CI tests use x86-64 wheel artifacts. Therefore, this recipe defines a candidate ARM64 source build, not verified upstream ARM64 support.

The pinned [setup script](https://github.com/meta-pytorch/torchcodec/blob/c47b7dfe05aec660938437febc2055e6caedca5b/setup.py) imports Torch before metadata/build work. Its package metadata deliberately omits the Torch build dependency. The definition supplies exact static package metadata from the pinned `pyproject.toml` and `version.txt`: version `0.8.1`, Python `>=3.8`, no mandatory runtime dependencies. The project separately pins Torch `2.9.1+cu128`. Build isolation is disabled only for TorchCodec. Frozen project dependencies supply setuptools `80.9.0`, wheel `0.45.1`, pybind11 `2.13.6`, and CMake `3.31.6` before the native build. These are build tools, not changes to the stock decoder or diarization pipeline.

The pinned [CMake configuration](https://github.com/meta-pytorch/torchcodec/blob/c47b7dfe05aec660938437febc2055e6caedca5b/src/torchcodec/_core/CMakeLists.txt) defines the native requirements. TorchCodec source uses the BSD-3-Clause license; FFmpeg distribution obligations remain separate.

The target image needs:

- Linux ARM64 SBSA with a compatible glibc and a C++17 compiler/linker, plus Make or another CMake-supported build tool;
- Git and CPython 3.11 with matching development headers and libraries;
- CUDA **12.8 development tooling**, not merely a runtime image, because Torch's CMake discovery can require the toolkit even for CPU-only TorchCodec;
- `pkg-config` plus matching development headers, shared libraries, and `.pc` files for `libavdevice`, `libavfilter`, `libavformat`, `libavcodec`, `libavutil`, `libswresample`, and `libswscale`;
- FFmpeg major 4–8, with the same major and compatible shared-library ABI in the runtime image;
- loader paths for Torch/CUDA and FFmpeg libraries, and the compatible NVIDIA host driver for subsequent CUDA inference.

Typical Debian-family FFmpeg build packages are `pkg-config`, `libavdevice-dev`, `libavfilter-dev`, `libavformat-dev`, `libavcodec-dev`, `libavutil-dev`, `libswresample-dev`, and `libswscale-dev`. The parent image must supply the matching Python development package, compiler, Make, Git, and CUDA toolkit. Pin the parent image and system packages separately; the Python lock does not freeze those dependencies.

The recipe deliberately builds genuine **CPU-only TorchCodec** against the installed FFmpeg. The worker supplies a waveform and uses no GPU video decoder. Torch/Pyannote still use the explicitly selected CUDA GPU. `ENABLE_CUDA=0` does not disable PyTorch CUDA inference. This avoids unnecessary NVDEC, NPP, and TorchCodec CUDA-decoder build requirements.

Upstream requires an explicit license guard for wheels built against local FFmpeg. Before the build, the operator must review the image's FFmpeg license/configuration and the intended distribution obligations. Only after that review, set `I_CONFIRM_THIS_IS_NOT_A_LICENSE_VIOLATION=1` in the build environment. The scripts do not set that guard automatically. Do not use `BUILD_AGAINST_ALL_FFMPEG_FROM_S3`: upstream's prebuilt FFmpeg path is not an ARM64 artifact guarantee.

From the repository root, inside the target image with those prerequisites:

```sh
set -eu
uv sync --project services/pyannote-diarization/cuda --frozen --no-dev --no-install-package torchcodec
export CMAKE_PREFIX_PATH="$(services/pyannote-diarization/cuda/.venv/bin/python -m pybind11 --cmakedir)${CMAKE_PREFIX_PATH:+:$CMAKE_PREFIX_PATH}"
export CUDA_HOME=/usr/local/cuda
export CUDAToolkit_ROOT=/usr/local/cuda
export ENABLE_CUDA=0
export BUILD_VERSION=0.8.1
test "${I_CONFIRM_THIS_IS_NOT_A_LICENSE_VIOLATION:-}" = 1
uv sync --project services/pyannote-diarization/cuda --frozen --no-dev
services/pyannote-diarization/cuda/.venv/bin/python -c 'import torch, torchaudio, torchcodec; from pyannote.audio import Pipeline; from scipy.signal import resample_poly; assert torch.__version__ == "2.9.1+cu128"; assert torchcodec.__version__ == "0.8.1"'
```

Run these commands in a fail-fast shell. The first sync installs the frozen Torch/build dependencies but intentionally leaves TorchCodec absent. The second sync compiles the pinned source in that environment. The CMake prefix exposes pybind11's configuration. Adjust the CUDA paths only if the target image installs CUDA elsewhere. Retain the same FFmpeg ABI in the final runtime layer.

The native build, native imports, resulting wheel, and actual target GPU remain unverified. Compiler warnings become errors by default upstream; this recipe does not disable that policy. A target failure requires diagnosis, not a silent source patch, version substitution, or algorithm change.

## Explicit model preparation

Model identity: [`pyannote/speaker-diarization-community-1`](https://huggingface.co/pyannote/speaker-diarization-community-1/tree/3533c8cf8e369892e6b79ff1bf80f7b0286a54ee), pinned revision `3533c8cf8e369892e6b79ff1bf80f7b0286a54ee`, **CC-BY-4.0**. Access is gated. An operator must review and accept the model's access conditions on Hugging Face separately and arrange authenticated access through the Hub's external credential mechanism. Neither script accepts terms, requests credentials as arguments, prints credentials, or changes access grants. `--gated-access-confirmed` acknowledges a completed external operator action; it does not perform it.

Only `prepare.py` may download artifacts, and only when explicitly run by an authorized operator. Example, after creating the writable parent directories and arranging credentials outside the command line:

```sh
services/pyannote-diarization/cpu/.venv/bin/python services/pyannote-diarization/prepare.py \
  --gated-access-confirmed \
  --cache-dir /srv/whispers-model-cache/community-1 \
  --model-dir /srv/whispers-models/community-1-3533c8cf8e369892e6b79ff1bf80f7b0286a54ee
```

Use distinct cache and model directories. Keep both outside the repository. The local ignore rules cover `models/`, `cache/`, weight files, audio, output, and virtual environments. These rules do not authorize copies of private recordings or experiment data into the repository.

Preparation downloads only the allowlisted files at the pinned revision into the Hub cache. It copies regular artifact contents into a sibling staging directory. It adds the bundled license/attribution files, verifies pinned SHA256 values, and writes `manifest.json`. It then atomically promotes the directory and preserves any current destination. Prepared files have mode `0444` and directories `0555`. No weights or upstream configuration are modified. A failed preparation removes its staging directory but retains the download cache for the operator to manage. Existing model directories are never updated in place; publish a new versioned path instead.

`artifacts.py` is the authoritative pinned inventory. Model SHA256 values were obtained by hashing the public artifacts in a cached snapshot of this exact revision, without loading weights. They are content pins, not a claim of signed upstream supply-chain attestation. The inventory contains:

- `config.yaml` and the complete main `README.md`;
- `segmentation/pytorch_model.bin`;
- `embedding/pytorch_model.bin` and `embedding/README.md`;
- `plda/plda.npz`, `plda/xvec_transform.npz`, and `plda/README.md`;
- repository-authored `ATTRIBUTION.md` and the reproduced CC-BY-4.0 terms at `licenses/CC-BY-4.0.txt`.

The manifest is UTF-8 JSON with exactly `format: 1`, `model`, `revision`, and `files`. Each `files` key is an allowlisted relative POSIX path with exactly `{"sha256": "<64 lowercase hex>", "bytes": <positive integer>}` as its value. Startup validates identity, exact inventory, sizes, and hashes against the code pins before importing inference libraries. It rejects malformed/duplicate manifest keys, traversal, symlink paths/ancestors, special files, unexpected files/directories, and files observed changing during hashing. It does not trust hashes supplied solely by the manifest. All three component paths are bundled, and the pinned stock configuration expands `$model` references to local component subdirectories.

Mount the prepared artifact tree read-only, with ownership and parent permissions that prevent replacement by the runtime user. Permission bits alone are not an immutable filesystem or protection from an administrator changing files after verification. The worker requires trusted immutable artifacts throughout model loading, trusted code/dependencies, and a parent-owned private input/output directory. It is not a filesystem sandbox against concurrent privileged mutation. Paths must use real ancestors, not symlink aliases (on macOS, use `/private/...` rather than `/var/...` aliases).

## Offline worker contract

```sh
services/pyannote-diarization/cpu/.venv/bin/python services/pyannote-diarization/worker.py \
  --audio /private/job/input.pcm \
  --model-dir /srv/whispers-models/community-1-3533c8cf8e369892e6b79ff1bf80f7b0286a54ee \
  --output /private/job/speakers.ndjson \
  --device cpu
```

`--device` is required: `cpu` or `cuda:N` with an explicit nonnegative GPU index (up to four decimal digits). There is no `auto`, MPS selection, URL input, model identifier resolution, or CPU fallback. CUDA selection fails if the requested GPU is unavailable. CUDA requires the unverified native source-build step described above.

Input must be a complete, nonempty regular file of raw **mono signed PCM16 little-endian, 24,000 Hz**, without a WAV header. Its byte count must be even and at most **691,200,000 bytes** (four hours). The parent is responsible for the format, channel/rate assertion, and exclusive ownership: raw PCM has no self-describing header to validate. The worker converts to float32 and uses `scipy.signal.resample_poly(waveform, 2, 3)` for 16 kHz input to the pipeline. It makes one pipeline call for the whole recording; it neither clips invalid output timestamps nor silently emits a partial result.

Before inference imports, the child sets `HF_HUB_OFFLINE=1`, `TRANSFORMERS_OFFLINE=1`, `HF_DATASETS_OFFLINE=1`, `HF_HUB_DISABLE_TELEMETRY=1`, `HF_HUB_DISABLE_IMPLICIT_TOKEN=1`, `PYANNOTE_METRICS_ENABLED=false`, and `OTEL_SDK_DISABLED=true`. It removes common token/API-key environment variables, disables progress bars, loads only a verified local pipeline path with `token=False`, and suppresses Python/native stdout and stderr diagnostics. Pyannote metrics and OTEL are both disabled because the metrics implementation constructs its exporter even when metrics are disabled. Environment flags are application controls, not OS-level network isolation; enforce egress denial separately where required. The scripts do not print audio, transcripts, private paths, model diagnostics, or exception details. Errors produce only a generic stderr message and nonzero exit.

Successful output is NDJSON, one row per exclusive segment:

```json
{"start":0.0,"end":1.25,"speaker":"SPEAKER_00"}
```

Times are finite seconds with `0 <= start < end <= actual input duration`, ordered and nonoverlapping. Speakers must be nonblank strings of at most 256 UTF-8 bytes, without ASCII control characters. Caps are **16 MiB total**, **4096 bytes per encoded line including newline**, and **200,000 segments**. Adjacent same-speaker segments are preserved. Empty output is valid silence. A malformed or oversized track fails in full.

The worker writes a private `0600` sibling temporary file, flushes/fsyncs it, then atomically links it to the requested output path without overwriting an existing file. Validation and write failures clean up staging output. The requested output never exposes a partial track. Success is exit code zero with a complete output file; stdout is empty. A crash/kill may leave staging data for the parent's mandatory cleanup. The parent receives neither waveform nor transcript through the child protocol.

## Mock-only checks

These require only Python's standard library, not installed Pyannote, Torch, FFmpeg, access credentials, or model files:

```sh
python3 -m compileall -q services/pyannote-diarization
python3 -m unittest discover -s services/pyannote-diarization -p 'test_*.py'
```

Tests exercise input/device bounds, manifest/hash/path/replacement checks, offline settings before inference, a fake stock-pipeline whole-recording call, output bounds/caps/atomic publication/failure cleanup, preparation promotion, and generic diagnostics. They do not establish native import readiness, model accuracy, real silence behavior, cancellation integration, CUDA execution, or four-hour capacity.

See [ATTRIBUTION.md](ATTRIBUTION.md) for component credit, preserved model cards, and the distinction between this Apache-2.0 source, MIT-licensed upstream Python code, and CC-BY-4.0 model artifacts.
