# Source and model provenance

## Native inference

Cargo fetches unmodified `rust/moshi-core` from [kyutai-labs/moshi](https://github.com/kyutai-labs/moshi/tree/e6a55d2722a65870ef52a6c9f6ecfc0e90f38362/rust/moshi-core).
The exact revision is `e6a55d2722a65870ef52a6c9f6ecfc0e90f38362`.
`licenses/LICENSE.moshi` preserves the upstream Apache 2.0 text.
The upstream package declares `MIT/Apache-2.0`; this service uses the supplied Apache license.
The adapter pins Candle 0.9.1; Cargo.lock resolves upstream's compatible Candle requirements to that same version.
The default graph enables no accelerator features; `cuda` retains the upstream CUDA feature path.
Upstream source files retain their copyright headers in the Cargo dependency checkout.

`model/lm.toml` copies the model section of `configs/config-stt-en-hf.toml` from delayed-streams-modeling.
The exact revision is `4c4f65e147df056adf3346290d64c7b9649b18c9`.
The config uses the upstream Apache 2.0 option; `model/LICENSE-APACHE` preserves its license text.
The adapter follows that configuration: 32 codebooks, delay 32, temperature zero, learned delay padding, batch one.
Mimi frame size 1920 follows the pinned Moshi server ASR adapter; the model card specifies 12.5 Hz at 24 kHz.
The adapter selects CPU float32 by default, or explicit CUDA float32 through the optional `cuda` feature.
It invokes upstream `moshi::asr::State::step_pcm`, not a local inference rewrite.

## Model artifacts

Kyutai authors the [STT 2.6B English Candle model](https://huggingface.co/kyutai/stt-2.6b-en-candle).
Revision: `8d380a4d647cd8f67b22e58f50424c8bf04c182b`.
The pinned model card declares CC BY 4.0 for model weights.
[model/manifest.json](model/manifest.json) contains exact names, sizes, and SHA-256 checksums.
Preparation fetches only those artifacts from that revision.
The repository and Docker image contain no weights.

Preparation copies the manifest's artifacts, not the model card or a complete attribution bundle.
If you redistribute a prepared STT directory, include Kyutai attribution and the source URL and revision.
Include the CC BY 4.0 license reference.
Preserve upstream copyright and other required notices supplied with the artifacts.
Identify any modifications; checksum verification does not satisfy attribution requirements.
See [model redistribution terms](../../THIRD_PARTY_NOTICES.md#models-and-voice-assets).

## Optional Community-1 child

The opt-in CPU variant uses unmodified `pyannote.audio` 4.0.4 through a separate Python child.
Its [worker guide](../pyannote-diarization/README.md) records exact CPU dependency pins and the platform boundary.
The frozen CPU lock targets Linux x86-64 with CPython 3.11, Torch 2.8 CPU, and TorchCodec 0.7.
The runtime supplies Debian Bookworm FFmpeg shared libraries; no model artifacts enter the image.

The pyannote team authors [Community-1](https://huggingface.co/pyannote/speaker-diarization-community-1/tree/3533c8cf8e369892e6b79ff1bf80f7b0286a54ee).
The pinned revision is `3533c8cf8e369892e6b79ff1bf80f7b0286a54ee`; its model terms are CC-BY-4.0.
The [artifact inventory](../pyannote-diarization/artifacts.py) pins exact contents, byte counts, and hashes.
Explicit preparation retains upstream model cards, component provenance, [attribution](../pyannote-diarization/ATTRIBUTION.md), and the [CC-BY-4.0 terms](../pyannote-diarization/licenses/CC-BY-4.0.txt).
Preparation changes neither weights nor upstream configuration.
Gated model access requires separate operator acceptance; package installation grants no model access.
Upstream Pyannote Python code uses MIT; original worker code uses the repository's Apache-2.0 license.
The root [third-party notices](../../THIRD_PARTY_NOTICES.md) describe separate distribution obligations.

The separate CUDA candidate uses Torch 2.9.1+cu128, TorchAudio 2.9.1, and TorchCodec 0.8.1 from unmodified upstream source.
Its frozen lock pins TorchCodec commit `c47b7dfe05aec660938437febc2055e6caedca5b` from `https://github.com/meta-pytorch/torchcodec.git`.
The [worker source-build guide](../pyannote-diarization/README.md#arm64-torchcodec-source-build) records source metadata, exact build tools, and generic Linux upstream support limits.
TorchCodec source uses BSD-3-Clause; FFmpeg obligations remain separate.
The Dockerfile requires operator license affirmation before compilation against local FFmpeg.
It selects CPU-only TorchCodec, not a GPU video decoder; Pyannote still selects explicit CUDA inference.
The development and runtime images use the NVIDIA pins below, with Ubuntu 24.04 FFmpeg 6 shared libraries.
Managed Python 3.11.14 supplies its headers and libraries; both builder and runtime retain the same `/opt/python` tree.
Native ARM64 compilation, imports, inference, and capacity remain unverified.

## Google protocol snapshot

Both model services use the root `crates/whispers-proto/src` snapshot, including generated clients, servers, and the reflection descriptor.
The source snapshot had no Git commit; this content digest pins that unchanged shared source tree.
SHA-256: `743c6ef00b1bf9c5a5f14459ec50ee3d21149d369ce0d2724cb24244c9debe95`.
Digest input sorts relative POSIX file paths, then concatenates each path, NUL, file bytes, and NUL.
The shared crate manifest preserves exact Prost 0.14.1 and Tonic/Tonic-Prost 0.14.2 dependencies.
No local path dependency points outside this repository.

[proto/README.md](../../proto/README.md) records the upstream Google source revisions and local generation tools.
The snapshot preserves all protobuf sources and both upstream license files.
Googleapis revision: `e7513c828b8db536fa12fc5493d541f323aedf90` under Apache 2.0.
Protobuf revision: `a79f2d2e9fadd75e94f3fe40a0399bf0a5d90551` under its BSD license.

Cargo.lock pins registry dependencies and the full Moshi Git revision; image builds fetch dependency source through Cargo.
No dependency fetch occurs during service startup.
The image includes the Google and Moshi license notices.

## Optional CUDA container

`docker/kyutai-stt/Dockerfile.cuda` at the repository root pins NVIDIA CUDA 12.8.1 on Ubuntu 24.04:

| Stage | Source tag | Manifest-list SHA-256 | Linux ARM64 manifest SHA-256 |
| --- | --- | --- | --- |
| Build | `nvidia/cuda:12.8.1-devel-ubuntu24.04` | `520292dbb4f755fd360766059e62956e9379485d9e073bbd2f6e3c20c270ed66` | `2c95d0ef8c360f8e27b13c58482439699383bc7f86247e2eb93028c1ddde4789` |
| Runtime | `nvidia/cuda:12.8.1-runtime-ubuntu24.04` | `ebef3c171eeef0298e4eb2e4be843105edf3b8b0ac45e0b43acee358e8046867` | `b812652a5ef3027cb5e313c6f79a22d11ddccdcfd18d255ec8f571924f8c01eb` |

The ARM64 images use NVIDIA's generic SBSA packages, not Jetson packages.
The runtime inherits `/NGC-DL-CONTAINER-LICENSE` from NVIDIA's image.
NVIDIA's [CUDA container sources](https://gitlab.com/nvidia/container-images/cuda) describe its base images.
The [CUDA Toolkit EULA](https://docs.nvidia.com/cuda/eula/index.html) governs NVIDIA components separately from the model and Moshi licenses.
The build installs Rust 1.96.0 through rustup and leaves upstream inference sources unchanged.
`CUDA_COMPUTE_CAP=86` selects RTX A6000 `sm_86` kernels; no GPU autodetection or Flash Attention feature enters this variant.
Cargo.lock pins the optional CUDA registry dependencies independently of the default CPU dependency graph.
