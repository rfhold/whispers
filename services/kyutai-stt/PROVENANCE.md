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
