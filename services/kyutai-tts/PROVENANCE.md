# Python inference dependency

uv installs the unmodified `moshi` Python package from [kyutai-labs/moshi](https://github.com/kyutai-labs/moshi/tree/e6a55d2722a65870ef52a6c9f6ecfc0e90f38362/moshi).
Both manifests select revision `e6a55d2722a65870ef52a6c9f6ecfc0e90f38362`, subdirectory `moshi`, package version `0.2.13`.
The CPU and CUDA locks record the full Git revision and registry artifact hashes.
Builds require network access for locked dependencies; service startup remains offline.

[licenses/LICENSE.moshi](licenses/LICENSE.moshi) preserves the MIT notice.
[licenses/LICENSE.audiocraft](licenses/LICENSE.audiocraft) preserves the MIT notice for Audiocraft-derived code, copyright Meta Platforms, Inc. and affiliates.
The installed package retains upstream source copyright headers.

The worker imports `moshi.models.tts.TTSModel`, `moshi.models.lm.LMGen`, and the DSM text state machine.
No local inference patch or source copy remains.
The genuine `sphn==0.2.1` dependency replaces the former lazy-import patch.
Linux ARM64 builds compile its PyPI source distribution with Rust 1.96.0 and its supplied Cargo.lock via `--locked`.
The source distribution hash appears in each uv lock.
Build constraints pin setuptools 80.9.0, maturin 1.9.6, and cmake 3.31.6.
The cmake pin preserves compatibility with `audiopus_sys`'s upstream Opus build.
Builder-only Rust and native tools do not enter the runtime image.

Both manifests exclude upstream `bitsandbytes`, `sounddevice`, and `aiohttp` through explicit false-platform dependency overrides.
These packages support optional quantization, playback, and HTTP interfaces, which this worker does not import or expose.
The worker uses unquantized Torch inference and its own bounded process protocol.
Other upstream requirements remain intact, including `sphn`; no fake audio module or inference monkeypatch exists.
CPU Torch remains `2.8.0+cpu`; CUDA Torch remains `2.9.1+cu128`.
The CPU lock supports Linux x86_64 and ARM64; the CUDA lock requires Linux ARM64/SBSA.
Image build assertions import the installed Moshi package without weights and verify the Torch variant.
The CUDA assertion checks `sm_80` binary support, which covers the RTX A6000 `sm_86` target through forward compatibility.
Actual GPU readiness, inference, and capacity require target-host tests.

Model and voice provenance remain in [README.md](README.md#artifacts-and-licenses).
Google contract provenance remains in [../../proto/README.md](../../proto/README.md).
