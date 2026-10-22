# Third-party notices

Original Whispers code uses [Apache-2.0](LICENSE).
Third-party material retains its own copyright and license terms.
This overview links source provenance and license texts; it does not replace them.

## Source and protocol contracts

| Component | Terms and preserved notices | Provenance |
| --- | --- | --- |
| Google APIs schemas and generated contracts | [Apache-2.0](proto/LICENSE.googleapis) | [Pinned protocol sources](proto/README.md#provenance-and-licenses) |
| Protobuf well-known schemas, also present in the reflection descriptor | [BSD-3-Clause](proto/LICENSE.protobuf) | [Pinned protocol sources](proto/README.md#provenance-and-licenses) |
| Moshi Rust inference dependency | Upstream offers MIT or Apache-2.0; this service selects [Apache-2.0](services/kyutai-stt/licenses/LICENSE.moshi) | [STT provenance](services/kyutai-stt/PROVENANCE.md#native-inference) |
| delayed-streams-modeling STT configuration | [Apache-2.0](services/kyutai-stt/model/LICENSE-APACHE) | [STT provenance](services/kyutai-stt/PROVENANCE.md#native-inference) |
| Moshi Python inference dependency | [MIT](services/kyutai-tts/licenses/LICENSE.moshi) | [TTS provenance](services/kyutai-tts/PROVENANCE.md) |
| Audiocraft-derived code in Moshi | [MIT](services/kyutai-tts/licenses/LICENSE.audiocraft), copyright Meta Platforms, Inc. and affiliates | [TTS provenance](services/kyutai-tts/PROVENANCE.md) |

The `whispers-proto` package declares `Apache-2.0 AND BSD-3-Clause` because it includes both protocol sources through generated artifacts.
Other original project packages declare Apache-2.0; those declarations do not relicense their dependencies.

## Models and voice assets

The repository and container images contain no model weights or voice assets.
Explicit preparation downloads pinned upstream artifacts under separate terms.

| Artifact | Source and exact revision | Terms |
| --- | --- | --- |
| Kyutai STT 2.6B English Candle model | [kyutai/stt-2.6b-en-candle](https://huggingface.co/kyutai/stt-2.6b-en-candle/tree/8d380a4d647cd8f67b22e58f50424c8bf04c182b) | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| Kyutai TTS English/French model | [kyutai/tts-1.6b-en_fr](https://huggingface.co/kyutai/tts-1.6b-en_fr/tree/f65439609986c392cb12df63938abcc550c3fb15) | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| Community-1 diarization model by the pyannote team | [pyannote/speaker-diarization-community-1](https://huggingface.co/pyannote/speaker-diarization-community-1/tree/3533c8cf8e369892e6b79ff1bf80f7b0286a54ee) | [CC-BY-4.0 text](services/pyannote-diarization/licenses/CC-BY-4.0.txt), [component attribution](services/pyannote-diarization/ATTRIBUTION.md) |
| Selected Expresso Happy voice | [kyutai/tts-voices](https://huggingface.co/kyutai/tts-voices/tree/323332d33f997de8394f24a193e1a76df720e01a) | [CC BY-NC 4.0](https://creativecommons.org/licenses/by-nc/4.0/); noncommercial use only |

The [STT provenance](services/kyutai-stt/PROVENANCE.md#model-artifacts) and [TTS artifact guide](services/kyutai-tts/README.md#artifacts-and-licenses) identify exact assets and checksum manifests.
For redistribution, provide upstream attribution, source and license links, required notices, and an indication of modifications.
Prepared STT directories need this attribution and license context alongside their artifacts; preparation does not create a complete attribution bundle.
The Expresso voice's noncommercial restriction applies separately from the model and project licenses.
Community-1 preparation preserves its model cards, component credits, attribution, and CC-BY-4.0 text.
Its [worker guide](services/pyannote-diarization/README.md#explicit-model-preparation) describes gated access and the exact artifact inventory.
Preparation changes neither Community-1 weights nor upstream configuration; attribution does not imply endorsement.

## Binary and image distributions

Dependency locks identify versions; they do not replace dependency license texts or notices.
Each binary or image distribution needs notices for the components that it actually includes.
Python packages, native libraries, NVIDIA components, and base-image packages require artifact-specific license verification.
NVIDIA terms apply separately; see the [STT CUDA provenance](services/kyutai-stt/PROVENANCE.md#optional-cuda-container) and [TTS CUDA guide](services/kyutai-tts/README.md#cuda).
The optional CUDA diarization candidate compiles pinned BSD-3-Clause TorchCodec source against the image's FFmpeg libraries.
Its [source-build guide](services/pyannote-diarization/README.md#arm64-torchcodec-source-build) describes the explicit operator license guard.
The operator must review source, FFmpeg configuration, and intended distribution obligations before affirmation.
The guard does not establish complete license compliance or replace required notices.
This source overview does not establish complete image license compliance.
