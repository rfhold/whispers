# Community-1 model attribution

Prepared model: [pyannote/speaker-diarization-community-1](https://huggingface.co/pyannote/speaker-diarization-community-1/tree/3533c8cf8e369892e6b79ff1bf80f7b0286a54ee), revision `3533c8cf8e369892e6b79ff1bf80f7b0286a54ee`, by the pyannote team. License: [CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/). No model weights or upstream configuration are modified by preparation.

The prepared directory retains the complete upstream `README.md`, `embedding/README.md`, and `plda/README.md` for authorship, citations, training-data conditions, component provenance, and license notices. Keep these cards with any redistributed artifacts. The license terms are included in `licenses/CC-BY-4.0.txt`.

- Speaker segmentation: bundled Community-1 segmentation model by pyannote.
- Speaker embedding: `pyannote/wespeaker-voxceleb-resnet34-LM`, derived from WeSpeaker / VoxCeleb ResNet34-LM. Cite Hongji Wang et al., “WeSpeaker: A Research and Production Oriented Speaker Embedding Learning Toolkit,” ICASSP 2023, as requested in the embedding model card.
- PLDA and x-vector transforms: BUT Speech@FIT, Jiangyu Han and Petr Palka, as described in the PLDA model card.

This worker source is [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) under the repository license. The upstream `pyannote.audio` 4.0.4 package source is MIT-licensed; that package's installed distribution retains its license. Model licensing and gated access are separate from Python package licensing. Attribution does not imply endorsement.
