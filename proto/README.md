# Google speech contracts

This directory vendors the complete, unmodified schemas for these services:

- `google.cloud.speech.v2.Speech` from `google/cloud/speech/v2/cloud_speech.proto`.
- `google.cloud.texttospeech.v1.TextToSpeech` from `google/cloud/texttospeech/v1/cloud_tts.proto`.

The source closure contains 17 protobuf files, with every transitive import present locally.
Ordinary generation requires no source downloads or Buf registry dependencies.

## Provenance and licenses

Files outside `google/protobuf/` come from [googleapis/googleapis](https://github.com/googleapis/googleapis/tree/e7513c828b8db536fa12fc5493d541f323aedf90).
The exact commit is `e7513c828b8db536fa12fc5493d541f323aedf90`.
`LICENSE.googleapis` contains the upstream Apache License 2.0.
Each source file retains its upstream copyright and license header.

Files under `google/protobuf/` come from [protocolbuffers/protobuf v33.0](https://github.com/protocolbuffers/protobuf/tree/a79f2d2e9fadd75e94f3fe40a0399bf0a5d90551/src/google/protobuf).
The exact commit is `a79f2d2e9fadd75e94f3fe40a0399bf0a5d90551`.
`LICENSE.protobuf` contains the upstream BSD license.
Each source file retains its upstream copyright and license header.

Do not edit the vendor schemas or add local schemas under `google/`.
Buf applies its `STANDARD` lint rules outside that vendor directory.

## Generation

The verified tool versions are Buf `1.73.0`, `protoc-gen-prost` `0.5.0`, and `protoc-gen-tonic` `0.5.0`.
Install the Rust plugins with:

```sh
cargo install protoc-gen-prost --version 0.5.0 --locked
cargo install protoc-gen-tonic --version 0.5.0 --locked
```

From the repository root, run:

```sh
buf lint
./scripts/generate-proto.sh
```

The script checks both plugin versions and runs Buf generation, descriptor export, and Rust formatting.
The crate uses committed output; Cargo never invokes protoc or Buf.
The descriptor set preserves all imports and custom options but excludes source info.
Well-known protobuf types use `prost-types`; the generator does not duplicate those Rust types.

The Rust dependencies match the sibling convention: `prost`/`prost-types` `0.14.1` and `tonic`/`tonic-prost` `0.14.2`.
The workspace pins Rust `1.96.0`, edition `2024`, and resolver `3`.

## Rust API

`whispers_proto` exposes:

- `google::cloud::speech::v2`, also available as `stt`.
- `google::cloud::texttospeech::v1`, also available as `tts`.
- `google::api`, `google::longrunning`, `google::protobuf`, and `google::rpc`.
- `FILE_DESCRIPTOR_SET`, the complete binary descriptor set for native gRPC reflection.

Generated clients retain native Tonic transport support.
The generated server traits retain every upstream RPC.
Plugin `0.5.0` provides no default-stub option.
Servers must explicitly implement unused RPCs with `tonic::Status::unimplemented`.
The Speech trait requires 23 methods and `StreamingRecognizeStream`.
The TextToSpeech trait requires three methods and `StreamingSynthesizeStream`.
The imported Operations service also has generated clients and servers; no server registration occurs in this crate.

The crate disables doctests because upstream examples contain protobuf and YAML, not Rust.
Unit tests check descriptor completeness, service identities, and the four required RPC stream modes.
