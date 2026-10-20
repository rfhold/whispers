#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

for plugin in protoc-gen-prost protoc-gen-tonic; do
  if [[ "$("$plugin" --version)" != "0.5.0" ]]; then
    echo "$plugin 0.5.0 is required" >&2
    exit 1
  fi
done

buf generate
buf build --as-file-descriptor-set --exclude-source-info \
  -o crates/whispers-proto/src/google_descriptor_set.bin
cargo fmt --package whispers-proto
