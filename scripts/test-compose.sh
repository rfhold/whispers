#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
project="whispers-test-$(date +%s)-$$"
export WHISPERS_HOST_PORT=0
compose=(docker compose --project-name "$project" --file compose.yaml --profile test)

cleanup() {
  "${compose[@]}" --profile smoke down --remove-orphans
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" up --build --wait --wait-timeout 120
"${compose[@]}" run --build --rm --no-deps smoke
