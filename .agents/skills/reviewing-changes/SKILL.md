---
name: reviewing-changes
description: Use when reviewing Whispers router, model services, protobuf, telemetry, containers, Pulumi, or documentation for speech routing, lifecycle, and stream safety risks.
---

# Reviewing Changes

Supply repository-specific inputs to the installed `making-changes` skill.
That skill owns the review process; this skill grants no edit or external-action authority.

## Sources

- [Router contract](../../../README.md) defines RPC scope, model selectors, configuration, and local exposure.
- [Contributor commands](../../../CONTRIBUTING.md) define generation, source checks, and container tests.
- [Vendored contracts](../../../proto/) define upstream wire fields and provenance.
- [Local configuration](../../../config/local.yaml) defines explicit test routes and limits.
- [STT contract and provenance](../../../services/kyutai-stt/README.md) define native inference, artifact preparation, and mmap limits.
- [TTS contract and licenses](../../../services/kyutai-tts/README.md) define the Python worker, audio formats, artifact pins, and dependency locks.
- [CPU stack](../../../compose.cpu.yaml) and [CPU routes](../../../config/cpu.yaml) connect private model services from this repository.
- [CUDA stack](../../../compose.cuda.yaml), [CUDA routes](../../../config/cuda.yaml), and [GPU host requirements](../../../README.md#gpu-host-requirements) define optional ARM64 SBSA integration.
- [Router Pulumi source](../../../infra/pulumi/whispers/) defines namespace ownership, image policy, placement, and gateway exposure.
- [Manual deployment](../../../docs/deployment.md) defines operator gates, preparation phases, artifact verification, TLS checks, and retained-resource cautions.

## Review inputs

- Compare all four RPC signatures, fields, generated Rust, and the reflection descriptor with the vendored contracts.
- Check exact STT and TTS selectors, absent-model rejection, unknown-model rejection, and backend error propagation.
- Check configuration-first streams, order, half-close, bounded queues, cancellation, deadlines, status/trailers, shutdown, and no full-stream buffer or implicit retry.
- Keep inference and backend-specific audio validation outside the router.
- Check that telemetry excludes audio, text, transcripts, credentials, and arbitrary metadata.
- Compare configuration keys, binary commands, health probes, and environment variables across source, Compose, and documentation.
- Keep the production router image free of the fixture executable and model dependencies.
- Preserve loopback-only host exposure, no fixture host ports, nonroot execution, and container hardening.
- Check that `up --wait` excludes the one-shot smoke service.
- Keep CPU model mounts read-only, require prior host directories, and preserve backend-native health checks and startup grace periods.
- Check selectors and audio formats against local model contracts; preserve the Expresso voice's non-commercial license warning.
- Preserve unary TTS `LINEAR16` WAV and stream `PCM` headerless output at native 24 kHz mono PCM16.
- Check bounded process/IPC capacity, model readiness, worker termination and reap, and safe readmission after cancellation or failure.
- Keep STT's mmap exception narrow; retain `unsafe_code = forbid` in the router, protocol crate, and TTS adapter.
- Preserve shared exact protobuf artifacts, upstream inference source, provenance, artifact hashes, and licenses.
- Keep artifact preparation explicit, with writable mounts and outbound access.
- Keep offline service mounts read-only and images free of weights.
- Keep model downloads and real inference out of ordinary builds and tests; require adequate resources before explicit CPU startup.
- Preserve separate CUDA images and root build contexts; keep default and CPU behavior unchanged.
- Check Linux ARM64/SBSA, not Jetson, and the Ampere RTX A6000 compute 8.6 target against local CUDA contracts.
- Check native SBSA driver and NVIDIA Container Toolkit prerequisites; do not infer target-host validation from builds.
- Reserve GPUs only for backends; both default reservations select physical GPU `0`, with container-visible `cuda:0` and no CPU fallback.
- Preserve CUDA mount hardening, bounded temporary storage, backend model readiness checks, and the internal network with only router loopback exposure.
- Preserve `TOKIO_WORKER_THREADS=2` for all CUDA services and health probes to fit PID caps on the 128-core M128.
- Keep host RAM caps distinct from measured requirements and GPU VRAM; report shared-GPU capacity and throughput as unmeasured without target evidence.
- Check each independent Pulumi project's source and local mock tests before claims about its inputs or resources.
- Preserve the router project's sole namespace ownership; model projects reference the namespace.
- Preserve explicit image digests and operator CPU/RAM values; do not invent capacity defaults.
- Check both model resource budgets in both phases, explicit storage capacity, and the operator-only artifact verification assertion.
- Preserve exclusive prepare/serve workloads, immutable artifact paths, locks, hash checks, atomic promotion, and failure evidence.
- Keep rollback free of artifact deletion; check namespace/PV/PVC retention and deliberate ownership transfer boundaries.
- Keep Mars placement, an ordinary router runtime, and NVIDIA backend runtime.
- Preserve GPU sharing without `nvidia.com/gpu` requests or limits.
- Distinguish private plaintext gRPC from gateway TLS; neither adds application authentication.
- Run relevant contributor checks; report unavailable checks as unverified.
- Keep fixture evidence distinct from real inference, Google API completeness, and production security guarantees.

External publication, pushes, deployments, and live infrastructure actions require exact target-specific approval.
