# Index

| Path | Info |
| --- | --- |
| [README.md](README.md) | Purpose, four-RPC contract, configuration, and local exposure. |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Toolchains, protocol generation, builds, and checks. |
| [crates/whispers-proto/](crates/whispers-proto/) | Committed Google wire contracts and reflection descriptor. |
| [crates/whispers-server/](crates/whispers-server/) | Router core, gRPC adapters, telemetry, and test fixtures. |
| [crates/kyutai-stt-server/](crates/kyutai-stt-server/) | Separate STT model service with an in-process native owner thread. |
| [crates/whispers-transport/](crates/whispers-transport/) | Shared bounded H2 framing, terminal status, flow credit, and connection shutdown. |
| [crates/whispers-observability/](crates/whispers-observability/) | Shared telemetry identity, propagation, exporters, and JSON log correlation. |
| [crates/kyutai-tts-server/](crates/kyutai-tts-server/) | TTS adapter and isolated Python worker lifecycle. |
| [services/kyutai-stt/](services/kyutai-stt/README.md) | Model preparation, manifests, pinned Moshi dependency, and provenance. |
| [services/kyutai-tts/](services/kyutai-tts/README.md) | Python worker, CPU/CUDA locks, tests, artifact pins, and licenses. |
| [proto/](proto/) | Vendored protobuf sources, provenance, and licenses. |
| [config/local.yaml](config/local.yaml) | Explicit local routes and resource limits. |
| [compose.yaml](compose.yaml) | Loopback-only router and optional test fixtures. |
| [compose.cpu.yaml](compose.cpu.yaml) | Self-contained CPU backends with explicit [model routes](config/cpu.yaml). |
| [compose.cuda.yaml](compose.cuda.yaml) | Self-contained ARM64 SBSA CUDA backends with explicit [model routes](config/cuda.yaml). |
| [docker/](docker/) | Separate CPU and CUDA model images, all with root build contexts. |
| [infra/pulumi/](infra/pulumi/) | Independent router, STT, and TTS projects. |
| [docs/deployment.md](docs/deployment.md) | Manual image publication, Pulumi phases, artifact verification, TLS checks, and rollback. |
| [docs/telemetry.md](docs/telemetry.md) | Resource identity, lifecycle spans, privacy, collector policy, and approved smoke checks. |
| [.agents/skills/reviewing-changes/SKILL.md](.agents/skills/reviewing-changes/SKILL.md) | Repository-specific review inputs. |

# Hints

- Use `agentic-documentation` for documentation changes.
- Use `planning-changes` and `making-changes` for behavior changes.
- Use [CONTRIBUTING.md](CONTRIBUTING.md) for commands and change boundaries.
- Keep inference in separate model services, not the router.
- Use the shared `whispers-proto` crate for all services.
- Preserve upstream model source, provenance, licenses, and artifact pins.
- Preserve exact upstream protobuf contracts and committed generation artifacts.
- Keep fixture behavior distinct from real inference and local checks distinct from deployed behavior.
- Read the [CPU resource and license requirements](README.md#optional-real-cpu-backends) before real-backend work.
- Read the [GPU host requirements](README.md#gpu-host-requirements) before CUDA work; image builds do not prove GPU readiness or shared VRAM capacity.
